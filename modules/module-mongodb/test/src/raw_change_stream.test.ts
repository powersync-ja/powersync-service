import { setImmediate } from 'node:timers/promises';
import { describe, expect, test } from 'vitest';

import { ChangeStreamBatch, namespaceCollection, rawChangeStream } from '@module/replication/RawChangeStream.js';
import { getCursorBatchBytes } from '@module/replication/replication-index.js';
import { mongo } from '@powersync/lib-service-mongodb';
import { bson } from '@powersync/service-core';
import { DATABASE_TYPE, DatabaseType } from './DatabaseType.js';
import { clearTestDb, connectMongoData, requireFailCommand } from './util.js';

// DocumentDB only supports cluster-level change streams — collection- and
// database-level streams fail with NamespaceNotFound ("Collection not found"),
// which is why production always uses cluster-level streams on DocumentDB.
// The cluster-level size tracking test is also skipped: its bounded polling
// and total-byte assertions are sensitive to a remote DocumentDB cluster's
// multi-second event latency.
// Byte tracking on DocumentDB is exercised indirectly by documentdb_mode.test.ts.
describe('internal mongodb utils', () => {
  // The implementation relies on internal APIs, so we verify this works as expected for various types of change streams.
  test.skipIf(DATABASE_TYPE == DatabaseType.DOCUMENTDB)('collection change stream size tracking', async () => {
    await testChangeStreamBsonBytes('collection');
  });

  test.skipIf(DATABASE_TYPE == DatabaseType.DOCUMENTDB)('db change stream size tracking', async () => {
    await testChangeStreamBsonBytes('db');
  });

  test.skipIf(DATABASE_TYPE == DatabaseType.DOCUMENTDB)('cluster change stream size tracking', async () => {
    await testChangeStreamBsonBytes('cluster');
  });

  test('cursor batch size tracking', async () => {
    const { db, client } = await connectMongoData();
    await using _ = { [Symbol.asyncDispose]: async () => await client.close() };
    await clearTestDb(db);
    const collection = db.collection('test_data');
    await collection.insertMany([{ test: 1 }, { test: 2 }, { test: 3 }, { test: 4 }, { test: 5 }]);

    const cursor = collection.find({}, { batchSize: 2 });
    let batchBytes: number[] = [];
    let totalBytes = 0;
    // We use this in the same way as ChunkedSnapshotQuery
    while (await cursor.hasNext()) {
      batchBytes.push(getCursorBatchBytes(cursor));
      totalBytes += batchBytes[batchBytes.length - 1];
      cursor.readBufferedDocuments();
    }

    // 3 batches: [2, 2, 1] documents. Should not change
    expect(batchBytes.length).toEqual(3);
    // Current tests show 839, but this may change depending on the MongoDB version and other conditions.
    expect(totalBytes).toBeGreaterThan(400);
    expect(totalBytes).toBeLessThan(1200);
  });

  // DocumentDB does not support database-level change streams (rawChangeStream on a db); only cluster-level.
  test.skipIf(DATABASE_TYPE == DatabaseType.DOCUMENTDB)(
    'uses separate aggregate and getMore command options',
    async () => {
      const { db, client } = await connectMongoData({ monitorCommands: true });
      await using _ = { [Symbol.asyncDispose]: async () => await client.close() };
      await clearTestDb(db);
      const collection = db.collection('test_data');

      const started: any[] = [];
      client.on('commandStarted', (event) => {
        if (event.commandName == 'aggregate' || event.commandName == 'getMore') {
          started.push(event);
        }
      });

      const stream = rawChangeStream(
        db,
        [
          {
            $changeStream: {
              fullDocument: 'updateLookup'
            }
          }
        ],
        {
          batchSize: 10,
          maxAwaitTimeMS: 50,
          maxTimeMS: 1_000
        }
      );

      await stream.next();
      await collection.insertOne({ test: 1 });
      const nextBatch = await readUntilNonEmptyBatch(stream);
      await stream.return?.();

      expect(nextBatch.events).toHaveLength(1);

      const aggregate = started.find((event) => event.commandName == 'aggregate');
      const getMore = started.find((event) => event.commandName == 'getMore');

      expect(aggregate?.command.cursor?.batchSize).toEqual(1);
      expect(aggregate?.command.maxTimeMS).toEqual(1_000);
      expect(getMore?.command.batchSize).toEqual(10);
      expect(getMore?.command.maxTimeMS).toEqual(50);
    }
  );

  test.skipIf(DATABASE_TYPE == DatabaseType.DOCUMENTDB)(
    'prefetches a real source batch without advancing the consumer',
    async () => {
      const { db, client } = await connectMongoData({ monitorCommands: true });
      await using _ = { [Symbol.asyncDispose]: () => client.close() };
      await clearTestDb(db);
      const collection = await db.createCollection('test_data');
      const started = Promise.withResolvers<void>();
      const completed = Promise.withResolvers<void>();
      let fetches = 0;
      client.on('commandStarted', (event) => {
        if (event.commandName == 'getMore') {
          fetches++;
          started.resolve();
        }
      });
      client.on('commandSucceeded', (event) => {
        if (event.commandName == 'getMore') {
          completed.resolve();
        }
      });
      const stream = rawChangeStream(db, [{ $changeStream: {} }], {
        batchSize: 2,
        maxAwaitTimeMS: 60_000,
        maxTimeMS: 1_000
      });
      await using streamDisposer = {
        async [Symbol.asyncDispose]() {
          await stream.return();
        }
      };
      const first = await stream.next();
      expect(first.value?.events).toHaveLength(0);
      await started.promise;
      await collection.insertOne({ test: 1 });
      await completed.promise;
      await setImmediate();
      // No next() call was made while the source read completed. Read-ahead
      // stops here even though more data could be fetched.
      expect(fetches).toBe(1);
      const second = await stream.next();
      expect(second.value?.events.map((event) => bson.deserialize(event).fullDocument)).toMatchObject([{ test: 1 }]);
      expect(second.value?.resumeToken).not.toEqual(first.value?.resumeToken);
    }
  );

  test.skipIf(DATABASE_TYPE == DatabaseType.DOCUMENTDB).each(['return', 'throw', 'abort'] as const)(
    'interrupts a prefetched long poll on %s',
    async (how) => {
      const { db, client } = await connectMongoData({ monitorCommands: true, socketTimeoutMS: 65_000 });
      await using _ = { [Symbol.asyncDispose]: () => client.close() };
      await clearTestDb(db);
      const started = Promise.withResolvers<void>();
      const controller = new AbortController();
      let killed = false;
      let fetchFinished = false;
      client.on('commandStarted', (event) => {
        if (event.commandName == 'getMore') {
          started.resolve();
        } else if (event.commandName == 'killCursors') {
          killed = true;
        }
      });
      client.on('commandFailed', (event) => {
        if (event.commandName == 'getMore') {
          fetchFinished = true;
        }
      });
      client.on('commandSucceeded', (event) => {
        if (event.commandName == 'getMore') {
          fetchFinished = true;
        }
      });
      const stream = rawChangeStream(db, [{ $changeStream: {} }], {
        batchSize: 2,
        maxAwaitTimeMS: 60_000,
        maxTimeMS: 1_000,
        signal: controller.signal
      });
      await using streamDisposer = {
        async [Symbol.asyncDispose]() {
          await stream.return();
        }
      };
      await stream.next();
      await started.promise;
      const error = new Error('consumer stopped');
      if (how == 'return') {
        await stream.return();
      } else if (how == 'throw') {
        await expect(stream.throw(error)).rejects.toBe(error);
      } else {
        controller.abort(error);
        await expect(stream.next()).rejects.toBe(error);
      }
      expect(killed).toBe(true);
      expect(fetchFinished).toBe(true);
    },
    3_000
  );

  // This test uses configureFailPoint to inject a getMore timeout. Azure
  // DocumentDB does not support configureFailPoint.
  test.skipIf(DATABASE_TYPE == DatabaseType.DOCUMENTDB)(
    'should resume on MaxTimeMSExpired from getMore',
    async (ctx) => {
      const { db, client } = await connectMongoData({ monitorCommands: true });
      await using _ = { [Symbol.asyncDispose]: async () => await client.close() };
      await using failCommand = await requireFailCommand(client, ctx);

      await clearTestDb(db);
      const collection = db.collection('test_data');

      const started: any[] = [];
      client.on('commandStarted', (event) => {
        if (event.commandName == 'aggregate' || event.commandName == 'getMore') {
          started.push(event);
        }
      });

      const stream = rawChangeStream(
        db,
        [
          {
            $changeStream: {
              fullDocument: 'updateLookup'
            }
          }
        ],
        {
          batchSize: 3,
          maxAwaitTimeMS: 50,
          maxTimeMS: 1_000
          // To get more details when debugging, enable the logger:
          // logger: logger
        }
      );

      // Configure before opening: the first getMore is prefetched immediately.
      await failCommand.configure({
        mode: { times: 1 },
        data: {
          failCommands: ['getMore'],
          errorCode: 50 // MaxTimeMSExpired
        }
      });

      await stream.next();

      for (let i = 1; i <= 8; i++) {
        await collection.insertOne({ test: i });
      }

      // Test the exponentially-increasing batch size after the retry
      {
        // This will fail the getMore, then retry with aggregate with batchSize 1
        const batch = await readUntilNonEmptyBatch(stream, 10);
        expect(batch.events.map((e) => bson.deserialize(e, { useBigInt64: true }).fullDocument)).toMatchObject([
          { test: 1 }
        ]);
      }
      {
        // This will be a getMore with batchSize 2
        const batch = await readUntilNonEmptyBatch(stream, 10);
        expect(batch.events.map((e) => bson.deserialize(e, { useBigInt64: true }).fullDocument)).toMatchObject([
          { test: 2 },
          { test: 3 }
        ]);
      }
      {
        // At this point, this batch size is at the original size of 3 again.
        const batch = await readUntilNonEmptyBatch(stream, 10);
        expect(batch.events.map((e) => bson.deserialize(e, { useBigInt64: true }).fullDocument)).toMatchObject([
          { test: 4 },
          { test: 5 },
          { test: 6 }
        ]);
      }
      {
        const batch = await readUntilNonEmptyBatch(stream, 10);
        expect(batch.events.map((e) => bson.deserialize(e, { useBigInt64: true }).fullDocument)).toMatchObject([
          { test: 7 },
          { test: 8 }
        ]);
      }

      const aggregateCommands = started.filter((event) => event.commandName == 'aggregate');
      expect(aggregateCommands.length).toBeGreaterThanOrEqual(2);
      expect(aggregateCommands[0].command.pipeline).toEqual([
        {
          $changeStream: {
            fullDocument: 'updateLookup'
          }
        }
      ]);
      expect(aggregateCommands[1].command.pipeline[0]?.$changeStream?.resumeAfter).toBeDefined();

      await stream?.return().catch(() => {});
    }
  );

  async function testChangeStreamBsonBytes(type: 'db' | 'collection' | 'cluster') {
    const { db, client } = await connectMongoData();
    await using _ = { [Symbol.asyncDispose]: async () => await client.close() };
    await clearTestDb(db);
    const collection = db.collection('test_data');

    let stream: AsyncIterableIterator<ChangeStreamBatch>;
    const pipeline = [
      {
        $changeStream: {
          fullDocument: 'updateLookup',
          allChangesForCluster: type == 'cluster'
        }
      }
    ];
    if (type === 'collection') {
      stream = rawChangeStream(db, pipeline, {
        batchSize: 10,
        maxAwaitTimeMS: 5,
        maxTimeMS: 1_000,
        collection: collection.collectionName
      });
    } else if (type === 'db') {
      stream = rawChangeStream(db, pipeline, {
        batchSize: 10,
        maxAwaitTimeMS: 5,
        maxTimeMS: 1_000
      });
    } else {
      stream = rawChangeStream(client.db('admin'), pipeline, {
        batchSize: 10,
        maxAwaitTimeMS: 5,
        maxTimeMS: 1_000
      });
    }

    await using streamDisposer = {
      async [Symbol.asyncDispose]() {
        await stream.return?.();
      }
    };
    const readDocs: mongo.Document[] = [];
    let totalBytes = 0;

    const readAll = async (expectedEventCount: number = 0) => {
      for (let i = 0; i < 10; i++) {
        const next = await stream.next();
        if (next.done) {
          throw new Error('Change stream ended unexpectedly');
        }
        const bytes = next.value.byteSize;
        expect(bytes).toBeGreaterThan(0);
        totalBytes += bytes;
        readDocs.push(...next.value.events.map((event) => bson.deserialize(event).fullDocument));

        // A prefetched empty batch may precede events from an already completed insert.
        if (next.value.events.length == 0 && readDocs.length >= expectedEventCount) {
          return;
        }
      }

      throw new Error(`Did not receive ${expectedEventCount} events followed by an empty batch after 10 batches`);
    };

    await readAll();

    await collection.insertOne({ test: 1 });
    await readAll(1);
    await collection.insertOne({ test: 2 });
    await readAll(2);
    await collection.insertOne({ test: 3 });
    await readAll(3);

    expect(readDocs).toMatchObject([{ test: 1 }, { test: 2 }, { test: 3 }]);

    // The total size can vary based on batching, the MongoDB version and general conditions,
    // so we just check the general range.
    // For the most part, if any bytes are reported, the tracking is working.
    expect(totalBytes).toBeGreaterThan(2000);
    expect(totalBytes).toBeLessThan(8000);
  }

  // DocumentDB: database-level change streams and $currentOp are not supported
  test.skipIf(DATABASE_TYPE == DatabaseType.DOCUMENTDB)('should resume on missing cursor (1)', async () => {
    // Many resumable errors are difficult to simulate, but CursorNotFound is easy.

    const { db, client } = await connectMongoData();
    await using _ = { [Symbol.asyncDispose]: async () => await client.close() };
    await clearTestDb(db);
    const collection = db.collection('test_data');

    const pipeline = [
      {
        $changeStream: {
          fullDocument: 'updateLookup'
        }
      }
    ];
    const stream = rawChangeStream(db, pipeline, {
      batchSize: 10,
      maxAwaitTimeMS: 5,
      maxTimeMS: 1_000
    });

    let readDocs: any[] = [];
    const readAll = async () => {
      while (true) {
        const next = await stream.next();
        if (next.done) {
          break;
        }

        if (next.value.events.length == 0) {
          break;
        }

        readDocs.push(...next.value.events.map((e) => bson.deserialize(e, { useBigInt64: true })));
      }
    };

    await readAll();

    await collection.insertOne({ test: 1 });
    await readAll();
    await collection.insertOne({ test: 2 });
    await readAll();
    await collection.insertOne({ test: 3 });
    await killChangeStreamCursor(db, client);
    await collection.insertOne({ test: 4 });
    await readAll();

    await stream.return?.();

    expect(readDocs.map((doc) => doc.fullDocument)).toMatchObject([{ test: 1 }, { test: 2 }, { test: 3 }, { test: 4 }]);
  });

  // DocumentDB: database-level change streams and $currentOp are not supported
  test.skipIf(DATABASE_TYPE == DatabaseType.DOCUMENTDB)('should resume on missing cursor (2)', async () => {
    const { db, client } = await connectMongoData();
    await using _ = { [Symbol.asyncDispose]: async () => await client.close() };
    await clearTestDb(db);
    const collection = db.collection('test_data');

    const currentOpStream = rawChangeStream(
      db,
      [
        {
          $changeStream: {
            fullDocument: 'updateLookup'
          }
        }
      ],
      {
        batchSize: 10,
        maxAwaitTimeMS: 5,
        maxTimeMS: 1_000
      }
    );
    const firstBatch = await currentOpStream.next();
    await currentOpStream.return();
    const resumeAfter = firstBatch.value!.resumeToken;

    const stream = rawChangeStream(
      db,
      [
        {
          $changeStream: {
            fullDocument: 'updateLookup',
            resumeAfter
          }
        }
      ],
      {
        batchSize: 10,
        maxAwaitTimeMS: 5,
        maxTimeMS: 1_000
      }
    );

    let readDocs: any[] = [];
    const readAll = async () => {
      while (true) {
        const next = await stream.next();
        if (next.done) {
          break;
        }

        if (next.value.events.length == 0) {
          break;
        }

        readDocs.push(...next.value.events.map((e) => bson.deserialize(e, { useBigInt64: true })));
      }
    };

    await readAll();

    await collection.insertOne({ test: 1 });
    await readAll();
    await collection.insertOne({ test: 2 });
    await readAll();
    await collection.insertOne({ test: 3 });
    await killChangeStreamCursor(db, client);
    await collection.insertOne({ test: 4 });
    await readAll();

    await stream.return?.();

    expect(readDocs.map((doc) => doc.fullDocument)).toMatchObject([{ test: 1 }, { test: 2 }, { test: 3 }, { test: 4 }]);
  });

  // DocumentDB: database-level change streams are not supported
  test.skipIf(DATABASE_TYPE == DatabaseType.DOCUMENTDB)('should cleanly abort a stream between events', async () => {
    const { db, client } = await connectMongoData();
    const abortController = new AbortController();
    await using _ = { [Symbol.asyncDispose]: async () => await client.close() };
    await clearTestDb(db);
    const collection = db.collection('test_data');

    const pipeline = [
      {
        $changeStream: {
          fullDocument: 'updateLookup'
        }
      }
    ];
    const stream = rawChangeStream(db, pipeline, {
      batchSize: 10,
      maxAwaitTimeMS: 5,
      maxTimeMS: 1_000,
      signal: abortController.signal
    });

    let readDocs: any[] = [];
    const readAll = async () => {
      while (true) {
        const next = await stream.next();
        if (next.done) {
          break;
        }

        if (next.value.events.length == 0) {
          break;
        }

        readDocs.push(...next.value.events.map((e) => bson.deserialize(e, { useBigInt64: true })));
      }
    };

    await readAll();

    await collection.insertOne({ test: 1 });
    await readAll();
    await collection.insertOne({ test: 2 });
    await readAll();
    abortController.abort(new Error('test abort'));
    await collection.insertOne({ test: 3 });
    await expect(readAll()).rejects.toMatchObject({ message: 'test abort' });

    expect(readDocs.map((doc) => doc.fullDocument)).toMatchObject([{ test: 1 }, { test: 2 }]);
  });

  // DocumentDB: database-level change streams are not supported
  test.skipIf(DATABASE_TYPE == DatabaseType.DOCUMENTDB)('should cleanly abort a stream in an event', async () => {
    const { db, client } = await connectMongoData();
    const abortController = new AbortController();
    await using _ = { [Symbol.asyncDispose]: async () => await client.close() };
    await clearTestDb(db);
    const collection = db.collection('test_data');

    const pipeline = [
      {
        $changeStream: {
          fullDocument: 'updateLookup'
        }
      }
    ];
    const stream = rawChangeStream(db, pipeline, {
      batchSize: 10,
      maxAwaitTimeMS: 200,
      maxTimeMS: 1_000,
      signal: abortController.signal
    });

    let readDocs: any[] = [];
    const readAll = async () => {
      while (true) {
        const next = await stream.next();
        if (next.done) {
          break;
        }

        if (next.value.events.length == 0) {
          break;
        }

        readDocs.push(...next.value.events.map((e) => bson.deserialize(e, { useBigInt64: true })));
      }
    };

    await readAll();

    await collection.insertOne({ test: 1 });
    await readAll();
    // This is specifically a readAll() without an insert in between, to trigger the longer await
    // period.
    let readPromise = readAll();
    abortController.abort(new Error('test abort'));
    await expect(readPromise).rejects.toMatchObject({ message: 'test abort' });

    expect(readDocs.map((doc) => doc.fullDocument)).toMatchObject([{ test: 1 }]);
  });
});

async function killChangeStreamCursor(db: mongo.Db, client: mongo.MongoClient) {
  const ops = await client
    .db('admin')
    .aggregate<CurrentOpIdleCursor>([{ $currentOp: { idleCursors: true } }, { $match: { type: 'idleCursor' } }])
    .toArray();

  const ns = `${db.databaseName}.$cmd.aggregate`;
  const op = ops.find((op) => {
    const command = op.cursor?.originatingCommand;
    return op.ns == ns && Array.isArray(command?.pipeline) && command.pipeline[0]?.$changeStream != null;
  });

  if (op?.cursor == null) {
    throw new Error(
      `Could not find change stream cursor. Idle cursors: ${JSON.stringify(
        ops.map((op) => ({
          ns: op.ns,
          type: op.type,
          cursorId: op.cursor?.cursorId?.toString(),
          aggregate: op.cursor?.originatingCommand?.aggregate,
          pipeline: op.cursor?.originatingCommand?.pipeline
        }))
      )}`
    );
  }

  await db.command({
    killCursors: namespaceCollection(op.ns),
    cursors: [op.cursor.cursorId]
  });
}

type CurrentOpIdleCursor = {
  ns: string;
  type: string;
  cursor?: {
    cursorId: bigint;
    originatingCommand?: {
      aggregate?: unknown;
      pipeline?: any[];
    };
  };
};

async function readUntilNonEmptyBatch(stream: AsyncIterableIterator<ChangeStreamBatch>, maxEmptyBatches: number = 5) {
  for (let i = 0; i < maxEmptyBatches; i++) {
    const next = await stream.next();
    if (next.done) {
      throw new Error('Change stream ended unexpectedly');
    }
    if (next.value.events.length > 0) {
      return next.value;
    }
  }

  throw new Error(`Did not receive a non-empty batch after ${maxEmptyBatches} empty batches`);
}
