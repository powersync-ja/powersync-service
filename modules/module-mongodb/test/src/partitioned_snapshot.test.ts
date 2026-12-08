import {
  DEFAULT_MONGO_REPLICATION_QUERY_PROVIDER,
  MongoSnapshotCountOptions,
  MongoSnapshotPartitionPlan
} from '@module/replication/MongoReplicationQueryProvider.js';
import { mongo } from '@powersync/lib-service-mongodb';
import { TestStorageFactory } from '@powersync/service-core';
import { describe, expect, test, vi } from 'vitest';
import { openChangeStreamTestContext } from './change_stream_test_setup.js';
import { DATABASE_TYPE, DatabaseType } from './DatabaseType.js';
import { describeWithStorage } from './util.js';

type FixtureDocument = mongo.Document & { _id: unknown };

const STORES: unknown[] = ['a', 'missing', 'b', 1];
const STORE_VALUES: unknown[] = ['a', 'b', 1, 'excluded', ['a']];
// Mixed BSON types for _id and the partition values; arrays and unlisted stores are excluded by the filters.
// Numeric ids start at 3: a document with _id 0 is currently not replicated, even without partitions or filters.
const DOCUMENTS: FixtureDocument[] = Array.from({ length: 15 }, (_, i) => ({
  _id: i % 3 == 0 ? i + 3 : i % 3 == 1 ? `s${i}` : new mongo.ObjectId(i.toString(16).padStart(24, '0')),
  store: STORE_VALUES[i % STORE_VALUES.length]
}));
const EXPECTED_IDS = DOCUMENTS.filter((doc) => STORES.includes(doc.store))
  .map((doc) => String(doc._id))
  .sort();
const CONFIG = /* yaml */ `
  # Sync config fixture.
  config:
    edition: 3
  streams:
    global:
      query: SELECT _id AS id, store FROM documents
`;

/**
 * One partition per store, in authored order, with position IDs.
 */
function storePlan({ fingerprint = 'test-v1', ids }: { fingerprint?: string; ids?: string[] } = {}) {
  return {
    fingerprint,
    partitions: STORES.map((store, index) => ({
      id: ids?.[index] ?? String(index),
      filter: { $and: [{ store: { $eq: store } }, { $expr: { $eq: ['$store', store] } }] }
    }))
  } satisfies MongoSnapshotPartitionPlan;
}

/**
 * Arguments of spied collection calls made on the source collection, excluding bucket storage calls.
 */
function sourceCalls(spy: { mock: { calls: unknown[][]; contexts: unknown[] } }): unknown[][] {
  return spy.mock.calls.filter(
    (_, index) => (spy.mock.contexts[index] as mongo.Collection | undefined)?.collectionName == 'documents'
  );
}

/**
 * Stores whose partition was read by a snapshot page query. Upper-bound lookups also reach `find` through `findOne`,
 * but only fetch `_id`.
 */
function pagedStores(find: { mock: { calls: unknown[][]; contexts: unknown[] } }): unknown[] {
  return sourceCalls(find)
    .filter(([, options]) => {
      const findOptions = options as mongo.FindOptions | undefined;
      return findOptions?.raw && findOptions.projection == null;
    })
    .map(([filter]) => (filter as any).$and?.[0]?.$and?.[0]?.store?.$eq ?? (filter as any).$and?.[0]?.store?.$eq);
}

async function openContext(
  factory: TestStorageFactory,
  storageVersion: number,
  plan: MongoSnapshotPartitionPlan,
  doNotClear = false,
  estimateSnapshotCount = DEFAULT_MONGO_REPLICATION_QUERY_PROVIDER.estimateSnapshotCount
) {
  const context = await openChangeStreamTestContext(factory, {
    storageVersion,
    doNotClear,
    streamOptions: {
      snapshotChunkLength: 2,
      snapshotProgressIntervalMs: 0,
      createReplicationQueryProvider: () => ({
        ...DEFAULT_MONGO_REPLICATION_QUERY_PROVIDER,
        getSnapshotPartitions: async () => plan,
        estimateSnapshotCount
      })
    }
  });
  if (doNotClear) {
    await context.loadNextSyncRules();
  } else {
    await context.updateSyncRules(CONFIG);
    await context.db.collection<FixtureDocument>('documents').insertMany(DOCUMENTS);
  }
  return context;
}

async function replicatedIds(context: Awaited<ReturnType<typeof openContext>>): Promise<string[]> {
  const rows = (await context.getBucketData('global|0[]')).filter((op) => op.op == 'PUT');
  return [...new Set(rows.map((op) => String(op.object_id)))].sort();
}

/**
 * Interrupts the first snapshot after `rows` saved rows; progress is persisted after every page.
 */
async function interruptSnapshot(context: Awaited<ReturnType<typeof openContext>>, rows: number) {
  let saved = 0;
  const create = context.storage!.createWriter.bind(context.storage!);
  using _create = vi.spyOn(context.storage!, 'createWriter').mockImplementation(async (...args) => {
    const writer = await create(...args);
    const save = writer.save.bind(writer);
    vi.spyOn(writer, 'save').mockImplementation(async (record) => {
      const result = await save(record);
      if (++saved == rows) {
        context.abort();
      }
      return result;
    });
    return writer;
  });
  await expect(context.replicateSnapshot()).rejects.toThrow();
}

describe.skipIf(DATABASE_TYPE == DatabaseType.DOCUMENTDB)('partitioned MongoDB snapshots', () => {
  describeWithStorage({ timeout: 60_000 }, ({ factory, storageVersion }) => {
    test('pages each partition and skips partitions without matches', async () => {
      await using context = await openContext(factory, storageVersion, storePlan());
      using find = vi.spyOn(mongo.Collection.prototype, 'find');
      using findOne = vi.spyOn(mongo.Collection.prototype, 'findOne');
      await context.replicateSnapshot();
      expect(await replicatedIds(context)).toEqual(EXPECTED_IDS);
      // The upper-bound lookup runs per partition and finds no 'missing' documents, so that partition is not paged.
      expect(sourceCalls(findOne)).toHaveLength(STORES.length);
      expect(new Set(pagedStores(find))).toEqual(new Set(['a', 'b', 1]));
    });

    test('resumes in the saved partition', async () => {
      {
        await using context = await openContext(factory, storageVersion, storePlan());
        // Partition 'a' has 3 documents; the 4th saved row is in partition 'b', after 'missing' was skipped.
        await interruptSnapshot(context, 4);
      }
      await using context = await openContext(factory, storageVersion, storePlan(), true);
      using find = vi.spyOn(mongo.Collection.prototype, 'find');
      await context.replicateSnapshot();
      expect(await replicatedIds(context)).toEqual(EXPECTED_IDS);
      expect(pagedStores(find)).not.toContain('a');
      // Partition 'b' continues after its saved _id instead of starting again.
      const firstPageOfB = sourceCalls(find).find(([filter, options]) => {
        const findOptions = options as mongo.FindOptions | undefined;
        return findOptions?.raw && findOptions.projection == null && JSON.stringify(filter).includes('"$eq":"b"');
      });
      expect(JSON.stringify(firstPageOfB?.[0])).toContain('"$gt"');
    });

    test.each([
      { label: 'a changed fingerprint', plan: storePlan({ fingerprint: 'test-v2' }) },
      { label: 'a missing partition ID', plan: storePlan({ ids: ['w', 'x', 'y', 'z'] }) }
    ])('restarts the table for $label', async ({ plan }) => {
      {
        await using context = await openContext(factory, storageVersion, storePlan());
        await interruptSnapshot(context, 4);
      }
      await using context = await openContext(factory, storageVersion, plan, true);
      using find = vi.spyOn(mongo.Collection.prototype, 'find');
      await context.replicateSnapshot();
      expect(await replicatedIds(context)).toEqual(EXPECTED_IDS);
      expect(pagedStores(find)).toContain('a');
    });

    test('stops upper-bound lookups after the first timeout', async () => {
      await using context = await openContext(factory, storageVersion, storePlan());
      const findOneSource = mongo.Collection.prototype.findOne;
      using findOne = vi.spyOn(mongo.Collection.prototype, 'findOne').mockImplementation(function (
        this: mongo.Collection,
        ...args: any[]
      ) {
        if (this.collectionName == 'documents') {
          return Promise.reject(new mongo.MongoOperationTimeoutError('lookup timed out'));
        }
        return (findOneSource as any).apply(this, args);
      });
      await context.replicateSnapshot();
      expect(await replicatedIds(context)).toEqual(EXPECTED_IDS);
      expect(sourceCalls(findOne)).toHaveLength(1);
    });

    test('asks the provider for the count once, with the snapshot plan', async () => {
      const plan = storePlan();
      const estimate = vi.fn(async (_options: MongoSnapshotCountOptions) => 9);
      await using context = await openContext(factory, storageVersion, plan, false, estimate);
      using count = vi.spyOn(mongo.Collection.prototype, 'countDocuments');
      await context.replicateSnapshot();
      expect(await replicatedIds(context)).toEqual(EXPECTED_IDS);
      // The queued estimate is reused by the copy, and the core runs no counts of its own.
      expect(estimate).toHaveBeenCalledOnce();
      expect(estimate.mock.calls[0][0]).toMatchObject({ plan });
      expect(sourceCalls(count)).toEqual([]);
    });

    test('sums the partitions with the default estimate', async () => {
      const plan = storePlan();
      await using context = await openContext(factory, storageVersion, plan);
      using count = vi.spyOn(mongo.Collection.prototype, 'countDocuments');
      await context.replicateSnapshot();
      expect(await replicatedIds(context)).toEqual(EXPECTED_IDS);
      // Each partition is counted once; the known total is reused by the copy.
      expect(sourceCalls(count).map(([filter]) => filter)).toEqual(
        plan.partitions.map((partition) => partition.filter)
      );
    });
  });
});
