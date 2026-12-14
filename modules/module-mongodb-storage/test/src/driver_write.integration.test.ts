import { mongo } from '@powersync/lib-service-mongodb';
import { randomBytes, randomUUID } from 'node:crypto';
import { expect, test } from 'vitest';

import { env } from './env.js';

// Regression reproduction for https://jira.mongodb.org/browse/NODE-8026.
test('releases the only pool checkout when a connection closes during compression', async () => {
  const client = new mongo.MongoClient(env.MONGO_TEST_URL, {
    compressors: ['zstd'],
    monitorCommands: true,
    retryReads: false,
    connectTimeoutMS: 1_000,
    socketTimeoutMS: 1_000,
    serverSelectionTimeoutMS: 1_000,
    maxPoolSize: 1
  });
  const abort = new AbortController();
  let operation: Promise<unknown> | undefined;
  let closeTimer: NodeJS.Timeout | undefined;
  let deadline: NodeJS.Timeout | undefined;
  let forcedClose = false;
  try {
    await client.connect();
    await client.db('admin').command({ ping: 1 });
    // Poorly compressible data extends the asynchronous compression window.
    // This is a read filter below the BSON size limit and does not insert data.
    const filter = { blob: randomBytes(15 * 1024 * 1024) };
    const collection = client.db().collection(`driver_write_regression_${randomUUID()}`);
    await expect(collection.findOne(filter)).resolves.toBeNull();
    client.on('commandStarted', (event) => {
      if (event.commandName === 'find') {
        closeTimer = setTimeout(() => {
          // The same internal method used by MongoClient.close(), leaving the client open.
          const topology = (client as mongo.MongoClient & { topology: { closeCheckedOutConnections(): void } })
            .topology;
          forcedClose = true;
          topology.closeCheckedOutConnections();
        }, 5);
      }
    });
    operation = collection.findOne(filter, { signal: abort.signal }).then(
      () => undefined,
      (error: unknown) => error
    );
    const result = await Promise.race([
      operation,
      new Promise((resolve) => {
        deadline = setTimeout(() => resolve('still pending'), 3_000);
      })
    ]);
    expect(forcedClose).toBe(true);
    expect(result).toBeInstanceOf(mongo.MongoClientClosedError);
    client.removeAllListeners('commandStarted');
    // With maxPoolSize=1 this also proves that the failed operation released its checkout.
    await expect(collection.findOne({}, { signal: AbortSignal.timeout(2_000) })).resolves.toBeNull();
  } finally {
    clearTimeout(closeTimer);
    clearTimeout(deadline);
    // Promise.race only bounds observation; explicitly cancel a stalled checkout before close().
    abort.abort(new Error('Regression test cleanup'));
    await operation;
    await client.close();
  }
}, 15_000);
