import { mongo } from '@powersync/lib-service-mongodb';
import { container } from '@powersync/lib-services-framework';
import { OplogEntry, RustModule, storage, TestStorageFactory } from '@powersync/service-core';
import * as mongo_storage from '@powersync/service-module-mongodb-storage';
import { loadRustAddon } from '@powersync/service-rust-types';
import { resolveRustAddonPath } from '@powersync/service-rust-types/testing';
import { afterAll, beforeAll, describe, expect, test } from 'vitest';

import { openChangeStreamTestContext } from './change_stream_test_setup.js';
import { env } from './env.js';
import { INITIALIZED_MONGO_STORAGE_FACTORY } from './util.js';

const SYNC_CONFIG = /* yaml */ `
  # sync config fixture.
  config:
    edition: 3
  streams:
    global:
      auto_subscribe: true
      query: SELECT _id AS id, description, num FROM test_data
    by_list:
      query: SELECT _id AS id, description FROM test_data WHERE list_id IN (SELECT _id FROM lists WHERE owner = auth.user_id())
`;

const RUST_MONGO_STORAGE_FACTORY = mongo_storage.test_utils.mongoTestStorageFactoryGenerator({
  url: env.MONGO_TEST_URL,
  isCI: env.CI,
  supportsMultipleSyncConfigs: true,
  rustEvaluation: 'force'
});

describe.runIf(env.TEST_MONGO_STORAGE)('Rust evaluation', { timeout: 60_000 }, () => {
  let cleanupAddon: (() => void) | undefined;

  beforeAll(async () => {
    const [path, cleanup] = await resolveRustAddonPath();
    cleanupAddon = cleanup;
    container.register(RustModule.id, loadRustAddon(path));
  }, 600_000);

  afterAll(() => {
    cleanupAddon?.();
  });

  test('stores the same data and parameters as JavaScript evaluation', async () => {
    const js = await replicate(INITIALIZED_MONGO_STORAGE_FACTORY.factory);
    const rust = await replicate(RUST_MONGO_STORAGE_FACTORY.factory);

    expect(rust.global.length).toBeGreaterThan(0);
    expect(rust.byList.length).toBeGreaterThan(0);
    expect(rust.parameters.length).toBeGreaterThan(0);
    expect(rust).toEqual(js);
  });
});

/**
 * Snapshots and then streams the same changes, returning bucket data and persisted parameter lookups.
 */
async function replicate(factory: TestStorageFactory) {
  await using context = await openChangeStreamTestContext(factory, { storageVersion: storage.STORAGE_VERSION_3 });
  const { db } = context;
  await context.updateSyncRules(SYNC_CONFIG);

  const listId = new mongo.ObjectId('66e834cc91d805df11fa0ecb');
  const snapshotId = new mongo.ObjectId('66e834cc91d805df11fa0ecc');
  const streamedId = new mongo.ObjectId('66e834cc91d805df11fa0ecd');
  const deletedId = new mongo.ObjectId('66e834cc91d805df11fa0ece');

  await db.collection('lists').insertOne({ _id: listId, owner: 'user1' });
  await db.collection('test_data').insertMany([
    { _id: snapshotId, description: 'snapshot', num: 1152921504606846976n, list_id: listId },
    { _id: deletedId, description: 'deleted later', list_id: listId }
  ]);

  await context.replicateSnapshot();
  context.startStreaming();

  await db.collection('test_data').insertOne({ _id: streamedId, description: 'streamed', num: 3, list_id: listId });
  await db.collection('test_data').updateOne({ _id: snapshotId }, { $set: { description: 'updated' } });
  await db.collection('test_data').replaceOne({ _id: streamedId }, { description: 'replaced', list_id: listId });
  await db.collection('test_data').deleteOne({ _id: deletedId });
  await db.collection('lists').insertOne({ _id: new mongo.ObjectId('66e834cc91d805df11fa0ecf'), owner: 'user2' });

  const global = normalizeOps(await context.getBucketData('global|0[]'));
  const byList = normalizeOps(await context.getBucketData(`by_list|0["${listId.toHexString()}"]`));

  const storageDb = (context.factory as mongo_storage.storage.MongoBucketStorage).db.db;
  const parameters: mongo.Document[] = [];
  const collections = await storageDb.listCollections({ name: /^parameter_index_/ }, { nameOnly: true }).toArray();
  for (const { name } of collections) {
    for (const doc of await storageDb.collection(name).find().toArray()) {
      // Op ids and source keys may differ between runs, compare lookups and their outputs.
      parameters.push({ lookup: doc.lookup, bucket_parameters: doc.bucket_parameters });
    }
  }
  parameters.sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)));

  return { global, byList, parameters };
}

function normalizeOps(ops: OplogEntry[]) {
  // remove subkeys and checksums for remove: they include the unstable source table id, so we can't compare them
  return ops.map(({ subkey: _, ...op }) => (op.op == 'REMOVE' ? { ...op, checksum: undefined } : op));
}
