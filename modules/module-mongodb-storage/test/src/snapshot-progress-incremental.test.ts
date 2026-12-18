import { MongoSyncBucketStorageV3 } from '@module/storage/implementation/v3/MongoSyncBucketStorageV3.js';
import { mongoTestStorageFactoryGenerator } from '@module/utils/test-utils.js';
import { storage, updateSyncRulesFromYaml } from '@powersync/service-core';
import { getTestStorage, test_utils } from '@powersync/service-core-tests';
import * as bson from 'bson';
import { describe, expect, test } from 'vitest';
import { VersionedPowerSyncMongoV3 } from '../../src/storage/implementation/v3/VersionedPowerSyncMongoV3.js';
import { env } from './env.js';

// Storage versions with incremental reprocessing, which share the v3 implementation.
const INCREMENTAL_STORAGE_VERSIONS = [storage.STORAGE_VERSION_3, storage.STORAGE_VERSION_4];

for (const storageVersion of INCREMENTAL_STORAGE_VERSIONS) {
  describe(`snapshot progress - incremental reprocessing - mongodb - v${storageVersion}`, () => {
    registerTests(storageVersion);
  });
}

function registerTests(storageVersion: number) {
  function syncConfig(query: string) {
    return updateSyncRulesFromYaml(
      `
config:
  edition: 3

streams:
  lists:
    query: ${query}
`,
      { storageVersion }
    );
  }

  function multiStreamSyncConfig(streams: Record<string, string>) {
    const definitions = Object.entries(streams)
      .map(([name, query]) => `  ${name}:\n    query: ${query}`)
      .join('\n');
    return updateSyncRulesFromYaml(
      `
config:
  edition: 3

streams:
${definitions}
`,
      { storageVersion }
    );
  }

  test('appending a sync config clears counts on completed tables only', async () => {
    const storageFactory = mongoTestStorageFactoryGenerator({
      url: env.MONGO_TEST_URL,
      isCI: env.CI,
      supportsMultipleSyncConfigs: true
    });
    await using factory = await storageFactory.factory();
    const streams = { todos: 'SELECT * FROM todos', lists: 'SELECT * FROM lists' };

    // ACTIVE config, which then snapshots two tables mid-stream: todos completes, lists is interrupted
    const first = await factory.updateSyncRules(multiStreamSyncConfig(streams));
    const bucketStorage = (await getTestStorage(factory, first)) as MongoSyncBucketStorageV3;
    const db = bucketStorage.db as VersionedPowerSyncMongoV3;
    const read = (table: storage.SourceTable) =>
      db.sourceTables(first.replicationStreamId).findOne({ _id: table.id as bson.ObjectId });
    const ids = { tableIdStrings: false };
    let todos: storage.SourceTable;
    let lists: storage.SourceTable;
    {
      await using writer = await bucketStorage.createWriter(test_utils.BATCH_OPTIONS);
      await writer.markAllSnapshotDone('1/1');
      expect(await writer.keepalive('1/1')).toMatchObject({ checkpointBlocked: false });

      todos = await test_utils.resolveTestTable(writer, 'todos', ['id'], ids, 1);
      const todosProgressed = await writer.updateTableProgress(todos, {
        totalEstimatedCount: 1000,
        replicatedCount: 1000
      });
      await writer.markTableSnapshotDone([todosProgressed]);

      lists = await test_utils.resolveTestTable(writer, 'lists', ['id'], ids, 2);
      await writer.updateTableProgress(lists, {
        totalEstimatedCount: 1000,
        replicatedCount: 400,
        lastKey: new Uint8Array([1])
      });
    }
    // Completing a table keeps its counts, whatever the config's state
    expect((await read(todos))?.snapshot_status).toMatchObject({ replicated_count: 1000, last_key: null });

    // The appended PROCESSING config reuses both records
    const second = await factory.updateSyncRules(
      multiStreamSyncConfig({ ...streams, comments: 'SELECT * FROM comments' })
    );
    expect(second.replicationStreamId).toBe(first.replicationStreamId);

    // The completed table's counts belong to the ACTIVE config's snapshot, so they are cleared
    const todosAfter = await read(todos);
    expect(todosAfter?.snapshot_done).toBe(true);
    expect(todosAfter?.snapshot_status).toBeUndefined();
    // The interrupted snapshot continues for the new config, so its counts are kept
    const listsAfter = await read(lists);
    expect(listsAfter?.snapshot_done).toBe(false);
    expect(listsAfter?.snapshot_status).toMatchObject({ replicated_count: 400, total_estimated_count: 1000 });
  });

  test('appending a sync config clears progress retained for a replaced PROCESSING config', async () => {
    const storageFactory = mongoTestStorageFactoryGenerator({
      url: env.MONGO_TEST_URL,
      isCI: env.CI,
      supportsMultipleSyncConfigs: true
    });
    await using factory = await storageFactory.factory();

    // ACTIVE config
    const first = await factory.updateSyncRules(syncConfig('SELECT * FROM todos'));
    {
      await using writer = await (await getTestStorage(factory, first)).createWriter(test_utils.BATCH_OPTIONS);
      await writer.markAllSnapshotDone('1/1');
      await writer.keepalive('1/1');
    }

    // Appended PROCESSING config, which completes a table snapshot and retains its counts
    const second = await factory.updateSyncRules(syncConfig('SELECT * FROM lists'));
    expect(second.replicationStreamId).toBe(first.replicationStreamId);
    const [replicating] = await factory.getReplicatingReplicationStreams();
    const bucketStorage = (await getTestStorage(factory, replicating)) as MongoSyncBucketStorageV3;
    const db = bucketStorage.db as VersionedPowerSyncMongoV3;
    const listsId = new bson.ObjectId('6544e3899293153fa7b38360');
    {
      await using writer = await bucketStorage.createWriter(test_utils.BATCH_OPTIONS);
      const { tables } = await writer.resolveTables({
        connection_id: 1,
        source: {
          connectionTag: storage.SourceTable.DEFAULT_TAG,
          objectId: 'lists',
          schema: 'public',
          name: 'lists',
          replicaIdColumns: [{ name: 'id', type: 'VARCHAR', typeId: 25 }]
        },
        idGenerator: () => listsId
      });
      expect(tables.map((table) => table.id)).toEqual([listsId]);
      const progressed = await writer.updateTableProgress(tables[0], {
        totalEstimatedCount: 1000,
        replicatedCount: 800
      });
      await writer.markTableSnapshotDone([progressed]);
    }
    expect((await db.sourceTables(first.replicationStreamId).findOne({ _id: listsId }))?.snapshot_status).toMatchObject(
      { replicated_count: 800 }
    );

    // Replacing the PROCESSING config: the new config reports only its own snapshot work
    await factory.updateSyncRules(syncConfig('SELECT * FROM lists WHERE archived = false'));
    const lists = await db.sourceTables(first.replicationStreamId).findOne({ _id: listsId });
    expect(lists?.snapshot_done).toBe(true);
    expect(lists?.snapshot_status).toBeUndefined();
  });
}
