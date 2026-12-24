import {
  up as migrateSyncRuleState,
  down as revertSyncRuleState
} from '@module/migrations/db/migrations/1702295701188-sync-rule-state.js';
import { MongoBucketStorage, PowerSyncMongo } from '@module/storage/storage-index.js';
import { mongo } from '@powersync/lib-service-mongodb';
import { migrations as frameworkMigrations } from '@powersync/lib-services-framework';
import { storage, STORAGE_VERSION_2, system, updateSyncRulesFromYaml, utils } from '@powersync/service-core';
import { getTestStorage, register, test_utils } from '@powersync/service-core-tests';
import { MongoStorageModule } from '@powersync/service-module-mongodb-storage';
import { describe, expect, test } from 'vitest';
import { MongoMigrationAgent } from '../../src/migrations/MongoMigrationAgent.js';
import { env } from './env.js';

const MIGRATION_AGENT_FACTORY = () => {
  return new MongoMigrationAgent({ type: 'mongodb', uri: env.MONGO_TEST_URL });
};

describe('Mongo Migrations Store', () => register.registerMigrationTests(MIGRATION_AGENT_FACTORY));

async function openMigrationTestDatabase() {
  const database = `powersync_state_migration_${new mongo.ObjectId().toHexString()}`;
  const configuration = await new utils.CompoundConfigCollector().collectConfig({
    config_base64: Buffer.from(
      JSON.stringify({ storage: { type: 'mongodb', uri: env.MONGO_TEST_URL, database } })
    ).toString('base64')
  });
  const serviceContext = new system.ServiceContextContainer({
    serviceMode: system.ServiceContextMode.MIGRATION,
    configuration
  });
  const client = await new mongo.MongoClient(env.MONGO_TEST_URL, { serverSelectionTimeoutMS: 5_000 }).connect();
  const db = new PowerSyncMongo(client, { database });
  return {
    db,
    context: { service_context: serviceContext },
    async [Symbol.asyncDispose]() {
      try {
        await db.drop();
      } finally {
        await client.close();
      }
    }
  };
}

test('accepts the skipped connection reporting migration from v1.15.8 upgrades', async () => {
  await using database = await openMigrationTestDatabase();
  const serviceContext = database.context.service_context;
  await using manager = serviceContext.migrations;
  await new MongoStorageModule().initialize(serviceContext);
  const history = database.db.db.collection<frameworkMigrations.MigrationState>('migrations');
  const original = '1752661449910-connection-reporting';
  const bucketIndex = '1760433882550-bucket-state-index2';
  const replacement = '1762790715147-connection-reporting2';
  const names = await manager.getPendingMigrations();
  const log = names
    .filter((name) => name !== original && name <= bucketIndex)
    .map((name) => ({ name, direction: frameworkMigrations.Direction.Up, timestamp: new Date() }));
  await history.insertOne({ last_run: bucketIndex, log });

  // The replacement must still run when upgrading directly from v1.15.8.
  expect((await manager.getPendingMigrations())[0]).toBe(replacement);
  await manager.migrate({ direction: frameworkMigrations.Direction.Up, migrationContext: database.context });
  // Keep the historical gap intact. Only migrations that actually ran may be appended.
  const upgraded = await history.findOne();
  expect(upgraded?.log.slice(0, log.length)).toEqual(log);
  expect(upgraded?.log.map(({ name }) => name)).toEqual(names.filter((name) => name !== original));
  await manager.ensureMigrations();

  // The exception must not hide a missing replacement.
  await history.updateOne({}, { $pull: { log: { name: replacement } } });
  await expect(manager.getPendingMigrations()).rejects.toThrow(replacement);
});

// A self-hosted API can deploy a sync config before MongoDB storage migrations run.
// The state migration used to treat the active stream's missing legacy flags as a reason to mark it STOP.
test('preserves an active sync config deployed before the state migration', async () => {
  await using database = await openMigrationTestDatabase();
  await using factory = new MongoBucketStorage(database.db, { replicationStreamNamePrefix: 'test_' });
  const stream = await factory.updateSyncRules(
    updateSyncRulesFromYaml(
      /* yaml */ `
        # sync config fixture.
        config:
          edition: 3
        streams:
          test:
            query: SELECT * FROM test
      `,
      { storageVersion: STORAGE_VERSION_2 }
    )
  );
  const bucketStorage = await getTestStorage(factory, stream);
  await using writer = await bucketStorage.createWriter(test_utils.BATCH_OPTIONS);
  await writer.markAllSnapshotDone('1/0');
  await writer.keepalive('1/0');

  const expectedActive = {
    replicationStream: { replicationStreamId: stream.replicationStreamId, state: storage.SyncRuleState.ACTIVE }
  };
  await expect(factory.getActiveSyncConfig()).resolves.toMatchObject(expectedActive);

  await migrateSyncRuleState(database.context);

  await expect(factory.getActiveSyncConfig()).resolves.toMatchObject(expectedActive);
});

test('backfills state from legacy flags after a downgrade and sync config replacement', async () => {
  await using database = await openMigrationTestDatabase();
  const syncRules = database.db.db.collection<{
    _id: number;
    state?: storage.SyncRuleState;
    active?: boolean;
    replicating?: boolean;
    auto_activate?: boolean;
  }>(database.db.sync_rules.collectionName);
  await syncRules.insertMany([
    { _id: 1, state: storage.SyncRuleState.ACTIVE },
    { _id: 2, state: storage.SyncRuleState.PROCESSING },
    { _id: 3, state: storage.SyncRuleState.STOP }
  ]);

  await revertSyncRuleState(database.context);

  await expect(syncRules.find().sort({ _id: 1 }).toArray()).resolves.toEqual([
    { _id: 1, active: true, replicating: true },
    { _id: 2, active: false, replicating: true, auto_activate: true },
    { _id: 3, active: false, replicating: false, auto_activate: false }
  ]);

  // A legacy service stops the active stream and activates the replacement using the flags.
  await syncRules.updateOne({ _id: 1 }, { $set: { active: false, replicating: false, auto_activate: false } });
  await syncRules.updateOne({ _id: 2 }, { $set: { active: true, auto_activate: false } });

  await migrateSyncRuleState(database.context);

  await expect(
    syncRules
      .find({}, { projection: { state: 1 } })
      .sort({ _id: 1 })
      .toArray()
  ).resolves.toEqual([
    { _id: 1, state: storage.SyncRuleState.STOP },
    { _id: 2, state: storage.SyncRuleState.ACTIVE },
    { _id: 3, state: storage.SyncRuleState.STOP }
  ]);
});
