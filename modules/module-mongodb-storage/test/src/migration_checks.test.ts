import { mongo } from '@powersync/lib-service-mongodb';
import { ErrorCode, logger } from '@powersync/lib-services-framework';
import { migrations, RouteAPI, routes, system, updateSyncRulesFromYaml, utils } from '@powersync/service-core';
import { MongoBucketStorage, MongoStorageModule } from '@powersync/service-module-mongodb-storage';
import { expect, test } from 'vitest';
import { env } from './env.js';

// A self-hosted API can stay online while its MongoDB storage is reset. If a deploy writes a checkpoint
// notification before migrations run, MongoDB can create checkpoint_events as an uncapped collection.
test('requires migrations before deploying a sync config and checks again after a live storage drop', async () => {
  const database = `powersync_migration_check_${new mongo.ObjectId().toHexString()}`;
  const configuration = await new utils.CompoundConfigCollector().collectConfig({
    config_base64: Buffer.from(
      JSON.stringify({ storage: { type: 'mongodb', uri: env.MONGO_TEST_URL, database } })
    ).toString('base64')
  });
  const serviceContext = new system.ServiceContextContainer({
    serviceMode: system.ServiceContextMode.API,
    configuration
  });
  await new MongoStorageModule().initialize(serviceContext);
  serviceContext.routerEngine.registerAPI({
    getParseSyncRulesOptions: () => ({ defaultSchema: 'test' }),
    validateSourceCapabilities: async () => []
  } as unknown as RouteAPI);

  const content = /* yaml */ `
    # sync config fixture.
    config:
      edition: 3
    streams:
      test:
        query: SELECT * FROM test
  `;
  const deploy = () =>
    routes.endpoints.deploySyncRules.handler({
      context: { service_context: serviceContext, logger },
      request: { headers: {}, hostname: '', protocol: 'http' },
      params: { content }
    });
  const pendingMigrations = {
    errorData: {
      code: ErrorCode.PSYNC_S1007,
      status: 503,
      details: expect.stringContaining('`migrate up`')
    }
  };
  const update = updateSyncRulesFromYaml(content);

  try {
    await serviceContext.lifeCycleEngine.start();
    const factory = serviceContext.storageEngine.activeBucketStorage as MongoBucketStorage;

    try {
      // Before the initial migrations, both API and direct storage deploys should leave the database empty.
      await expect(deploy()).rejects.toMatchObject(pendingMigrations);
      await expect(factory.updateSyncRules(update)).rejects.toMatchObject(pendingMigrations);
      await expect(factory.db.db.listCollections().toArray()).resolves.toEqual([]);

      await migrations.ensureAutomaticMigrations({ serviceContext });
      await expect(deploy()).resolves.toHaveProperty('slot_name');
      expect(await factory.db.checkpoint_events.isCapped()).toBe(true);

      const stored = await factory.updateSyncRules(update);
      // Remove only the migration history so recovery still has a stored config to replace.
      await factory.db.db.collection('migrations').deleteMany({});
      await factory.restartReplication(stored.replicationStreamId);
      const replacement = (await factory.getDeployingSyncConfig())?.replicationStream;
      expect(replacement).toBeDefined();
      expect(replacement?.replicationStreamId).not.toBe(stored.replicationStreamId);

      // Keep the API running while dropping the database and recreating it with an unrelated collection.
      await factory.db.drop();
      await factory.db.db.collection('test').insertOne({});
      await expect(factory.updateSyncRules(update)).rejects.toMatchObject(pendingMigrations);
      await expect(deploy()).rejects.toMatchObject(pendingMigrations);
      const collections = await factory.db.db.listCollections({}, { nameOnly: true }).toArray();
      expect(collections.map(({ name }) => name)).toEqual(['test']);

      // Recovery of the stale stream ID leaves the checkpoint collection absent.
      await factory.restartReplication(stored.replicationStreamId);
      const checkpointEvents = factory.db.db.listCollections({ name: factory.db.checkpoint_events.collectionName });
      await expect(checkpointEvents.hasNext()).resolves.toBe(false);

      await migrations.ensureAutomaticMigrations({ serviceContext });
      await expect(deploy()).resolves.toHaveProperty('slot_name');
      expect(await factory.db.checkpoint_events.isCapped()).toBe(true);
    } finally {
      await factory.db.drop();
    }
  } finally {
    await serviceContext.lifeCycleEngine.stop();
  }
}, 15_000);
