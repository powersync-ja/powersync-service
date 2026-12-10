import { getMongoSourceBatchSize } from '@module/replication/MongoSourceBatchSize.js';
import { mongo } from '@powersync/lib-service-mongodb';
import { test_utils as mongoStorage } from '@powersync/service-module-mongodb-storage';
import { describe, expect, test, vi } from 'vitest';
import { openChangeStreamTestContext } from './change_stream_test_setup.js';
import { env } from './env.js';

const CONFIG = /* yaml */ `
  # Sync config fixture.
  config:
    edition: 3
  streams:
    items:
      query: SELECT _id AS id, description FROM test_data
`;

const PROFILES = [
  { profile: 'small', rows: 8_000 },
  { profile: 'medium', rows: 16_000 },
  { profile: 'large', rows: 32_000 }
] as const;

describe('MongoDB source batch sizing', () => {
  test('keeps the historical row limit without storage hints and preserves explicit overrides', () => {
    expect(getMongoSourceBatchSize({})).toBe(6_000);
    expect(getMongoSourceBatchSize({ replicationInputBatchSize: 8_000 }, 3)).toBe(3);
    expect(getMongoSourceBatchSize({}, 5)).toBe(5);
  });

  test.skipIf(!env.TEST_MONGO_STORAGE).each(PROFILES)(
    '$profile coordinates real snapshot queries and change stream requests with storage',
    async ({ profile, rows }) => {
      const gen = mongoStorage.mongoTestStorageFactoryGenerator({
        url: env.MONGO_TEST_URL,
        isCI: env.CI,
        replicationBatchSize: profile,
        supportsMultipleSyncConfigs: true
      });
      await using context = await openChangeStreamTestContext(gen.factory, { storageVersion: 4 });
      await context.updateSyncRules(CONFIG);
      expect(getMongoSourceBatchSize(context.storage!)).toBe(rows);
      await context.db.collection<{ _id: string; description: string }>('test_data').insertMany([
        { _id: 'A', description: 'first' },
        { _id: 'B', description: 'second' }
      ]);
      using find = vi.spyOn(mongo.Collection.prototype, 'find');
      using command = vi.spyOn(mongo.Db.prototype, 'command');
      await context.replicateSnapshot();
      await context.getCheckpoint();
      expect(find.mock.calls.some(([, options]) => options?.limit === rows && options?.batchSize === rows + 1)).toBe(
        true
      );
      expect(command.mock.calls.some(([command]) => command.getMore != null && command.batchSize === rows)).toBe(true);
    },
    30_000
  );
});
