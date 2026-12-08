import {
  DEFAULT_MONGO_REPLICATION_QUERY_PROVIDER,
  singleSnapshotPartition
} from '@module/replication/MongoReplicationQueryProvider.js';
import { mongo } from '@powersync/lib-service-mongodb';
import { describe, expect, test, vi } from 'vitest';
import { openChangeStreamTestContext } from './change_stream_test_setup.js';
import { DATABASE_TYPE, DatabaseType } from './DatabaseType.js';
import { describeWithStorage } from './util.js';

describe.skipIf(DATABASE_TYPE == DatabaseType.DOCUMENTDB)('MongoDB snapshot query provider', () => {
  describeWithStorage({ timeout: 30_000 }, ({ factory, storageVersion }) => {
    test.each([
      { filtered: false, retryUnknown: false },
      { filtered: true, retryUnknown: false },
      { filtered: true, retryUnknown: true }
    ])('pages snapshots: %j', async ({ filtered, retryUnknown }) => {
      // Run the same snapshot with and without a provider predicate. The filtered case selects even
      // ids between 2 and 12 whose label is exactly 'live'; null must preserve the full snapshot.
      const getSnapshotPartitions = vi.fn(async () =>
        singleSnapshotPartition(
          filtered
            ? {
                $expr: {
                  $and: [
                    { $gt: ['$_id', 2] },
                    { $lt: ['$_id', 12] },
                    { $eq: [{ $mod: ['$_id', 2] }, 0] },
                    { $eq: ['$label', 'live'] }
                  ]
                }
              }
            : null
        )
      );
      await using context = await openChangeStreamTestContext(factory, {
        storageVersion,
        streamOptions: {
          snapshotChunkLength: 2,
          createReplicationQueryProvider: ({ connectionTag, defaultSchema, syncConfig }) => {
            // Providers need the actual source namespace and parsed source-table options to build their
            // predicates. This sync config has no source-table options, so those are empty.
            expect(connectionTag).toBe(context.connectionTag);
            expect(defaultSchema).toBe(context.db.databaseName);
            expect(syncConfig.sourceTableConfig).toEqual({});
            return { ...DEFAULT_MONGO_REPLICATION_QUERY_PROVIDER, getSnapshotPartitions };
          }
        }
      });
      await context.updateSyncRules(/* yaml */ `
        # Sync config fixture.
        config:
          edition: 3
        streams:
          global:
            query: SELECT _id AS id, label FROM documents
      `);
      // The collection treats 'LIVE' and 'live' as equal by default. Provider filters use simple
      // collation, so id 6 must be excluded for its 'LIVE' label even though it passes the id conditions.
      const collection = await context.db.createCollection<{ _id: number; label: string }>('documents', {
        collation: { locale: 'en', strength: 2 }
      });
      await collection.insertMany(
        Array.from({ length: 14 }, (_, i) => ({ _id: i + 1, label: (i + 1) % 3 == 0 ? 'LIVE' : 'live' }))
      );
      const count = vi.spyOn(mongo.Collection.prototype, 'countDocuments');
      const metadata = vi.spyOn(mongo.Collection.prototype, 'estimatedDocumentCount');
      try {
        if (retryUnknown) {
          // Leave the queued estimate unknown, then let the snapshot retry against the real source.
          count.mockRejectedValueOnce(new Error('count unavailable'));
          metadata.mockRejectedValueOnce(new Error('metadata unavailable'));
        }
        await context.replicateSnapshot();
        expect(count).toHaveBeenCalledTimes(retryUnknown ? 2 : filtered ? 1 : 0);
        expect(metadata).toHaveBeenCalledTimes(retryUnknown ? 1 : filtered ? 0 : 2);
      } finally {
        count.mockRestore();
        metadata.mockRestore();
      }
      const rows = (await context.getBucketData('global|0[]')).filter((op) => op.op == 'PUT');
      // Matching ids 4, 8 and 10 require two pages at a page size of two. After the first page ends
      // at id 8, pagination adds its own $expr requiring _id > 8. It must combine that condition
      // with the provider's $expr: id 10 is included, while ids 9 and 11 through 14 remain excluded.
      // Replacing the provider predicate with the continuation predicate would admit those extra rows.
      // With no provider filter, pagination must return all 14 documents instead.
      expect(rows.map((op) => op.object_id).sort()).toEqual(
        (filtered ? [4, 8, 10] : Array.from({ length: 14 }, (_, i) => i + 1)).map(String).sort()
      );
      expect(getSnapshotPartitions).toHaveBeenCalledWith(
        expect.objectContaining({
          table: expect.objectContaining({ schema: context.db.databaseName, name: 'documents' })
        })
      );
    });

    test('rejects unsupported sources before opening snapshot or streaming queries', async () => {
      // Simulate a provider requiring a capability the source does not support. Replication must
      // surface that validation error before asking the provider to open a stream or select snapshot rows.
      const validateSource = vi.fn(async () => {
        throw new Error('unsupported test source');
      });
      const openChangeStream = vi.fn(DEFAULT_MONGO_REPLICATION_QUERY_PROVIDER.openChangeStream);
      const getSnapshotPartitions = vi.fn(DEFAULT_MONGO_REPLICATION_QUERY_PROVIDER.getSnapshotPartitions);
      const estimateSnapshotCount = vi.fn(DEFAULT_MONGO_REPLICATION_QUERY_PROVIDER.estimateSnapshotCount);
      await using context = await openChangeStreamTestContext(factory, {
        storageVersion,
        streamOptions: {
          createReplicationQueryProvider: () => ({
            validateSource,
            openChangeStream,
            getSnapshotPartitions,
            estimateSnapshotCount
          })
        }
      });
      await context.updateSyncRules(/* yaml */ `
        # Sync config fixture.
        config:
          edition: 3
        streams:
          global:
            query: SELECT _id AS id FROM documents
      `);
      await expect(context.replicateSnapshot()).rejects.toThrow('unsupported test source');
      expect(validateSource).toHaveBeenCalledWith({
        connectionManager: context.connectionManager,
        isDocumentDb: false
      });
      // Spies delegate to the real default hooks if invoked, but validation should prevent every call.
      expect(openChangeStream).not.toHaveBeenCalled();
      expect(getSnapshotPartitions).not.toHaveBeenCalled();
      expect(estimateSnapshotCount).not.toHaveBeenCalled();
    });
  });
});
