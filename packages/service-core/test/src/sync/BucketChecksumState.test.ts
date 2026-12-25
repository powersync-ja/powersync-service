import {
  BucketChecksum,
  BucketChecksumState,
  BucketChecksumStateOptions,
  BucketChecksumStateStorage,
  CHECKPOINT_INVALIDATE_ALL,
  ChecksumMap,
  InternalOpId,
  JwtPayload,
  ParameterSetLimitExceededError,
  ReplicationCheckpoint,
  StreamingSyncRequest,
  SyncContext,
  WatchFilterEvent
} from '@/index.js';
import { JSONBig } from '@powersync/service-jsonbig';
import {
  nodeSqlite,
  ParameterIndexLookupCreator,
  ParameterLookupDefinitionId,
  ParameterLookupRows,
  ParameterLookupScope,
  parseSyncConfig,
  ScopedParameterLookup,
  SourceTableRef,
  TablePattern,
  versionedHydrationState
} from '@powersync/service-sync-rules';
import * as sqlite from 'node:sqlite';
import { beforeEach, describe, expect, test } from 'vitest';

describe('BucketChecksumState', () => {
  const LOOKUP_SOURCE: ParameterIndexLookupCreator = {
    get sourceId(): ParameterLookupDefinitionId {
      return {
        lookupName: 'lookup',
        queryId: '0'
      };
    },
    getSourceTables(): Set<TablePattern> {
      return new Set();
    },
    createEvaluator() {
      return {
        evaluateParameterRow() {
          return [];
        }
      };
    },
    tableSyncsParameters(_table: SourceTableRef): boolean {
      return false;
    }
  };

  function lookupScope(lookupName: string, queryId: string): ParameterLookupScope {
    return { lookupName, queryId, source: LOOKUP_SOURCE };
  }

  // Single global[] bucket.
  // We don't care about data in these tests
  const SYNC_RULES_GLOBAL = parseSyncConfig(
    `
bucket_definitions:
  global:
    data: []
    `,
    { defaultSchema: 'public' }
  ).config.hydrate({ hydrationState: versionedHydrationState(1), sqlite: nodeSqlite(sqlite) });

  // global[1] and global[2]
  const SYNC_RULES_GLOBAL_TWO = parseSyncConfig(
    `
bucket_definitions:
  global:
    parameters:
      - select 1 as id
      - select 2 as id
    data: []
    `,
    { defaultSchema: 'public' }
  ).config.hydrate({ hydrationState: versionedHydrationState(2), sqlite: nodeSqlite(sqlite) });

  // by_project[n]
  const SYNC_RULES_DYNAMIC = parseSyncConfig(
    `
bucket_definitions:
  by_project:
    parameters: select id from projects where user_id = request.user_id()
    data: []
    `,
    { defaultSchema: 'public' }
  ).config.hydrate({ hydrationState: versionedHydrationState(3), sqlite: nodeSqlite(sqlite) });

  const syncContext = new SyncContext({
    maxBuckets: 100,
    maxParameterQueryResults: 100,
    maxDataFetchConcurrency: 10
  });

  const syncRequest: StreamingSyncRequest = {};
  const tokenPayload = new JwtPayload({ sub: '' });

  function bucketStarts(requests: { bucket: string; start: InternalOpId }[]) {
    return new Map(requests.map((request) => [request.bucket, request.start]));
  }

  test('global bucket with update', async () => {
    const storage = new MockBucketChecksumStateStorage();
    // Set intial state
    storage.updateTestChecksum({ bucket: '1#global[]', checksum: 1, count: 1 });

    const state = new BucketChecksumState({
      syncContext,
      syncRequest,
      tokenPayload,
      syncRules: SYNC_RULES_GLOBAL,
      bucketStorage: storage
    });

    const line = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(1n),
      writeCheckpoint: null,
      update: CHECKPOINT_INVALIDATE_ALL
    }))!;
    line.advance();
    expect(line.checkpointLine).toEqual({
      checkpoint: {
        buckets: [{ bucket: '1#global[]', checksum: 1, count: 1, priority: 3, subscriptions: [{ default: 0 }] }],
        last_op_id: '1',
        write_checkpoint: undefined,
        streams: [{ name: 'global', is_default: true, errors: [] }]
      }
    });
    expect(line.bucketsToFetch).toMatchObject([
      {
        bucket: '1#global[]',
        priority: 3
      }
    ]);
    expect(line.bucketDataRequestHint).toEqual('bulk');
    // This is the bucket data to be fetched
    expect(bucketStarts(line.getFilteredBucketPositions())).toEqual(new Map([['1#global[]', 0n]]));

    // This similuates the bucket data being sent
    line.advance();
    line.updateBucketPosition({ bucket: '1#global[]', nextAfter: 1n, hasMore: false });

    // Update bucket storage state
    storage.updateTestChecksum({ bucket: '1#global[]', checksum: 2, count: 2 });

    // Now we get a new line
    const line2 = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(2n),
      writeCheckpoint: null,
      update: {
        updatedDataBuckets: new Set(['1#global[]']),
        invalidateDataBuckets: false,
        updatedParameterLookups: new Set(),
        invalidateParameterBuckets: false
      }
    }))!;
    line2.advance();
    expect(line2.checkpointLine).toEqual({
      checkpoint_diff: {
        removed_buckets: [],
        updated_buckets: [
          { bucket: '1#global[]', checksum: 2, count: 2, priority: 3, subscriptions: [{ default: 0 }] }
        ],
        last_op_id: '2',
        write_checkpoint: undefined
      }
    });
    expect(bucketStarts(line2.getFilteredBucketPositions())).toEqual(new Map([['1#global[]', 1n]]));
    expect(line2.bucketDataRequestHint).toEqual('incremental');
  });

  test('buckets downloaded up to the checkpoint are not fetched again', async () => {
    const storage = new MockBucketChecksumStateStorage();
    storage.updateTestChecksum({ bucket: '1#global[]', checksum: 1, count: 1 });

    const state = new BucketChecksumState({
      syncContext,
      syncRequest,
      tokenPayload,
      syncRules: SYNC_RULES_GLOBAL,
      bucketStorage: storage
    });

    const line = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(2n),
      writeCheckpoint: null,
      update: CHECKPOINT_INVALIDATE_ALL
    }))!;
    line.advance();

    line.updateBucketPosition({ bucket: '1#global[]', nextAfter: 1n, hasMore: true });
    expect(bucketStarts(line.getFilteredBucketPositions())).toEqual(new Map([['1#global[]', 1n]]));

    line.updateBucketPosition({ bucket: '1#global[]', nextAfter: 2n, hasMore: true });
    expect(bucketStarts(line.getFilteredBucketPositions())).toEqual(new Map());

    // The next checkpoint has new data for the bucket.
    storage.updateTestChecksum({ bucket: '1#global[]', checksum: 2, count: 2 });
    const line2 = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(3n),
      writeCheckpoint: null,
      update: CHECKPOINT_INVALIDATE_ALL
    }))!;
    line2.advance();
    expect(bucketStarts(line2.getFilteredBucketPositions())).toEqual(new Map([['1#global[]', 2n]]));
  });

  test('unfinished bulk bucket does not make checkpoint diff bulk', async () => {
    const storage = new MockBucketChecksumStateStorage();
    storage.updateTestChecksum({ bucket: '1#global[]', checksum: 1, count: 1 });

    const state = new BucketChecksumState({
      syncContext,
      syncRequest,
      tokenPayload,
      syncRules: SYNC_RULES_GLOBAL,
      bucketStorage: storage
    });

    const line = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(1n),
      writeCheckpoint: null,
      update: CHECKPOINT_INVALIDATE_ALL
    }))!;
    line.advance();
    line.updateBucketPosition({ bucket: '1#global[]', nextAfter: 1n, hasMore: true });

    storage.updateTestChecksum({ bucket: '1#global[]', checksum: 2, count: 2 });

    const line2 = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(2n),
      writeCheckpoint: null,
      update: {
        updatedDataBuckets: new Set(['1#global[]']),
        invalidateDataBuckets: false,
        updatedParameterLookups: new Set(),
        invalidateParameterBuckets: false
      }
    }))!;
    line2.advance();

    expect(line2.bucketDataRequestHint).toEqual('incremental');
    expect(bucketStarts(line2.getFilteredBucketPositions())).toEqual(new Map([['1#global[]', 1n]]));
  });

  test('global bucket with initial state', async () => {
    // This tests the client sending an initial state
    // This does not affect the checkpoint, but does affect the data to be fetched
    /// (getFilteredBucketStates)
    const storage = new MockBucketChecksumStateStorage();
    // Set intial state
    storage.updateTestChecksum({ bucket: '1#global[]', checksum: 1, count: 1 });

    const state = new BucketChecksumState({
      syncContext,
      tokenPayload,
      // Client sets the initial state here
      syncRequest: { buckets: [{ name: '1#global[]', after: '1' }] },
      syncRules: SYNC_RULES_GLOBAL,
      bucketStorage: storage
    });

    const line = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(1n),
      writeCheckpoint: null,
      update: CHECKPOINT_INVALIDATE_ALL
    }))!;
    line.advance();
    expect(line.checkpointLine).toEqual({
      checkpoint: {
        buckets: [{ bucket: '1#global[]', checksum: 1, count: 1, priority: 3, subscriptions: [{ default: 0 }] }],
        last_op_id: '1',
        write_checkpoint: undefined,
        streams: [{ name: 'global', is_default: true, errors: [] }]
      }
    });
    expect(line.bucketsToFetch).toMatchObject([
      {
        bucket: '1#global[]',
        priority: 3
      }
    ]);
    // This is the main difference between this and the previous test
    expect(bucketStarts(line.getFilteredBucketPositions())).toEqual(new Map([['1#global[]', 1n]]));
  });

  test('multiple static buckets', async () => {
    const storage = new MockBucketChecksumStateStorage();
    // Set intial state
    storage.updateTestChecksum({ bucket: '2#global[1]', checksum: 1, count: 1 });
    storage.updateTestChecksum({ bucket: '2#global[2]', checksum: 1, count: 1 });

    const state = new BucketChecksumState({
      syncContext,
      tokenPayload,
      syncRequest,
      syncRules: SYNC_RULES_GLOBAL_TWO,
      bucketStorage: storage
    });

    const line = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(1n),
      writeCheckpoint: null,
      update: CHECKPOINT_INVALIDATE_ALL
    }))!;
    expect(line.checkpointLine).toEqual({
      checkpoint: {
        buckets: [
          { bucket: '2#global[1]', checksum: 1, count: 1, priority: 3, subscriptions: [{ default: 0 }] },
          { bucket: '2#global[2]', checksum: 1, count: 1, priority: 3, subscriptions: [{ default: 0 }] }
        ],
        last_op_id: '1',
        write_checkpoint: undefined,
        streams: [{ name: 'global', is_default: true, errors: [] }]
      }
    });
    expect(line.bucketsToFetch).toMatchObject([
      {
        bucket: '2#global[1]',
        priority: 3
      },
      {
        bucket: '2#global[2]',
        priority: 3
      }
    ]);
    line.advance();

    storage.updateTestChecksum({ bucket: '2#global[1]', checksum: 2, count: 2 });
    storage.updateTestChecksum({ bucket: '2#global[2]', checksum: 2, count: 2 });

    const line2 = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(2n),
      writeCheckpoint: null,
      update: {
        ...CHECKPOINT_INVALIDATE_ALL,
        updatedDataBuckets: new Set(['2#global[1]', '2#global[2]']),
        invalidateDataBuckets: false
      }
    }))!;
    expect(line2.checkpointLine).toEqual({
      checkpoint_diff: {
        removed_buckets: [],
        updated_buckets: [
          { bucket: '2#global[1]', checksum: 2, count: 2, priority: 3, subscriptions: [{ default: 0 }] },
          { bucket: '2#global[2]', checksum: 2, count: 2, priority: 3, subscriptions: [{ default: 0 }] }
        ],
        last_op_id: '2',
        write_checkpoint: undefined
      }
    });
  });

  test('removing a static bucket', async () => {
    // This tests the client sending an initial state, with a bucket that we don't have.
    // This makes effectively no difference to the output. By not including the bucket
    // in the output, the client will remove the bucket.
    const storage = new MockBucketChecksumStateStorage();

    const state = new BucketChecksumState({
      syncContext,
      tokenPayload,
      // Client sets the initial state here
      syncRequest: { buckets: [{ name: 'something_here[]', after: '1' }] },
      syncRules: SYNC_RULES_GLOBAL,
      bucketStorage: storage
    });

    storage.updateTestChecksum({ bucket: '1#global[]', checksum: 1, count: 1 });

    const line = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(1n),
      writeCheckpoint: null,
      update: CHECKPOINT_INVALIDATE_ALL
    }))!;
    line.advance();
    expect(line.checkpointLine).toEqual({
      checkpoint: {
        buckets: [{ bucket: '1#global[]', checksum: 1, count: 1, priority: 3, subscriptions: [{ default: 0 }] }],
        last_op_id: '1',
        write_checkpoint: undefined,
        streams: [{ name: 'global', is_default: true, errors: [] }]
      }
    });
    expect(line.bucketsToFetch).toMatchObject([
      {
        bucket: '1#global[]',
        priority: 3
      }
    ]);
    expect(bucketStarts(line.getFilteredBucketPositions())).toEqual(new Map([['1#global[]', 0n]]));
  });

  test('invalidating individual bucket', async () => {
    // We manually control the filter events here.

    const storage = new MockBucketChecksumStateStorage();
    // Set initial state
    storage.updateTestChecksum({ bucket: '2#global[1]', checksum: 1, count: 1 });
    storage.updateTestChecksum({ bucket: '2#global[2]', checksum: 1, count: 1 });

    const state = new BucketChecksumState({
      syncContext,
      tokenPayload,
      syncRequest,
      syncRules: SYNC_RULES_GLOBAL_TWO,
      bucketStorage: storage
    });

    // We specifically do not set this here, so that we have manual control over the events.
    // storage.filter = state.checkpointFilter;

    const line = await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(1n),
      writeCheckpoint: null,
      update: CHECKPOINT_INVALIDATE_ALL
    });
    line!.advance();
    line!.updateBucketPosition({ bucket: '2#global[1]', nextAfter: 1n, hasMore: false });
    line!.updateBucketPosition({ bucket: '2#global[2]', nextAfter: 1n, hasMore: false });

    storage.updateTestChecksum({ bucket: '2#global[1]', checksum: 2, count: 2 });
    storage.updateTestChecksum({ bucket: '2#global[2]', checksum: 2, count: 2 });

    const line2 = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(2n),
      writeCheckpoint: null,
      update: {
        ...CHECKPOINT_INVALIDATE_ALL,
        // Invalidate the state for global[1] - will only re-check the single bucket.
        // This is essentially inconsistent state, but is the simplest way to test that
        // the filter is working.
        updatedDataBuckets: new Set(['2#global[1]']),
        invalidateDataBuckets: false
      }
    }))!;
    expect(line2.checkpointLine).toEqual({
      checkpoint_diff: {
        removed_buckets: [],
        updated_buckets: [
          // This does not include global[2], since it was not invalidated.
          { bucket: '2#global[1]', checksum: 2, count: 2, priority: 3, subscriptions: [{ default: 0 }] }
        ],
        last_op_id: '2',
        write_checkpoint: undefined
      }
    });
    expect(line2.bucketsToFetch).toMatchObject([{ bucket: '2#global[1]', priority: 3 }]);
  });

  test('invalidating all buckets', async () => {
    // We manually control the filter events here.
    const storage = new MockBucketChecksumStateStorage();

    const state = new BucketChecksumState({
      syncContext,
      tokenPayload,
      syncRequest,
      syncRules: SYNC_RULES_GLOBAL_TWO,
      bucketStorage: storage
    });

    // We specifically do not set this here, so that we have manual control over the events.
    // storage.filter = state.checkpointFilter;

    // Set initial state
    storage.updateTestChecksum({ bucket: '2#global[1]', checksum: 1, count: 1 });
    storage.updateTestChecksum({ bucket: '2#global[2]', checksum: 1, count: 1 });

    const line = await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(1n),
      writeCheckpoint: null,
      update: CHECKPOINT_INVALIDATE_ALL
    });

    line!.advance();

    storage.updateTestChecksum({ bucket: '2#global[1]', checksum: 2, count: 2 });
    storage.updateTestChecksum({ bucket: '2#global[2]', checksum: 2, count: 2 });

    const line2 = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(2n),
      writeCheckpoint: null,
      // Invalidate the state - will re-check all buckets
      update: CHECKPOINT_INVALIDATE_ALL
    }))!;
    expect(line2.checkpointLine).toEqual({
      checkpoint_diff: {
        removed_buckets: [],
        updated_buckets: [
          { bucket: '2#global[1]', checksum: 2, count: 2, priority: 3, subscriptions: [{ default: 0 }] },
          { bucket: '2#global[2]', checksum: 2, count: 2, priority: 3, subscriptions: [{ default: 0 }] }
        ],
        last_op_id: '2',
        write_checkpoint: undefined
      }
    });
    expect(line2.bucketsToFetch).toMatchObject([
      { bucket: '2#global[1]', priority: 3 },
      { bucket: '2#global[2]', priority: 3 }
    ]);
  });

  test('interrupt and resume static buckets checkpoint', async () => {
    const storage = new MockBucketChecksumStateStorage();
    // Set intial state
    storage.updateTestChecksum({ bucket: '2#global[1]', checksum: 3, count: 3 });
    storage.updateTestChecksum({ bucket: '2#global[2]', checksum: 3, count: 3 });

    const state = new BucketChecksumState({
      syncContext,
      tokenPayload,
      syncRequest,
      syncRules: SYNC_RULES_GLOBAL_TWO,
      bucketStorage: storage
    });

    const line = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(3n),
      writeCheckpoint: null,
      update: CHECKPOINT_INVALIDATE_ALL
    }))!;
    line.advance();
    expect(line.checkpointLine).toEqual({
      checkpoint: {
        buckets: [
          { bucket: '2#global[1]', checksum: 3, count: 3, priority: 3, subscriptions: [{ default: 0 }] },
          { bucket: '2#global[2]', checksum: 3, count: 3, priority: 3, subscriptions: [{ default: 0 }] }
        ],
        last_op_id: '3',
        write_checkpoint: undefined,
        streams: [{ name: 'global', is_default: true, errors: [] }]
      }
    });
    expect(line.bucketsToFetch).toMatchObject([
      {
        bucket: '2#global[1]',
        priority: 3
      },
      {
        bucket: '2#global[2]',
        priority: 3
      }
    ]);

    // This is the bucket data to be fetched
    expect(bucketStarts(line.getFilteredBucketPositions())).toEqual(
      new Map([
        ['2#global[1]', 0n],
        ['2#global[2]', 0n]
      ])
    );

    // No data changes here.
    // We simulate partial data sent, before a checkpoint is interrupted.
    line.advance();
    line.updateBucketPosition({ bucket: '2#global[1]', nextAfter: 3n, hasMore: false });
    line.updateBucketPosition({ bucket: '2#global[2]', nextAfter: 1n, hasMore: true });
    storage.updateTestChecksum({ bucket: '2#global[1]', checksum: 4, count: 4 });

    const line2 = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(4n),
      writeCheckpoint: null,
      update: {
        ...CHECKPOINT_INVALIDATE_ALL,
        invalidateDataBuckets: false,
        updatedDataBuckets: new Set(['2#global[1]'])
      }
    }))!;
    line2.advance();
    expect(line2.checkpointLine).toEqual({
      checkpoint_diff: {
        removed_buckets: [],
        updated_buckets: [
          {
            bucket: '2#global[1]',
            checksum: 4,
            count: 4,
            priority: 3,
            subscriptions: [{ default: 0 }]
          }
        ],
        last_op_id: '4',
        write_checkpoint: undefined
      }
    });
    // This should contain both buckets, even though only one changed.
    expect(line2.bucketsToFetch).toMatchObject([
      {
        bucket: '2#global[1]',
        priority: 3
      },
      {
        bucket: '2#global[2]',
        priority: 3
      }
    ]);

    expect(bucketStarts(line2.getFilteredBucketPositions())).toEqual(
      new Map([
        ['2#global[1]', 3n],
        ['2#global[2]', 1n]
      ])
    );
  });

  test('dynamic buckets with updates', async () => {
    const storage = new MockBucketChecksumStateStorage();
    // Set intial state
    storage.updateTestChecksum({ bucket: '3#by_project[1]', checksum: 1, count: 1 });
    storage.updateTestChecksum({ bucket: '3#by_project[2]', checksum: 1, count: 1 });
    storage.updateTestChecksum({ bucket: '3#by_project[3]', checksum: 1, count: 1 });

    const state = new BucketChecksumState({
      syncContext,
      tokenPayload: new JwtPayload({ sub: 'u1' }),
      syncRequest,
      syncRules: SYNC_RULES_DYNAMIC,
      bucketStorage: storage
    });

    const line = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(1n, (lookups) => {
        expect(lookups).toEqual([ScopedParameterLookup.direct(lookupScope('by_project', '1'), ['u1'])]);
        return [{ lookup: lookups[0], rows: [{ id: 1 }, { id: 2 }] }];
      }),
      writeCheckpoint: null,
      update: CHECKPOINT_INVALIDATE_ALL
    }))!;
    expect(line.checkpointLine).toEqual({
      checkpoint: {
        buckets: [
          {
            bucket: '3#by_project[1]',
            checksum: 1,
            count: 1,
            priority: 3,
            subscriptions: [{ default: 0 }]
          },
          {
            bucket: '3#by_project[2]',
            checksum: 1,
            count: 1,
            priority: 3,
            subscriptions: [{ default: 0 }]
          }
        ],
        last_op_id: '1',
        streams: [
          {
            is_default: true,
            name: 'by_project',
            errors: []
          }
        ],
        write_checkpoint: undefined
      }
    });
    expect(line.bucketsToFetch).toMatchObject([
      {
        bucket: '3#by_project[1]',
        priority: 3
      },
      {
        bucket: '3#by_project[2]',
        priority: 3
      }
    ]);
    line.advance();
    // This is the bucket data to be fetched
    expect(bucketStarts(line.getFilteredBucketPositions())).toEqual(
      new Map([
        ['3#by_project[1]', 0n],
        ['3#by_project[2]', 0n]
      ])
    );

    line.advance();
    line.updateBucketPosition({ bucket: '3#by_project[1]', nextAfter: 1n, hasMore: false });
    line.updateBucketPosition({ bucket: '3#by_project[2]', nextAfter: 1n, hasMore: false });

    // Now we get a new line
    const line2 = (await state.buildNextCheckpointLine({
      base: storage.makeCheckpoint(2n, (lookups) => {
        expect(lookups).toEqual([ScopedParameterLookup.direct(lookupScope('by_project', '1'), ['u1'])]);
        return [{ lookup: lookups[0], rows: [{ id: 1 }, { id: 2 }, { id: 3 }] }];
      }),
      writeCheckpoint: null,
      update: {
        invalidateDataBuckets: false,
        updatedDataBuckets: new Set(),
        updatedParameterLookups: new Set([JSONBig.stringify(['by_project', '1', 'u1'])]),
        invalidateParameterBuckets: false
      }
    }))!;
    line2.advance();
    expect(line2.checkpointLine).toEqual({
      checkpoint_diff: {
        removed_buckets: [],
        updated_buckets: [
          {
            bucket: '3#by_project[3]',
            checksum: 1,
            count: 1,
            priority: 3,
            subscriptions: [{ default: 0 }]
          }
        ],
        last_op_id: '2',
        write_checkpoint: undefined
      }
    });
    expect(bucketStarts(line2.getFilteredBucketPositions())).toEqual(new Map([['3#by_project[3]', 0n]]));
  });

  describe('streams', () => {
    let storage: MockBucketChecksumStateStorage;

    function checksumState(source: string | boolean, options?: Partial<BucketChecksumStateOptions>) {
      if (typeof source == 'boolean') {
        source = `
streams:
  stream:
    auto_subscribe: ${source}
    query: SELECT * FROM assets WHERE id IN ifnull(subscription.parameter('ids'), '["default"]');

config:
  edition: 2
`;
      }

      const rules = parseSyncConfig(source, {
        defaultSchema: 'public'
      }).config.hydrate({ hydrationState: versionedHydrationState(1), sqlite: nodeSqlite(sqlite) });

      return new BucketChecksumState({
        syncContext,
        syncRequest,
        tokenPayload,
        syncRules: rules,
        bucketStorage: storage,
        ...options
      });
    }

    beforeEach(() => {
      storage = new MockBucketChecksumStateStorage();
      storage.updateTestChecksum({ bucket: '1#stream|0["default"]', checksum: 1, count: 1 });
      storage.updateTestChecksum({ bucket: '1#stream|0["a"]', checksum: 1, count: 1 });
      storage.updateTestChecksum({ bucket: '1#stream|0["b"]', checksum: 1, count: 1 });
    });

    // Auto-subscription includes profiles in both cases. The explicit subscription adds another
    // inclusion reason and overrides priority 3 with priority 1; it does not enable the stream.
    test.each([false, true])(
      'fetches overlapping static and dynamic buckets only once (custom subscription: %s)',
      async (subscribe) => {
        // Alice's profile is selected directly through auth.user_id() and also
        // through her membership in her own group. Both branches resolve to the same bucket.
        const state = checksumState(
          /* yaml */ `
            # Select the same profile through static and dynamic parameters.
            config:
              edition: 3
            streams:
              profiles:
                auto_subscribe: true
                query: |
                  SELECT id, name FROM profiles
                  WHERE id = auth.user_id()
                     OR id IN (SELECT member_id FROM memberships WHERE owner_id = auth.user_id())
          `,
          {
            tokenPayload: new JwtPayload({ sub: 'alice' }),
            syncRequest: {
              streams: {
                subscriptions: subscribe ? [{ stream: 'profiles', parameters: null, override_priority: 1 }] : []
              }
            }
          }
        );
        const bucket = '1#profiles|0["alice"]';
        storage.updateTestChecksum({ bucket, checksum: 1, count: 1 });

        const line = (await state.buildNextCheckpointLine({
          // Supply the membership lookup result without a database. '0' is the generated
          // output column for member_id in the compiled parameter query.
          base: storage.makeCheckpoint(1n, (lookups) => [{ lookup: lookups[0], rows: [{ '0': 'alice' }] }]),
          writeCheckpoint: null,
          update: CHECKPOINT_INVALIDATE_ALL
        }))!;
        line.advance();

        // Check the request arrays directly: converting them to a Map would hide duplicates.
        // Postgres fetches operations once per request, so duplicates here duplicate the data.
        expect(line.bucketsToFetch.map((description) => description.bucket)).toEqual([bucket]);
        expect(line.getFilteredBucketPositions().map((request) => request.bucket)).toEqual([bucket]);
        // Merging must retain the default and any explicit subscription, using the lowest
        // numeric priority (the highest sync priority) among them.
        expect(line.checkpointLine).toMatchObject({
          checkpoint: {
            buckets: [
              {
                bucket,
                checksum: 1,
                count: 1,
                priority: subscribe ? 1 : 3,
                subscriptions: expect.arrayContaining(subscribe ? [{ default: 0 }, { sub: 0 }] : [{ default: 0 }])
              }
            ]
          }
        });

        // Only bucket data changes at this checkpoint, so reuse the cached membership result.
        // The first download is still pending; its next fetch must also contain only one request.
        // Incremental requests are already deduplicated by a Set, so also check the description:
        // it must retain the inclusion reasons from both the static and cached dynamic matches.
        storage.updateTestChecksum({ bucket, checksum: 2, count: 2 });
        const cachedLine = (await state.buildNextCheckpointLine({
          base: storage.makeCheckpoint(2n),
          writeCheckpoint: null,
          update: {
            invalidateDataBuckets: false,
            invalidateParameterBuckets: false,
            updatedDataBuckets: new Set([bucket]),
            updatedParameterLookups: new Set()
          }
        }))!;
        cachedLine.advance();
        expect(cachedLine.getFilteredBucketPositions().map((request) => request.bucket)).toEqual([bucket]);
        expect(cachedLine.bucketsToFetch).toMatchObject([
          {
            bucket,
            priority: subscribe ? 1 : 3,
            inclusion_reasons: expect.arrayContaining(subscribe ? ['default', { subscription: 0 }] : ['default'])
          }
        ]);
        expect(cachedLine.checkpointLine).toMatchObject({
          checkpoint_diff: {
            updated_buckets: [
              {
                bucket,
                checksum: 2,
                count: 2,
                priority: subscribe ? 1 : 3,
                subscriptions: expect.arrayContaining(subscribe ? [{ default: 0 }, { sub: 0 }] : [{ default: 0 }])
              }
            ]
          }
        });

        // Simulate Alice leaving the group by returning no membership rows. The direct auth
        // match must keep her bucket. Change its checksum so a new checkpoint line is emitted.
        storage.updateTestChecksum({ bucket, checksum: 3, count: 3 });
        const staticLine = (await state.buildNextCheckpointLine({
          base: storage.makeCheckpoint(3n, (lookups) => lookups.map((lookup) => ({ lookup, rows: [] }))),
          writeCheckpoint: null,
          update: CHECKPOINT_INVALIDATE_ALL
        }))!;
        staticLine.advance();
        expect(staticLine.getFilteredBucketPositions().map((request) => request.bucket)).toEqual([bucket]);
      }
    );

    test('preserves static subscription metadata when a dynamic match overlaps', async () => {
      const state = checksumState(
        /* yaml */ `
          # The explicit subscription contributes priority through its static match.
          config:
            edition: 3
          streams:
            profiles:
              auto_subscribe: true
              query: |
                SELECT id, name FROM profiles
                WHERE id = auth.user_id()
                   OR id IN (
                     SELECT member_id FROM memberships
                     WHERE owner_id = ifnull(subscription.parameter('owner_id'), auth.user_id())
                   )
        `,
        {
          tokenPayload: new JwtPayload({ sub: 'alice' }),
          syncRequest: {
            streams: {
              subscriptions: [{ stream: 'profiles', parameters: { owner_id: 'bob' }, override_priority: 1 }]
            }
          }
        }
      );
      const bucket = '1#profiles|0["alice"]';

      // Both subscriptions select Alice statically, but only the default subscription finds
      // her through memberships. Keeping only the dynamic description would lose sub: 0 and
      // its priority override. Check both the initial and cached incremental checkpoints.
      for (const checkpoint of [1n, 2n]) {
        storage.updateTestChecksum({ bucket, checksum: Number(checkpoint), count: Number(checkpoint) });
        const line = (await state.buildNextCheckpointLine({
          base: storage.makeCheckpoint(
            checkpoint,
            checkpoint === 1n
              ? (lookups) =>
                  lookups.map((lookup) => ({
                    lookup,
                    rows: lookup.values.includes('alice') ? [{ '0': 'alice' }] : []
                  }))
              : undefined
          ),
          writeCheckpoint: null,
          update:
            checkpoint === 1n
              ? CHECKPOINT_INVALIDATE_ALL
              : {
                  invalidateDataBuckets: false,
                  invalidateParameterBuckets: false,
                  updatedDataBuckets: new Set([bucket]),
                  updatedParameterLookups: new Set()
                }
        }))!;
        line.advance();
        expect(line.bucketsToFetch).toMatchObject([
          {
            bucket,
            priority: 1,
            inclusion_reasons: expect.arrayContaining(['default', { subscription: 0 }])
          }
        ]);
        const descriptions =
          'checkpoint' in line.checkpointLine
            ? line.checkpointLine.checkpoint.buckets
            : line.checkpointLine.checkpoint_diff.updated_buckets;
        expect(descriptions).toMatchObject([
          {
            bucket,
            priority: 1,
            subscriptions: expect.arrayContaining([{ default: 0 }, { sub: 0 }])
          }
        ]);
      }
    });

    test('includes defaults', async () => {
      const state = checksumState(true);
      const line = await state.buildNextCheckpointLine({
        base: storage.makeCheckpoint(1n),
        writeCheckpoint: null,
        update: CHECKPOINT_INVALIDATE_ALL
      })!;
      line?.advance();
      expect(line?.checkpointLine).toEqual({
        checkpoint: {
          buckets: [
            { bucket: '1#stream|0["default"]', checksum: 1, count: 1, priority: 3, subscriptions: [{ default: 0 }] }
          ],
          last_op_id: '1',
          write_checkpoint: undefined,
          streams: [{ name: 'stream', is_default: true, errors: [] }]
        }
      });
    });

    test('can exclude defaults', async () => {
      const state = checksumState(true, { syncRequest: { streams: { include_defaults: false, subscriptions: [] } } });

      const line = await state.buildNextCheckpointLine({
        base: storage.makeCheckpoint(1n),
        writeCheckpoint: null,
        update: CHECKPOINT_INVALIDATE_ALL
      })!;
      line?.advance();
      expect(line?.checkpointLine).toEqual({
        checkpoint: {
          buckets: [],
          last_op_id: '1',
          write_checkpoint: undefined,
          streams: []
        }
      });
    });

    test('custom subscriptions', async () => {
      const state = checksumState(true, {
        syncRequest: {
          streams: {
            subscriptions: [
              { stream: 'stream', parameters: { ids: '["a"]' }, override_priority: null },
              { stream: 'stream', parameters: { ids: '["b"]' }, override_priority: 1 }
            ]
          }
        }
      });

      const line = await state.buildNextCheckpointLine({
        base: storage.makeCheckpoint(1n),
        writeCheckpoint: null,
        update: CHECKPOINT_INVALIDATE_ALL
      })!;
      line?.advance();
      expect(line?.checkpointLine).toEqual({
        checkpoint: {
          buckets: [
            { bucket: '1#stream|0["a"]', checksum: 1, count: 1, priority: 3, subscriptions: [{ sub: 0 }] },
            { bucket: '1#stream|0["b"]', checksum: 1, count: 1, priority: 1, subscriptions: [{ sub: 1 }] },
            { bucket: '1#stream|0["default"]', checksum: 1, count: 1, priority: 3, subscriptions: [{ default: 0 }] }
          ],
          last_op_id: '1',
          write_checkpoint: undefined,
          streams: [{ name: 'stream', is_default: true, errors: [] }]
        }
      });
    });

    test('overlap between custom subscriptions', async () => {
      const state = checksumState(false, {
        syncRequest: {
          streams: {
            subscriptions: [
              { stream: 'stream', parameters: { ids: '["a", "b"]' }, override_priority: null },
              { stream: 'stream', parameters: { ids: '["b"]' }, override_priority: 1 }
            ]
          }
        }
      });

      const line = await state.buildNextCheckpointLine({
        base: storage.makeCheckpoint(1n),
        writeCheckpoint: null,
        update: CHECKPOINT_INVALIDATE_ALL
      })!;
      line?.advance();
      expect(line?.checkpointLine).toEqual({
        checkpoint: {
          buckets: [
            { bucket: '1#stream|0["a"]', checksum: 1, count: 1, priority: 3, subscriptions: [{ sub: 0 }] },
            { bucket: '1#stream|0["b"]', checksum: 1, count: 1, priority: 1, subscriptions: [{ sub: 0 }, { sub: 1 }] }
          ],
          last_op_id: '1',
          write_checkpoint: undefined,
          streams: [{ name: 'stream', is_default: false, errors: [] }]
        }
      });
    });

    test('overlap between default and custom subscription', async () => {
      const state = checksumState(true, {
        syncRequest: {
          streams: {
            subscriptions: [{ stream: 'stream', parameters: { ids: '["a", "default"]' }, override_priority: 1 }]
          }
        }
      });

      const line = await state.buildNextCheckpointLine({
        base: storage.makeCheckpoint(1n),
        writeCheckpoint: null,
        update: CHECKPOINT_INVALIDATE_ALL
      })!;
      line?.advance();
      expect(line?.checkpointLine).toEqual({
        checkpoint: {
          buckets: [
            { bucket: '1#stream|0["a"]', checksum: 1, count: 1, priority: 1, subscriptions: [{ sub: 0 }] },
            {
              bucket: '1#stream|0["default"]',
              checksum: 1,
              count: 1,
              priority: 1,
              subscriptions: [{ sub: 0 }, { default: 0 }]
            }
          ],
          last_op_id: '1',
          write_checkpoint: undefined,
          streams: [{ name: 'stream', is_default: true, errors: [] }]
        }
      });
    });

    test('reports errors', async () => {
      const state = checksumState(true, {
        syncRequest: {
          streams: {
            subscriptions: [
              { stream: 'stream', parameters: { ids: '["a", "b"]' }, override_priority: 1 },
              { stream: 'stream', parameters: { ids: 'invalid json' }, override_priority: null }
            ]
          }
        }
      });

      const line = await state.buildNextCheckpointLine({
        base: storage.makeCheckpoint(1n),
        writeCheckpoint: null,
        update: CHECKPOINT_INVALIDATE_ALL
      })!;
      line?.advance();
      expect(line?.checkpointLine).toEqual({
        checkpoint: {
          buckets: [
            { bucket: '1#stream|0["a"]', checksum: 1, count: 1, priority: 1, subscriptions: [{ sub: 0 }] },
            { bucket: '1#stream|0["b"]', checksum: 1, count: 1, priority: 1, subscriptions: [{ sub: 0 }] },
            {
              bucket: '1#stream|0["default"]',
              checksum: 1,
              count: 1,
              priority: 3,
              subscriptions: [{ default: 0 }]
            }
          ],
          last_op_id: '1',
          write_checkpoint: undefined,
          streams: [
            {
              name: 'stream',
              is_default: true,
              errors: [
                {
                  message: 'Error evaluating bucket ids: Unexpected token \'i\', "invalid json" is not valid JSON',
                  subscription: 1
                }
              ]
            }
          ]
        }
      });
    });
  });

  describe('parameter query result logging', () => {
    test('logs parameter query results for dynamic buckets', async () => {
      const storage = new MockBucketChecksumStateStorage();
      storage.updateTestChecksum({ bucket: 'by_project[1]', checksum: 1, count: 1 });
      storage.updateTestChecksum({ bucket: 'by_project[2]', checksum: 1, count: 1 });
      storage.updateTestChecksum({ bucket: 'by_project[3]', checksum: 1, count: 1 });

      const logMessages: string[] = [];
      const logData: any[] = [];
      const mockLogger = {
        info: (message: string, data: any) => {
          logMessages.push(message);
          logData.push(data);
        },
        error: () => {},
        warn: () => {},
        debug: () => {}
      };

      const state = new BucketChecksumState({
        syncContext,
        tokenPayload: new JwtPayload({ sub: 'u1' }),
        syncRequest,
        syncRules: SYNC_RULES_DYNAMIC,
        bucketStorage: storage,
        logger: mockLogger as any
      });

      const line = (await state.buildNextCheckpointLine({
        base: storage.makeCheckpoint(1n, (lookups) => {
          expect(lookups).toHaveLength(1);
          return [{ lookup: lookups[0], rows: [{ id: 1 }, { id: 2 }, { id: 3 }] }];
        }),
        writeCheckpoint: null,
        update: CHECKPOINT_INVALIDATE_ALL
      }))!;
      line.advance();

      expect(logMessages[0]).toContain('param_results: 3');
      expect(logData[0].parameter_query_results).toBe(3);
    });

    test('throws error with breakdown when too many parameters were fetched', async () => {
      const syncRules = parseSyncConfig(
        `
config:
  edition: 3

streams:
  a:
    auto_subscribe: true
    query: SELECT * FROM a WHERE id IN (SELECT id FROM magic_sequence WHERE count0 = auth.parameter('a'))
  b:
    auto_subscribe: true
    query: SELECT * FROM a WHERE id IN (SELECT id FROM magic_sequence WHERE count1 = auth.parameter('b'))
  c:
    auto_subscribe: true
    query: SELECT * FROM a WHERE id IN (SELECT id FROM magic_sequence WHERE count1 = auth.parameter('c'))
`,
        { defaultSchema: 'public' }
      ).config.hydrate({
        hydrationState: versionedHydrationState(1),
        sqlite: nodeSqlite(sqlite)
      });

      const storage = new MockBucketChecksumStateStorage();

      const errorMessages: string[] = [];
      const errorData: any[] = [];
      const mockLogger = {
        info: () => {},
        error: (message: string, data: any) => {
          errorMessages.push(message);
          errorData.push(data);
        },
        warn: () => {},
        debug: () => {}
      };

      const smallContext = new SyncContext({
        maxBuckets: 100,
        maxParameterQueryResults: 55,
        maxDataFetchConcurrency: 10
      });

      const state = new BucketChecksumState({
        syncContext: smallContext,
        tokenPayload: new JwtPayload({
          sub: 'u1',
          // Create 60 total results: 30 a + 20 b + 10 c
          a: BigInt(30),
          b: BigInt(20),
          c: BigInt(10)
        }),
        syncRequest,
        syncRules,
        bucketStorage: storage,
        logger: mockLogger as any
      });

      await expect(
        state.buildNextCheckpointLine({
          base: storage.makeCheckpoint(1n, (lookups, limit) => {
            expect(lookups).toHaveLength(1);
            const [{ values }] = lookups;
            expect(values[0]).toStrictEqual('lookup');

            const count = Number(values[2]); // The count parameter from streams
            if (count > limit) {
              throw new ParameterSetLimitExceededError(limit);
            }
            return [{ lookup: lookups[0], rows: Array.from({ length: count }, (_, i) => ({ '0': BigInt(i) })) }];
          }),
          writeCheckpoint: null,
          update: CHECKPOINT_INVALIDATE_ALL
        })
      ).rejects.toThrow('Too many parameter query results (limit of 55)');

      // Verify error log includes breakdown
      expect(errorMessages[0]).toContain('Invoked parameter queries by definition:');
      expect(errorMessages[0]).toContain('Stream a evaluating parameter on magic_sequence: 30 results.');
      expect(errorMessages[0]).toContain('Stream b evaluating parameter on magic_sequence: 20 results.');
      expect(errorMessages[0]).toContain(
        'Stream c evaluating parameter on magic_sequence exceeded the remaining limit of 5 available results.'
      );

      expect(errorData[0].checkpoint).toEqual(1n);
      expect(errorData[0].parameterResults).toEqual([
        {
          definition: 'Stream a evaluating parameter on magic_sequence',
          didExceedLimit: false,
          resultsOrLimit: 30
        },
        {
          definition: 'Stream b evaluating parameter on magic_sequence',
          didExceedLimit: false,
          resultsOrLimit: 20
        },
        {
          definition: 'Stream c evaluating parameter on magic_sequence',
          didExceedLimit: true,
          resultsOrLimit: 5
        }
      ]);
    });

    test('throws error when too many lookups are requested at once', async () => {
      const syncRules = parseSyncConfig(
        `
config:
  edition: 3

streams:
  a:
    auto_subscribe: true
    query: SELECT * FROM a WHERE x IN (SELECT x FROM b WHERE y IN auth.parameter('p'))
`,
        { defaultSchema: 'public' }
      ).config.hydrate({
        hydrationState: versionedHydrationState(1),
        sqlite: nodeSqlite(sqlite)
      });

      const storage = new MockBucketChecksumStateStorage();

      const errorData: any[] = [];
      const mockLogger = {
        info: () => {},
        error: (_message: string, data: any) => {
          errorData.push(data);
        },
        warn: () => {},
        debug: () => {}
      };

      const smallContext = new SyncContext({
        maxBuckets: 100,
        maxParameterQueryResults: 10,
        maxDataFetchConcurrency: 10
      });

      const state = new BucketChecksumState({
        syncContext: smallContext,
        tokenPayload: new JwtPayload({
          sub: 'u1',
          p: Array.from({ length: 100 }, (_, i) => i)
        }),
        syncRequest,
        syncRules,
        bucketStorage: storage,
        logger: mockLogger as any
      });

      await expect(
        state.buildNextCheckpointLine({
          base: storage.makeCheckpoint(1n, () => {
            throw new Error('should not get called');
          }),
          writeCheckpoint: null,
          update: CHECKPOINT_INVALIDATE_ALL
        })
      ).rejects.toThrow('Attempted to fetch 100 lookups at once, a maximum of 10 lookups are allowed');

      expect(errorData).toStrictEqual([
        {
          user_id: 'u1',
          checkpoint: 1n,
          cause: 'Stream a evaluating parameter on b'
        }
      ]);
    });

    test('throws error with breakdown when bucket limit is exceeded', async () => {
      // These streams are designed to return buckets without consuming too many parameters (as exceeding that limit is
      // a different error).
      const SYNC_RULES_MULTI = parseSyncConfig(
        `
config:
  edition: 3

streams:
  projects:
    auto_subscribe: true
    query: SELECT id FROM projects WHERE p IN auth.parameter('a')
  tasks:
    auto_subscribe: true
    query: SELECT id FROM tasks WHERE p IN auth.parameter('b')
  comments:
    auto_subscribe: true
    query: SELECT id FROM comments WHERE p IN auth.parameter('c')
    `,
        { defaultSchema: 'public' }
      ).config.hydrate({ hydrationState: versionedHydrationState(4), sqlite: nodeSqlite(sqlite) });

      const storage = new MockBucketChecksumStateStorage();

      const errorMessages: string[] = [];
      const errorData: any[] = [];
      const mockLogger = {
        info: () => {},
        error: (message: string, data: any) => {
          errorMessages.push(message);
          errorData.push(data);
        },
        warn: () => {},
        debug: () => {}
      };

      const smallContext = new SyncContext({
        maxBuckets: 50,
        maxParameterQueryResults: 10,
        maxDataFetchConcurrency: 10
      });

      const state = new BucketChecksumState({
        syncContext: smallContext,
        tokenPayload: new JwtPayload({
          sub: 'u1',
          // Create 60 total results: 30 projects + 20 tasks + 10 comments
          a: Array.from({ length: 30 }, (_, i) => BigInt(i)),
          b: Array.from({ length: 20 }, (_, i) => BigInt(i)),
          c: Array.from({ length: 10 }, (_, i) => BigInt(i))
        }),
        syncRequest,
        syncRules: SYNC_RULES_MULTI,
        bucketStorage: storage,
        logger: mockLogger as any
      });

      await expect(
        state.buildNextCheckpointLine({
          base: storage.makeCheckpoint(1n),
          writeCheckpoint: null,
          update: CHECKPOINT_INVALIDATE_ALL
        })
      ).rejects.toThrow('Too many buckets: 60 (limit of 50');

      // Verify error log includes breakdown
      expect(errorMessages[0]).toContain('(limit of 50)\nBuckets by Sync Stream:');
      expect(errorMessages[0]).toContain('projects: 30');
      expect(errorMessages[0]).toContain('tasks: 20');
      expect(errorMessages[0]).toContain('comments: 10');

      expect(errorData[0].checkpoint).toEqual(1n);
      expect(errorData[0].buckets).toBe(60);
      expect(errorData[0].buckets_by_definition).toEqual({
        projects: 30,
        tasks: 20,
        comments: 10
      });
    });

    test('labels the bucket breakdown as bucket definitions for legacy sync rules', async () => {
      const legacySyncRules = parseSyncConfig(
        `
bucket_definitions:
  projects:
    parameters: SELECT id FROM projects WHERE user_id = request.user_id()
    data: []
    `,
        { defaultSchema: 'public' }
      ).config.hydrate({ hydrationState: versionedHydrationState(5), sqlite: nodeSqlite(sqlite) });

      const storage = new MockBucketChecksumStateStorage();
      const errorMessages: string[] = [];
      const state = new BucketChecksumState({
        syncContext: new SyncContext({
          maxBuckets: 50,
          maxParameterQueryResults: 100,
          maxDataFetchConcurrency: 10
        }),
        tokenPayload: new JwtPayload({ sub: 'u1' }),
        syncRequest,
        syncRules: legacySyncRules,
        bucketStorage: storage,
        logger: {
          info: () => {},
          error: (message: string) => errorMessages.push(message),
          warn: () => {},
          debug: () => {}
        } as any
      });

      await expect(
        state.buildNextCheckpointLine({
          base: storage.makeCheckpoint(1n, (lookups) => [
            { lookup: lookups[0], rows: Array.from({ length: 60 }, (_, id) => ({ id })) }
          ]),
          writeCheckpoint: null,
          update: CHECKPOINT_INVALIDATE_ALL
        })
      ).rejects.toThrow('Too many buckets: 60 (limit of 50)');

      expect(errorMessages[0]).toContain('(limit of 50)\nBuckets by bucket definition:');
      expect(errorMessages[0]).toContain('projects: 60');
    });

    test('limits bucket breakdown to top 100 Sync Streams', async () => {
      // Create 105 Sync Streams with dynamic parameters.
      let yamlDefinitions = `
config:
  edition: 3

streams:
`;
      for (let i = 1; i <= 105; i++) {
        yamlDefinitions += `  def${i}:\n`;
        yamlDefinitions += `    auto_subscribe: true\n`;
        yamlDefinitions += `    query: SELECT * FROM tbl WHERE b = auth.parameter('${i}')\n`;
      }

      const SYNC_RULES_MANY = parseSyncConfig(yamlDefinitions, { defaultSchema: 'public' }).config.hydrate({
        hydrationState: versionedHydrationState(5),
        sqlite: nodeSqlite(sqlite)
      });

      const storage = new MockBucketChecksumStateStorage();

      const errorMessages: string[] = [];
      const mockLogger = {
        info: () => {},
        error: (message: string) => {
          errorMessages.push(message);
        },
        warn: () => {},
        debug: () => {}
      };

      const smallContext = new SyncContext({
        maxBuckets: 100,
        maxParameterQueryResults: 10,
        maxDataFetchConcurrency: 10
      });

      const state = new BucketChecksumState({
        syncContext: smallContext,
        tokenPayload: new JwtPayload({
          sub: 'u1',
          ...Object.fromEntries(Array.from({ length: 106 }, (_, i) => [i.toString(), BigInt(i)]))
        }),
        syncRequest,
        syncRules: SYNC_RULES_MANY,
        bucketStorage: storage,
        logger: mockLogger as any
      });

      await expect(
        state.buildNextCheckpointLine({
          base: storage.makeCheckpoint(1n),
          writeCheckpoint: null,
          update: CHECKPOINT_INVALIDATE_ALL
        })
      ).rejects.toThrow('Too many buckets: 105 (limit of 100)');

      // Verify only the first 100 are shown.
      const errorMessage = errorMessages[0];
      expect(errorMessage).toContain('Buckets by Sync Stream:');
      expect(errorMessage).toContain('... and 5 more buckets from 5 Sync Streams');

      // Count how many Sync Streams are listed (should be exactly 100).
      const defMatches = errorMessage.match(/def\d+:/g);
      expect(defMatches?.length).toBe(100);
    });
  });
});

class MockBucketChecksumStateStorage implements BucketChecksumStateStorage {
  private state: ChecksumMap = new Map();
  public filter?: (event: WatchFilterEvent) => boolean;

  constructor() {}

  updateTestChecksum(checksum: BucketChecksum): void {
    this.state.set(checksum.bucket, checksum);
    this.filter?.({ changedDataBucket: checksum.bucket });
  }

  invalidate() {
    this.filter?.({ invalidate: true });
  }

  async getChecksums(_checkpoint: ReplicationCheckpoint, buckets: { bucket: string }[]): Promise<ChecksumMap> {
    return new Map<string, BucketChecksum>(
      buckets.map(({ bucket }) => {
        const checksum = this.state.get(bucket);
        return [
          bucket,
          {
            bucket: bucket,
            checksum: checksum?.checksum ?? 0,
            count: checksum?.count ?? 0
          }
        ];
      })
    );
  }

  makeCheckpoint(
    opId: InternalOpId,
    parameters?: (lookups: ScopedParameterLookup[], limit: number) => ParameterLookupRows[]
  ): ReplicationCheckpoint {
    return {
      checkpoint: opId,
      lsn: String(opId),
      getParameterSets: async (lookups: ScopedParameterLookup[], limit) => {
        if (parameters == null) {
          throw new Error(`getParametersSets not defined for checkpoint ${opId}`);
        }
        return parameters(lookups, limit);
      }
    };
  }
}
