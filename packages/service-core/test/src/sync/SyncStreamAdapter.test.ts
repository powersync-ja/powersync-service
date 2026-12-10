import {
  CHECKPOINT_INVALIDATE_ALL,
  CreateSyncStreamAdapter,
  encodeSyncStream,
  JwtPayload,
  RequestTracker,
  StreamingSyncBatch,
  streamResponse,
  SyncContext,
  SyncRulesBucketStorage,
  SyncStreamAdapter
} from '@/index.js';
import { DEFAULT_HYDRATION_STATE, nodeSqlite, SqlSyncRules } from '@powersync/service-sync-rules';
import { APIMetric } from '@powersync/service-types';
import { serialize } from 'bson';
import * as sqlite from 'node:sqlite';
import { describe, expect, test, vi } from 'vitest';
import { recordingMetricsEngine } from '../recording-metrics.js';
import { mockServiceContext } from '../routes/mocks.js';

const config = SqlSyncRules.fromYaml(
  /* yaml */ `
    # Sync config fixture.
    config:
      edition: 3
    streams: {}
  `,
  { defaultSchema: 'public' }
).config.hydrate({ hydrationState: DEFAULT_HYDRATION_STATE, sqlite: nodeSqlite(sqlite) });

function fixture() {
  const closed = vi.fn();
  const storage: Partial<SyncRulesBucketStorage> = {
    getChecksums: async () => new Map(),
    watchCheckpointChanges: async function* ({ signal }) {
      try {
        yield {
          base: { checkpoint: 1n, lsn: null, getParameterSets: vi.fn() },
          writeCheckpoint: null,
          update: CHECKPOINT_INVALIDATE_ALL
        };
        if (!signal.aborted) {
          await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
        }
      } finally {
        closed();
      }
    }
  };
  const context = mockServiceContext(storage);
  return { storage, context, closed };
}

describe('SyncStreamAdapter', () => {
  test.each(['identity', 'generator', 'failure'] as const)(
    'integrates an iterator-level adapter with streamResponse: %s',
    async (mode) => {
      const controller = new AbortController();
      const { storage, context, closed } = fixture();
      const dispose = vi.fn(async () => {});
      const failure = new Error('transform failed');
      const adapter: SyncStreamAdapter = {
        transform(source) {
          if (mode === 'identity') {
            return source;
          }
          return (async function* () {
            try {
              for await (const batch of source) {
                if (mode === 'failure') {
                  throw failure;
                }
                yield batch;
              }
            } finally {
              await dispose();
            }
          })();
        }
      };
      const createSyncStreamAdapter = vi.fn(() => adapter);
      const iterator = streamResponse({
        syncContext: new SyncContext({
          maxBuckets: 100,
          maxParameterQueryResults: 100,
          maxDataFetchConcurrency: 1,
          createSyncStreamAdapter
        }),
        bucketStorage: storage as SyncRulesBucketStorage,
        syncRules: config,
        params: {},
        token: new JwtPayload({ sub: 'test', exp: Date.now() / 1000 + 600 }),
        tracker: new RequestTracker(context.metricsEngine),
        isEncodingAsBson: true,
        signal: controller.signal
      })[Symbol.asyncIterator]();
      try {
        if (mode === 'failure') {
          await expect(iterator.next()).rejects.toBe(failure);
        } else {
          expect((await iterator.next()).value).toEqual([
            { checkpoint: expect.any(Object) },
            { checkpoint_complete: { last_op_id: '1' } }
          ]);
        }
      } finally {
        controller.abort();
        await iterator.return?.();
      }
      expect(createSyncStreamAdapter).toHaveBeenCalledExactlyOnceWith({
        params: {},
        isEncodingAsBson: true,
        signal: expect.any(AbortSignal),
        reportDataSyncedBytesDiff: expect.any(Function)
      });
      expect(closed).toHaveBeenCalledOnce();
      expect(dispose).toHaveBeenCalledTimes(mode === 'identity' ? 0 : 1);
    }
  );
});

describe('transformation accounting', () => {
  test.each([false, true])(
    'wires the correction callback through the connection factory, BSON=%s',
    async (isEncodingAsBson) => {
      const { context, storage } = fixture();
      const controller = new AbortController();
      const tracker = new RequestTracker(context.metricsEngine);
      const inserted = { token_expires_in: 60 };
      const size = (line: object | string) =>
        isEncodingAsBson
          ? serialize(line as object).length
          : Buffer.byteLength((typeof line === 'string' ? line : JSON.stringify(line)) + '\n');
      let originalBytes = 0;
      const createSyncStreamAdapter: CreateSyncStreamAdapter = ({ reportDataSyncedBytesDiff }) => ({
        async *transform(source) {
          for await (const batch of source) {
            if (batch.length === 0) {
              yield batch;
              continue;
            }
            originalBytes = batch.reduce((total, line) => total + size(line), 0);
            reportDataSyncedBytesDiff(-size(inserted));
            yield [inserted, ...batch];
          }
        }
      });
      const iterator = encodeSyncStream(
        streamResponse({
          syncContext: new SyncContext({
            maxBuckets: 100,
            maxParameterQueryResults: 100,
            maxDataFetchConcurrency: 1,
            createSyncStreamAdapter
          }),
          bucketStorage: storage as SyncRulesBucketStorage,
          syncRules: config,
          params: {},
          token: new JwtPayload({ sub: 'test', exp: Date.now() / 1000 + 600 }),
          tracker,
          isEncodingAsBson,
          signal: controller.signal
        }),
        { isEncodingAsBson, tracker }
      );
      try {
        const result = await iterator.next();
        expect(tracker.dataSyncedBytes).toBe(originalBytes);
        expect(tracker.dataSentBytes).toBe(originalBytes + size(inserted));
        expect(result.value!.length).toBe(tracker.dataSentBytes);
      } finally {
        controller.abort();
        await iterator.return(undefined);
      }
    }
  );

  test('negative corrections span serialized lines without decrementing OpenTelemetry counters', async () => {
    const metrics = recordingMetricsEngine('transform-diff');
    try {
      const tracker = new RequestTracker(metrics.engine);
      tracker.addDataSyncedBytesDiff(-300);
      tracker.addPlaintextDataSynced(100);
      expect(tracker.dataSyncedBytes).toBe(0);
      tracker.addPlaintextDataSynced(200);
      expect(tracker.dataSyncedBytes).toBe(0);
      tracker.addDataSyncedBytesDiff(37);
      tracker.addPlaintextDataSynced(200);
      expect(tracker.getIncrementalCheckpointStats().data_synced_bytes).toBe(237);
      expect(tracker.dataSentBytes).toBe(500);
      expect(await metrics.seriesValue(APIMetric.DATA_SYNCED_BYTES, {})).toBe(237);
      expect(await metrics.seriesValue(APIMetric.DATA_SENT_BYTES, {})).toBe(500);
    } finally {
      await metrics.shutdown();
    }
  });

  test.each([false, true])(
    'counts original and sent bytes once without an adapter, BSON=%s',
    async (isEncodingAsBson) => {
      const { context, storage } = fixture();
      const controller = new AbortController();
      const tracker = new RequestTracker(context.metricsEngine);
      const iterator = encodeSyncStream(
        streamResponse({
          syncContext: context.syncContext,
          bucketStorage: storage as SyncRulesBucketStorage,
          syncRules: config,
          params: {},
          token: new JwtPayload({ sub: 'test', exp: Date.now() / 1000 + 600 }),
          tracker,
          isEncodingAsBson,
          signal: controller.signal
        }),
        { isEncodingAsBson, tracker }
      );
      try {
        const result = await iterator.next();
        expect(result.done).toBe(false);
        expect(tracker.dataSyncedBytes).toBe(result.value!.length);
        expect(tracker.dataSentBytes).toBe(result.value!.length);
      } finally {
        controller.abort();
        await iterator.return(undefined);
      }
    }
  );

  test.each([false, true])(
    'composes size adjustments while tracking actual output separately, BSON=%s',
    async (isEncodingAsBson) => {
      const { context } = fixture();
      const tracker = new RequestTracker(context.metricsEngine);
      const original: StreamingSyncBatch = [
        {
          data: {
            bucket: '雪',
            after: '0',
            next_after: '1',
            has_more: false,
            data: [{ op: 'PUT', op_id: '1', checksum: 1, data: JSON.stringify({ text: '😀'.repeat(100) }) }]
          }
        },
        { checkpoint_complete: { last_op_id: '1' } }
      ];
      const originalBytes = original.reduce(
        (bytes, line) =>
          bytes +
          (isEncodingAsBson ? serialize(line as object).length : Buffer.byteLength(JSON.stringify(line) + '\n')),
        0
      );
      const completion = original[1];
      const completionBytes = isEncodingAsBson
        ? serialize(completion as object).length
        : Buffer.byteLength(JSON.stringify(completion) + '\n');
      const resumed = vi.fn();
      async function* source() {
        // Model a correction already reported by an earlier transformation.
        tracker.addDataSyncedBytesDiff(37);
        yield original;
        // Checkpoint logging happens when the producer resumes after completion.
        resumed(tracker.getIncrementalCheckpointStats());
      }
      const adapter: SyncStreamAdapter = {
        async *transform(source) {
          for await (const batch of source) {
            tracker.addDataSyncedBytesDiff(originalBytes - completionBytes);
            yield [batch[1]];
          }
        }
      };
      const transformed = adapter.transform(source());
      let sentBytes = 0;
      for await (const encoded of encodeSyncStream(transformed, {
        isEncodingAsBson,
        tracker
      })) {
        sentBytes += encoded.length;
      }
      expect(tracker.dataSyncedBytes).toBe(originalBytes + 37);
      expect(tracker.dataSentBytes).toBe(sentBytes);
      expect(sentBytes).toBe(
        isEncodingAsBson ? serialize(completion as object).length : Buffer.byteLength(JSON.stringify(completion) + '\n')
      );
      expect(resumed).toHaveBeenCalledWith({ operations_synced: 0, data_synced_bytes: originalBytes + 37 });
    }
  );

  test('transport compression accounts for actual sent bytes independently', async () => {
    const { context } = fixture();
    const tracker = new RequestTracker(context.metricsEngine);
    tracker.setCompressed('gzip');
    async function* source() {
      tracker.addDataSyncedBytesDiff(100);
      yield [{ checkpoint_complete: { last_op_id: '1' } }];
    }
    for await (const _ of encodeSyncStream(source(), {
      isEncodingAsBson: true,
      tracker
    })) {
      expect(tracker.dataSyncedBytes).toBe(serialize({ checkpoint_complete: { last_op_id: '1' } }).length + 100);
      expect(tracker.dataSentBytes).toBe(0);
    }
    tracker.addCompressedDataSent(12);
    expect(tracker.dataSentBytes).toBe(12);
  });

  test.each([false, true])('accounts for inserted and removed output, BSON=%s', async (isEncodingAsBson) => {
    const { context } = fixture();
    const tracker = new RequestTracker(context.metricsEngine);
    const addedLine = { token_expires_in: 60 };
    const addedSize = isEncodingAsBson
      ? serialize(addedLine).length
      : Buffer.byteLength(JSON.stringify(addedLine) + '\n');
    async function* source() {
      // An inserted line has no original bytes. Its adjustment cancels its serialized size.
      tracker.addDataSyncedBytesDiff(-addedSize);
      yield [addedLine];
      // A removed original batch has no serialized output, but its original bytes still count.
      tracker.addDataSyncedBytesDiff(300);
      yield [];
      yield [];
    }
    let outputs = 0;
    for await (const encoded of encodeSyncStream(source(), { isEncodingAsBson, tracker })) {
      expect(tracker.dataSyncedBytes).toBe(0);
      expect(encoded.length).toBe(addedSize);
      outputs++;
    }
    expect(outputs).toBe(1);
    expect(tracker.dataSyncedBytes).toBe(300);
    expect(tracker.dataSentBytes).toBe(addedSize);
  });

  test('token expiry bypasses a blocked transform and aborts its work', async () => {
    const { context, storage, closed } = fixture();
    const transformStarted = vi.fn();
    const dispose = vi.fn();
    const tracker = new RequestTracker(context.metricsEngine);
    const createSyncStreamAdapter: CreateSyncStreamAdapter = ({ signal }) => ({
      async *transform(source) {
        try {
          for await (const batch of source) {
            transformStarted();
            if (!signal.aborted) {
              await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
            }
            signal.throwIfAborted();
            yield batch;
          }
        } finally {
          dispose();
        }
      }
    });
    const iterator = streamResponse({
      syncContext: new SyncContext({
        maxBuckets: 100,
        maxParameterQueryResults: 100,
        maxDataFetchConcurrency: 1,
        createSyncStreamAdapter
      }),
      bucketStorage: storage as SyncRulesBucketStorage,
      syncRules: config,
      params: {},
      token: new JwtPayload({ sub: 'test', exp: (Date.now() + 100) / 1000 }),
      tokenStreamOptions: { expire_warning_period: 0 },
      tracker,
      isEncodingAsBson: true
    })[Symbol.asyncIterator]();
    try {
      expect((await iterator.next()).value).toEqual([{ token_expires_in: 0 }]);
      expect(transformStarted).toHaveBeenCalledOnce();
      expect((await iterator.next()).done).toBe(true);
      expect(dispose).toHaveBeenCalledOnce();
      expect(closed).toHaveBeenCalledOnce();
      // No bytes have reached serialization, including the checkpoint blocked in the transform.
      expect(tracker.dataSyncedBytes).toBe(0);
      expect(tracker.dataSentBytes).toBe(0);
    } finally {
      await iterator.return?.();
    }
  });
});
