import {
  BasicRouterRequest,
  CHECKPOINT_INVALIDATE_ALL,
  Context,
  JwtPayload,
  RequestTracker,
  streamResponse,
  SyncRulesBucketStorage
} from '@/index.js';
import { ErrorCode, logger, RouterResponse, ServiceError } from '@powersync/lib-services-framework';
import {
  DEFAULT_HYDRATION_STATE,
  HydrateSyncConfigParams,
  nodeSqlite,
  parseSyncConfig,
  SqlSyncRules
} from '@powersync/service-sync-rules';
import { APIMetric } from '@powersync/service-types';
import * as sqlite from 'node:sqlite';
import { Readable, Writable } from 'stream';
import { pipeline } from 'stream/promises';
import { describe, expect, it, onTestFinished, vi } from 'vitest';
import winston from 'winston';
import { syncStreamed } from '../../../src/routes/endpoints/sync-stream.js';
import { DEFAULT_PARAM_LOGGING_FORMAT_OPTIONS, limitParamsForLogging } from '../../../src/util/param-logging.js';
import { recordingMetricsEngine } from '../recording-metrics.js';
import { mockServiceContext } from './mocks.js';

describe('Stream Route', () => {
  const defaultHydrationOptions: HydrateSyncConfigParams = {
    hydrationState: DEFAULT_HYDRATION_STATE,
    sqlite: nodeSqlite(sqlite)
  };

  describe('compressed stream', () => {
    it('handles missing sync rules', async () => {
      const context: Context = {
        logger: logger,
        service_context: mockServiceContext(null),
        token_payload: new JwtPayload({
          sub: '',
          exp: 0,
          iat: 0
        })
      };

      const request: BasicRouterRequest = {
        headers: {},
        hostname: '',
        protocol: 'http'
      };

      const error = (await (
        syncStreamed.handler({
          context,
          params: {},
          request
        }) as Promise<RouterResponse>
      ).catch((e) => e)) as ServiceError;
      expect(error.errorData.status).toEqual(500);
      expect(error.errorData.code).toEqual('PSYNC_S2302');
    });

    it('handles a stream error with compression', async () => {
      // This primarily tests that an underlying storage error doesn't result in an uncaught error
      // when compressing the stream.

      const storage = {
        getParsedSyncRules() {
          return new SqlSyncRules('bucket_definitions: {}').hydrate(defaultHydrationOptions);
        },
        watchCheckpointChanges: async function* (options) {
          throw new Error('Simulated storage error');
        }
      } as Partial<SyncRulesBucketStorage>;
      const serviceContext = mockServiceContext(storage);

      const context: Context = {
        logger: logger,
        service_context: serviceContext,
        token_payload: new JwtPayload({
          exp: new Date().getTime() / 1000 + 10000,
          iat: new Date().getTime() / 1000 - 10000,
          sub: 'test-user'
        })
      };

      // It may be worth eventually doing this via Fastify to test the full stack

      const request: BasicRouterRequest = {
        headers: {
          'accept-encoding': 'gzip'
        },
        hostname: '',
        protocol: 'http'
      };

      const response = await (syncStreamed.handler({ context, params: {}, request }) as Promise<RouterResponse>);
      expect(response.status).toEqual(200);
      const stream = response.data as Readable;
      const r = await drainWithTimeout(stream).catch((error) => error);
      expect(r.message).toContain('Simulated storage error');
    });

    it('logs the application metadata', async () => {
      const storage = {
        getParsedSyncRules() {
          return new SqlSyncRules('bucket_definitions: {}').hydrate(defaultHydrationOptions);
        },
        watchCheckpointChanges: async function* (options) {
          throw new Error('Simulated storage error');
        }
      } as Partial<SyncRulesBucketStorage>;
      const serviceContext = mockServiceContext(storage);

      // Create a custom format to capture log info objects (which include defaultMeta)
      const capturedLogs: any[] = [];
      const captureFormat = winston.format((info) => {
        // Capture the info object which includes defaultMeta merged in
        capturedLogs.push({ ...info });
        return info;
      });

      // Create a test logger with the capture format
      const testLogger = winston.createLogger({
        format: winston.format.combine(captureFormat(), winston.format.json()),
        transports: [new winston.transports.Console()]
      });

      const context: Context = {
        logger: testLogger,
        service_context: serviceContext,
        token_payload: new JwtPayload({
          exp: new Date().getTime() / 1000 + 10000,
          iat: new Date().getTime() / 1000 - 10000,
          sub: 'test-user'
        })
      };

      const request: BasicRouterRequest = {
        headers: {
          'accept-encoding': 'gzip'
        },
        hostname: '',
        protocol: 'http'
      };

      const inputMeta = {
        test: 'test',
        long_meta: 'a'.repeat(1000)
      };

      const response = await (syncStreamed.handler({
        context,
        params: {
          app_metadata: inputMeta,
          parameters: {
            user_name: 'bob',
            nested_object: {
              nested_key: 'b'.repeat(1000)
            }
          }
        },
        request
      }) as Promise<RouterResponse>);
      expect(response.status).toEqual(200);
      const stream = response.data as Readable;
      const r = await drainWithTimeout(stream).catch((error) => error);
      expect(r.message).toContain('Simulated storage error');

      // Find the "Sync stream started" log entry
      const syncStartedLog = capturedLogs.find((log) => log.message === 'Sync stream started');
      expect(syncStartedLog).toBeDefined();

      // Verify that app_metadata from defaultMeta is present in the log
      expect(syncStartedLog?.app_metadata).toBeDefined();
      expect(syncStartedLog?.app_metadata).toEqual(limitParamsForLogging(inputMeta));
      // Should trim long metadata
      expect(syncStartedLog?.app_metadata.long_meta.length).toEqual(
        DEFAULT_PARAM_LOGGING_FORMAT_OPTIONS.maxStringLength
      );

      // Verify the explicit log parameters
      expect(syncStartedLog?.client_params).toEqual(
        expect.objectContaining({
          user_name: 'bob'
        })
      );

      expect(typeof syncStartedLog?.client_params.nested_object).toEqual('string');
      expect(syncStartedLog?.client_params.nested_object.length).toEqual(
        DEFAULT_PARAM_LOGGING_FORMAT_OPTIONS.maxStringLength
      );
    });

    // Fail the stream before reporting a client disconnect.
    const runClientDisconnectAfter = async (streamError: Error) => {
      const recorder = recordingMetricsEngine('stream-route-test');
      onTestFinished(() => recorder.shutdown());
      const storage = {
        getParsedSyncRules() {
          return parseSyncConfig('config:\n  edition: 3\nstreams: {}', {
            defaultSchema: 'public'
          }).config.hydrate(defaultHydrationOptions);
        },
        watchCheckpointChanges: async function* (options) {
          throw streamError;
        }
      } as Partial<SyncRulesBucketStorage>;

      const context: Context = {
        logger: logger,
        service_context: mockServiceContext(storage, recorder.engine),
        token_payload: new JwtPayload({
          exp: new Date().getTime() / 1000 + 10000,
          iat: new Date().getTime() / 1000 - 10000,
          sub: 'test-user'
        })
      };
      const request: BasicRouterRequest = { headers: {}, hostname: '', protocol: 'http' };

      const response = await (syncStreamed.handler({ context, params: {}, request }) as Promise<RouterResponse>);
      await drainWithTimeout(response.data as Readable).catch((error) => error);
      await response.afterSend({ clientClosed: true });
      expect(await recorder.seriesValue(APIMetric.SYNC_CONNECTIONS, {})).toBe(1);
      expect(await recorder.seriesValue(APIMetric.CONCURRENT_CONNECTIONS, {})).toBe(0);
      return recorder;
    };

    it('keeps a genuine mid-stream failure as an error even when the client then disconnects', async () => {
      const recorder = await runClientDisconnectAfter(new Error('Simulated storage error'));

      expect(
        await recorder.seriesValue(APIMetric.SYNC_CONNECTIONS, {
          outcome: 'error',
          close_reason: 'stream_error',
          error_code: 'other',
          transport: 'http_stream'
        })
      ).toEqual(1);
      expect(
        await recorder.seriesValue(APIMetric.SYNC_CONNECTIONS, {
          outcome: 'ok',
          close_reason: 'client_closed',
          transport: 'http_stream'
        })
      ).toBeUndefined();
    });

    it('reports the PowerSync code for a ServiceError mid-stream', async () => {
      const recorder = await runClientDisconnectAfter(
        new ServiceError({ status: 500, code: ErrorCode.PSYNC_S2305, description: 'Too many buckets' })
      );

      expect(
        await recorder.seriesValue(APIMetric.SYNC_CONNECTIONS, {
          outcome: 'error',
          close_reason: 'stream_error',
          error_code: ErrorCode.PSYNC_S2305,
          transport: 'http_stream'
        })
      ).toEqual(1);
    });
  });

  it.each([false, true])(
    'closes after a data fetch error while waiting for a new checkpoint (cleanupFails=%s)',
    async (cleanupFails) => {
      // After 1,000 operations, the sync stream concurrently calls next() on the
      // checkpoint watcher. This test then fails the next data fetch without
      // producing another checkpoint. Before the fix, awaiting watcher.return()
      // during cleanup queued it behind that pending next(), leaving the response
      // open until an unrelated checkpoint was written.
      const syncRules = parseSyncConfig(
        `
bucket_definitions:
  global:
    data: []
      `,
        { defaultSchema: 'public' }
      ).config.hydrate(defaultHydrationOptions);

      let checkpointWatcherAborted = false;
      let checkpointWatcherClosed = false;
      const cleanupError = new Error('Checkpoint watcher cleanup failed');
      let dataFetches = 0;
      const storage = {
        watchCheckpointChanges: async function* ({ signal }) {
          try {
            yield {
              base: {
                checkpoint: 1n,
                lsn: '1',
                getParameterSets: async () => []
              },
              writeCheckpoint: null,
              update: CHECKPOINT_INVALIDATE_ALL
            };

            await new Promise<void>((_resolve, reject) => {
              // There is intentionally no next checkpoint: cleanup must abort this
              // pending wait rather than wait for it to complete naturally.
              signal.addEventListener(
                'abort',
                () => {
                  checkpointWatcherAborted = true;
                  reject(signal.reason);
                },
                { once: true }
              );
            });
          } finally {
            await new Promise<void>((resolve) => setImmediate(resolve));
            checkpointWatcherClosed = true;
            if (cleanupFails) throw cleanupError;
          }
        },
        getChecksums: async (_checkpoint, buckets) =>
          new Map(buckets.map(({ bucket }) => [bucket, { bucket, checksum: 1, count: 1000 }])),
        getBucketDataBatch: async function* () {
          if (dataFetches++ > 0) {
            throw new Error('Simulated data fetch failure');
          }

          yield {
            chunkData: {
              bucket: 'global[]',
              data: Array.from({ length: 1000 }, () => ({ op: 'PUT' })),
              has_more: true,
              after: '0',
              next_after: '1000'
            },
            targetOp: null
          };
          yield { hasMore: true };
        }
      } as Partial<SyncRulesBucketStorage>;
      const serviceContext = mockServiceContext(storage);
      const controller = new AbortController();
      const checkpointLogger = logger.child({});
      const checkpointLogSpy = vi.spyOn(checkpointLogger, 'info');

      const response = (async () => {
        for await (const _line of streamResponse({
          syncContext: serviceContext.syncContext,
          bucketStorage: storage as SyncRulesBucketStorage,
          syncRules,
          params: { client_id: 'test-client', raw_data: true },
          token: new JwtPayload({ sub: 'test-user', exp: Date.now() / 1000 + 10_000 }),
          tracker: new RequestTracker(serviceContext.metricsEngine),
          isEncodingAsBson: false,
          signal: controller.signal,
          logger: checkpointLogger
        })) {
          // Consume the response until the simulated data fetch error is propagated.
        }
      })();

      let timeout: NodeJS.Timeout | undefined;
      const outcome = await Promise.race([
        response.then(
          () => new Error('Sync stream unexpectedly completed'),
          (error) => error
        ),
        new Promise((resolve) => {
          timeout = setTimeout(() => resolve(new Error('Sync stream did not close')), 500);
        })
      ]);
      clearTimeout(timeout);

      // Capture this before aborting below, which would set it regardless of the stream cleanup.
      const abortedByCleanup = checkpointWatcherAborted;

      controller.abort();
      await response.catch(() => {});

      expect(outcome).toBeInstanceOf(Error);
      if (cleanupFails) {
        expect(outcome).toBeInstanceOf(AggregateError);
        expect((outcome as AggregateError).errors).toEqual([
          expect.objectContaining({ message: 'Simulated data fetch failure' }),
          cleanupError
        ]);
        expect((outcome as AggregateError).cause).toMatchObject({ message: 'Simulated data fetch failure' });
      } else {
        expect((outcome as Error).message).toContain('Simulated data fetch failure');
      }
      expect(checkpointWatcherClosed).toBe(true);
      expect(abortedByCleanup).toBe(true);
      expect(checkpointLogSpy).toHaveBeenCalledWith('checkpoint_interrupted: 1', {
        checkpoint: 1n,
        user_id: 'test-user',
        operations_synced: 1000,
        data_synced_bytes: 0,
        ms: expect.any(Object)
      });
    }
  );

  it.each([
    { acceptEncoding: undefined, label: 'uncompressed' },
    { acceptEncoding: 'gzip', label: 'gzip-compressed' }
  ])('coalesces checkpoint and checkpoint_complete into one chunk ($label)', async ({ acceptEncoding }) => {
    const { createGunzip } = await import('node:zlib');
    const syncRules = parseSyncConfig('config:\n  edition: 3\nstreams: {}', {
      defaultSchema: 'public'
    }).config.hydrate(defaultHydrationOptions);
    const storage = {
      getParsedSyncRules() {
        return syncRules;
      },
      watchCheckpointChanges: async function* ({ signal }: { signal: AbortSignal }) {
        yield {
          base: {
            checkpoint: 1n,
            lsn: '1',
            getParameterSets: async () => []
          },
          writeCheckpoint: null,
          update: CHECKPOINT_INVALIDATE_ALL
        };
        await new Promise<void>((resolve) => {
          signal.addEventListener('abort', () => resolve(), { once: true });
        });
      },
      getChecksums: async () => new Map(),
      getBucketDataBatch: async function* () {
        yield { hasMore: false };
      }
    } as Partial<SyncRulesBucketStorage>;

    const serviceContext = mockServiceContext(storage);
    const context: Context = {
      logger,
      service_context: serviceContext,
      token_payload: new JwtPayload({
        exp: Date.now() / 1000 + 10_000,
        iat: Date.now() / 1000 - 10_000,
        sub: 'test-user'
      })
    };
    const request: BasicRouterRequest = {
      headers: acceptEncoding ? { 'accept-encoding': acceptEncoding } : {},
      hostname: '',
      protocol: 'http'
    };

    const response = (await syncStreamed.handler({ context, params: {}, request })) as RouterResponse;
    const stream = response.data as Readable;

    const firstChunk = await new Promise<Buffer>((resolve, reject) => {
      stream.once('data', (chunk: Buffer) => resolve(chunk));
      stream.once('error', reject);
    });

    stream.destroy();
    await response.afterSend?.({ clientClosed: true });

    let decoded: string;
    if (acceptEncoding === 'gzip') {
      const gunzip = createGunzip();
      const parts: Buffer[] = [];
      gunzip.on('data', (part: Buffer) => parts.push(part));
      await new Promise<void>((resolve, reject) => {
        gunzip.once('error', reject);
        gunzip.write(firstChunk, () => gunzip.flush(() => resolve()));
      });
      gunzip.destroy();
      decoded = Buffer.concat(parts).toString('utf8');
    } else {
      decoded = firstChunk.toString('utf8');
    }

    const lines = decoded
      .trim()
      .split('\n')
      .map((line) => JSON.parse(line));
    expect(lines).toHaveLength(2);
    expect(lines[0]).toHaveProperty('checkpoint');
    expect(lines[1]).toHaveProperty('checkpoint_complete');
  });

  it('coalesces the last data line and checkpoint_complete into one chunk', async () => {
    // Regression coverage for https://github.com/powersync-ja/powersync-service/issues/922:
    // on a quiet stream the closing line must leave in the same write as the data line
    // before it, including the null memory-flush marker in between.
    const syncRules = parseSyncConfig(
      /* yaml */ `
        # sync config fixture.
        config:
          edition: 3
        streams:
          stream:
            query: SELECT id, description, value FROM test_full_pk
      `,
      { defaultSchema: 'public' }
    ).config.hydrate(defaultHydrationOptions);
    const storage = {
      getParsedSyncRules() {
        return syncRules;
      },
      watchCheckpointChanges: async function* ({ signal }: { signal: AbortSignal }) {
        yield {
          base: {
            checkpoint: 1n,
            lsn: '1',
            getParameterSets: async () => []
          },
          writeCheckpoint: null,
          update: CHECKPOINT_INVALIDATE_ALL
        };
        await new Promise<void>((resolve) => {
          signal.addEventListener('abort', () => resolve(), { once: true });
        });
      },
      getChecksums: async (_checkpoint: unknown, buckets: { bucket: string }[]) =>
        new Map(buckets.map(({ bucket }) => [bucket, { bucket, checksum: 1, count: 1 }])),
      getBucketDataBatch: async function* (_checkpoint: unknown, buckets: { bucket: string }[]) {
        yield {
          chunkData: {
            bucket: buckets[0].bucket,
            data: [{ op: 'PUT', op_id: '1', checksum: 1 }],
            has_more: false,
            after: '0',
            next_after: '1'
          },
          targetOp: null
        };
        yield { hasMore: false };
      }
    } as Partial<SyncRulesBucketStorage>;

    const serviceContext = mockServiceContext(storage);
    const context: Context = {
      logger,
      service_context: serviceContext,
      token_payload: new JwtPayload({
        exp: Date.now() / 1000 + 10_000,
        iat: Date.now() / 1000 - 10_000,
        sub: 'test-user'
      })
    };
    const request: BasicRouterRequest = {
      headers: {},
      hostname: '',
      protocol: 'http'
    };

    const response = (await syncStreamed.handler({
      context,
      params: { streams: { subscriptions: [{ stream: 'stream', parameters: null, override_priority: null }] } },
      request
    })) as RouterResponse;
    const stream = response.data as Readable;

    const firstChunk = await new Promise<Buffer>((resolve, reject) => {
      stream.once('data', (chunk: Buffer) => resolve(chunk));
      stream.once('error', reject);
    });

    stream.destroy();
    await response.afterSend?.({ clientClosed: true });

    const lines = firstChunk
      .toString('utf8')
      .trim()
      .split('\n')
      .map((line) => JSON.parse(line));
    expect(lines).toHaveLength(3);
    expect(lines[0]).toHaveProperty('checkpoint');
    expect(lines[1]).toHaveProperty('data');
    expect(lines[2]).toHaveProperty('checkpoint_complete');
  });
});

export async function drainWithTimeout(readable: Readable, ms = 2_000) {
  const devNull = new Writable({
    write(_chunk, _enc, cb) {
      cb();
    } // discard everything
  });

  // Throws AbortError if it takes longer than ms, and destroys the stream
  await pipeline(readable, devNull, { signal: AbortSignal.timeout(ms) });
}
