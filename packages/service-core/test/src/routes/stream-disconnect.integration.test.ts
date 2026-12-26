import { CHECKPOINT_INVALIDATE_ALL, ContextProvider, JwtPayload, SyncRulesBucketStorage } from '@/index.js';
import { DEFAULT_HYDRATION_STATE, nodeSqlite, parseSyncConfig } from '@powersync/service-sync-rules';
import { APIMetric } from '@powersync/service-types';
import Fastify from 'fastify';
import * as http from 'node:http';
import * as sqlite from 'node:sqlite';
import { describe, expect, it, onTestFinished } from 'vitest';
import { configureFastifyServer } from '../../../src/routes/configure-fastify.js';
import { syncStreamed } from '../../../src/routes/endpoints/sync-stream.js';
import { registerFastifyErrorHandler, registerFastifyRoutes } from '../../../src/routes/route-register.js';
import { recordingMetricsEngine } from '../recording-metrics.js';
import { mockServiceContext } from './mocks.js';

// Use real HTTP disconnects to verify that transport teardown isn't counted as a stream error.
describe('Sync stream client disconnect', () => {
  /** A stream still writing operations when the client disconnects, as on an initial sync. */
  function busyStorage() {
    return {
      getParsedSyncRules: () =>
        parseSyncConfig(
          `
config:
  edition: 3
streams:
  global:
    auto_subscribe: true
    query: SELECT * FROM test
`,
          { defaultSchema: 'public' }
        ).config.hydrate({ hydrationState: DEFAULT_HYDRATION_STATE, sqlite: nodeSqlite(sqlite) }),
      getChecksums: async (_checkpoint, buckets) =>
        new Map(buckets.map(({ bucket }) => [bucket, { bucket, checksum: 1, count: 100_000 }])),
      getBucketDataBatch: async function* (_checkpoint, buckets) {
        // Bounded so an abort that fails to stop the stream cannot run away.
        for (let batch = 0; batch < 100; batch++) {
          yield {
            chunkData: {
              bucket: buckets[0].bucket,
              data: Array.from({ length: 1000 }, () => ({ op: 'PUT' })),
              has_more: true,
              after: `${batch * 1000}`,
              next_after: `${(batch + 1) * 1000}`
            },
            targetOp: null
          };
        }
      },
      watchCheckpointChanges: async function* ({ signal }) {
        yield {
          // Past the last operation above, so that the bucket always has more data to download.
          base: { checkpoint: 100_001n, lsn: '1', getParameterSets: async () => [] },
          writeCheckpoint: null,
          update: CHECKPOINT_INVALIDATE_ALL
        };
        await new Promise<void>((resolve) => signal.addEventListener('abort', () => resolve(), { once: true }));
      }
    } as Partial<SyncRulesBucketStorage>;
  }

  function openStreamAndHangUp(address: string, acceptEncoding: string): Promise<number> {
    const url = new URL(syncStreamed.path, address);
    return new Promise<number>((resolve, reject) => {
      const clientRequest = http.request(
        {
          host: url.hostname,
          port: url.port,
          path: url.pathname,
          method: 'POST',
          headers: { 'content-type': 'application/json', 'accept-encoding': acceptEncoding }
        },
        (clientResponse) => {
          const status = clientResponse.statusCode!;
          clientResponse.on('error', () => {});
          if (status != 200) {
            clientResponse.resume();
            clientResponse.once('end', () => resolve(status));
            return;
          }
          clientResponse.once('data', () => {
            clientRequest.destroy();
            resolve(status);
          });
        }
      );
      clientRequest.on('error', (error) => reject(error));
      clientRequest.end(JSON.stringify({ raw_data: true }));
    });
  }

  async function abortClientMidStream(acceptEncoding: string) {
    const recorder = recordingMetricsEngine('stream-disconnect-test');
    onTestFinished(() => recorder.shutdown());
    const service_context = mockServiceContext(busyStorage(), recorder.engine);
    const contextProvider: ContextProvider = async (_request, options) => ({
      logger: options.logger,
      service_context,
      token_payload: new JwtPayload({
        exp: Date.now() / 1000 + 10_000,
        iat: Date.now() / 1000 - 10_000,
        sub: 'test-user'
      })
    });

    const app = Fastify();
    registerFastifyErrorHandler(app);
    registerFastifyRoutes(app, contextProvider, [{ ...syncStreamed, authorize: async () => ({ authorized: true }) }]);

    try {
      const address = await app.listen({ port: 0, host: '127.0.0.1' });
      await openStreamAndHangUp(address, acceptEncoding);

      // Wait for afterSend to record the close.
      await expect
        .poll(() =>
          recorder.seriesValue(APIMetric.SYNC_CONNECTIONS, {
            outcome: 'ok',
            close_reason: 'client_closed',
            transport: 'http_stream'
          })
        )
        .toBe(1);

      expect(await recorder.seriesValue(APIMetric.SYNC_CONNECTIONS, { outcome: 'error' })).toBeUndefined();
      expect(await recorder.seriesValue(APIMetric.SYNC_CONNECTIONS, {})).toBe(1);
      expect(await recorder.seriesValue(APIMetric.CONCURRENT_CONNECTIONS, {})).toBe(0);
    } finally {
      await app.close();
    }
  }

  it('counts a real client hangup as an ok close', async () => {
    await abortClientMidStream('identity');
  });

  it('counts a real client hangup on a compressed response as an ok close', async () => {
    // Gzip adds a separate teardown path.
    await abortClientMidStream('gzip');
  });

  it('releases the concurrency slot when the client hangs up', async () => {
    const recorder = recordingMetricsEngine('stream-disconnect-queue-test');
    onTestFinished(() => recorder.shutdown());
    const app = Fastify();
    configureFastifyServer(app, {
      service_context: mockServiceContext(busyStorage(), recorder.engine),
      routes: {
        api: { routes: [] },
        checkpointing: { routes: [] },
        sync_stream: {
          // Only allow a single concurrent request to provoke 429 errors when a close is not detected.
          queue_options: { concurrency: 1, max_queue_depth: 0 },
          routes: [
            {
              ...syncStreamed,
              authorize: async ({ context }) => {
                context.token_payload = new JwtPayload({
                  exp: Date.now() / 1000 + 10_000,
                  iat: Date.now() / 1000 - 10_000,
                  sub: 'test-user'
                });
                return { authorized: true };
              }
            }
          ]
        }
      }
    });

    try {
      const address = await app.listen({ port: 0, host: '127.0.0.1' });

      for (let i = 1; i <= 3; i++) {
        expect(await openStreamAndHangUp(address, 'identity')).toBe(200);
        await expect.poll(() => recorder.seriesValue(APIMetric.CONCURRENT_CONNECTIONS, {})).toBe(0);
        await expect
          .poll(() => recorder.seriesValue(APIMetric.SYNC_CONNECTIONS, { close_reason: 'client_closed' }))
          .toBe(i);
      }
      expect((await recorder.seriesValue(APIMetric.SYNC_CONNECTIONS, { close_reason: 'concurrency_limit' })) ?? 0).toBe(
        0
      );
    } finally {
      await app.close();
    }
  });
});
