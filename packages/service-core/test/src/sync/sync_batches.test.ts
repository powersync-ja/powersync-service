import { CHECKPOINT_INVALIDATE_ALL, JwtPayload, SyncRulesBucketStorage } from '@/index.js';
import { logger, RouterResponse } from '@powersync/lib-services-framework';
import { DEFAULT_HYDRATION_STATE, nodeSqlite, SqlSyncRules } from '@powersync/service-sync-rules';
import { deserialize } from 'bson';
import { once } from 'node:events';
import * as sqlite from 'node:sqlite';
import { Readable } from 'node:stream';
import { createGunzip, createZstdDecompress } from 'node:zlib';
import { describe, expect, test, vi } from 'vitest';
import { syncStreamed } from '../../../src/routes/endpoints/sync-stream.js';
import { mockServiceContext } from '../routes/mocks.js';

const config = SqlSyncRules.fromYaml(
  /* yaml */ `
    # Sync config fixture.
    config:
      edition: 3
    streams:
      test:
        query: SELECT * FROM test
  `,
  { defaultSchema: 'public' }
).config.hydrate({ hydrationState: DEFAULT_HYDRATION_STATE, sqlite: nodeSqlite(sqlite) });

function fixture() {
  const storage: Partial<SyncRulesBucketStorage> = {
    getParsedSyncRules: () => config,
    watchCheckpointChanges: async function* ({ signal }) {
      yield {
        base: { checkpoint: 1n, lsn: null, getParameterSets: vi.fn() },
        writeCheckpoint: null,
        update: CHECKPOINT_INVALIDATE_ALL
      };
      // Keep the connection quiet and open so ending the stream cannot flush completion for us.
      if (!signal.aborted) {
        await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
      }
    },
    getChecksums: async (_checkpoint, buckets) =>
      new Map(buckets.map(({ bucket }) => [bucket, { bucket, count: 1, checksum: 1 }])),
    getBucketDataBatch: async function* (_checkpoint, buckets) {
      yield {
        chunkData: {
          bucket: buckets[0].bucket,
          after: '0',
          next_after: '1',
          has_more: false,
          data: [{ op: 'PUT', op_id: '1', checksum: 1, data: JSON.stringify({ id: 0 }) }]
        },
        targetOp: null,
        requestHasMore: false
      };
    }
  };
  const context = mockServiceContext(storage);
  const params = { streams: { subscriptions: [{ stream: 'test', parameters: null, override_priority: null }] } };
  const token = new JwtPayload({ sub: 'test', exp: Date.now() / 1000 + 600 });
  return { context, params, token };
}

function bsonDocuments(buffer: Buffer) {
  const documents = [];
  for (let offset = 0; offset < buffer.length; ) {
    const length = buffer.readInt32LE(offset);
    documents.push(deserialize(buffer.subarray(offset, offset + length), { promoteBuffers: true }));
    offset += length;
  }
  return documents;
}

// Regression for #923: a quiet stream must not write a tiny completion in a separate chunk.
describe.each([false, true])('HTTP completion coalescing, BSON=%s', (useBson) => {
  test.each(['identity', 'gzip', 'zstd'])(
    'delivers data and completion in one decoded chunk with %s',
    async (encoding) => {
      const { context, params, token } = fixture();
      const response = (await syncStreamed.handler({
        context: { service_context: context, token_payload: token, logger: logger.child({}) },
        params,
        request: {
          hostname: '',
          protocol: 'http',
          headers: {
            accept: useBson ? 'application/vnd.powersync.bson-stream' : 'application/x-ndjson',
            'accept-encoding': encoding
          }
        }
      })) as RouterResponse;
      const source = response.data as Readable;
      let decoded = source;
      if (encoding === 'gzip') {
        decoded = source.pipe(createGunzip());
      } else if (encoding === 'zstd') {
        decoded = source.pipe(createZstdDecompress());
      }
      try {
        while (true) {
          const [buffer] = await once(decoded, 'data', { signal: AbortSignal.timeout(1000) });
          const lines = useBson
            ? bsonDocuments(buffer)
            : buffer
                .toString()
                .trim()
                .split('\n')
                .map((line: string) => JSON.parse(line));
          const index = lines.findIndex((line: Record<string, unknown>) => 'data' in line);
          if (index >= 0) {
            expect(lines.slice(index)).toEqual([
              { data: expect.objectContaining({ next_after: '1' }) },
              { checkpoint_complete: { last_op_id: '1' } }
            ]);
            break;
          }
        }
      } finally {
        decoded.destroy();
        source.destroy();
        await response.afterSend?.({ clientClosed: true });
      }
    }
  );
});
