import {
  createDataCompressionAdapter,
  encodeSyncStream,
  RequestTracker,
  syncLineToBson,
  type CreateSyncStreamAdapterOptions,
  type StreamingSyncBatch,
  type StreamingSyncData
} from '@/index.js';
import { deserialize } from 'bson';
import { zstdDecompressSync } from 'node:zlib';
import { describe, expect, test, vi } from 'vitest';
import { createNodeZstdAdapter } from '../examples/NodeZstdCompression.js';
import { mockServiceContext } from '../routes/mocks.js';

const payload = JSON.stringify({ description: 'Test data. '.repeat(200) });
const options = (reportDataSyncedBytesDiff: (diff: number) => void = vi.fn()): CreateSyncStreamAdapterOptions => ({
  params: { data_compression: true },
  isEncodingAsBson: true,
  signal: new AbortController().signal,
  reportDataSyncedBytesDiff
});

function chunk(data = payload): StreamingSyncData {
  return {
    data: {
      bucket: 'test',
      after: '0',
      next_after: '42',
      has_more: false,
      data: [{ op: 'PUT', op_id: '42', object_type: 'test', object_id: 'row', checksum: 123n, subkey: 'key', data }]
    }
  };
}

async function collect(adapter: ReturnType<typeof createNodeZstdAdapter>, batch: StreamingSyncBatch) {
  async function* source() {
    yield batch;
  }
  const output: StreamingSyncBatch[] = [];
  for await (const result of adapter.transform(source())) {
    output.push(result);
  }
  return output[0];
}

describe('Node Zstd example adapter', () => {
  test('round trips BSON, preserves source data, and reports the exact serialized-size correction', async () => {
    const input = [chunk(), { checkpoint_complete: { last_op_id: '42' } }] satisfies StreamingSyncBatch;
    const original = structuredClone(input);
    const report = vi.fn();
    const adapter = createDataCompressionAdapter(options(report), { createAdapter: createNodeZstdAdapter });
    const result = await collect(adapter, input);
    expect(input).toEqual(original);
    expect(result[1]).toBe(input[1]);
    const wire = deserialize(syncLineToBson(result[0]), { promoteBuffers: true });
    const entry = wire.data.data[0];
    expect(entry.data).toBeUndefined();
    expect(Buffer.isBuffer(entry.c)).toBe(true);
    expect(zstdDecompressSync(entry.c).toString('utf8')).toBe(payload);
    expect(entry.dict).toBeUndefined();
    expect(wire.data.dict).toBeUndefined();
    const originalBytes = input.reduce((sum, line) => sum + syncLineToBson(line).length, 0);
    const outputBytes = result.reduce((sum, line) => sum + syncLineToBson(line).length, 0);
    expect(report).toHaveBeenCalledExactlyOnceWith(originalBytes - outputBytes);
  });

  test('applies the size threshold to UTF-8 bytes at the exact boundary', async () => {
    const input = [chunk('é'.repeat(64))];
    const compressed = await collect(createNodeZstdAdapter(options(), { minDataBytes: 128 }), input);
    expect((compressed[0] as StreamingSyncData).data.data[0].c).toBeDefined();
    const skipped = await collect(createNodeZstdAdapter(options(), { minDataBytes: 129 }), input);
    expect(skipped).toBe(input);
  });

  test('passes through small/unprofitable rows, non-PUT operations, null data, controls, and empty batches', async () => {
    const line = chunk('{}');
    line.data.data.push(
      { op: 'REMOVE', op_id: '43', checksum: 0 },
      { op: 'MOVE', op_id: '44', checksum: 0, data: payload },
      { op: 'CLEAR', op_id: '45', checksum: 0 },
      { op: 'PUT', op_id: '46', checksum: 0, data: null }
    );
    const report = vi.fn();
    const adapter = createNodeZstdAdapter(options(report), { minDataBytes: 1 });
    for (const input of [[line], [{ checkpoint_complete: { last_op_id: '42' } }], []] satisfies StreamingSyncBatch[]) {
      expect(await collect(adapter, input)).toBe(input);
    }
    expect(report).not.toHaveBeenCalled();
  });

  test('accounts original bytes before completion logging and keeps actual output bytes separate', async () => {
    const { metricsEngine } = mockServiceContext(null);
    const tracker = new RequestTracker(metricsEngine);
    const input = [chunk(), { checkpoint_complete: { last_op_id: '42' } }] satisfies StreamingSyncBatch;
    const expectedBytes = input.reduce((sum, line) => sum + syncLineToBson(line).length, 0);
    const resumed = vi.fn();
    async function* source() {
      yield input;
      yield [];
      resumed(tracker.getIncrementalCheckpointStats());
    }
    const adapter = createNodeZstdAdapter(options((diff) => tracker.addDataSyncedBytesDiff(diff)));
    let actualBytes = 0;
    for await (const encoded of encodeSyncStream(adapter.transform(source()), { isEncodingAsBson: true, tracker })) {
      actualBytes += encoded.length;
      const documents = [];
      for (let offset = 0; offset < encoded.length; ) {
        const size = encoded.readInt32LE(offset);
        documents.push(deserialize(encoded.subarray(offset, offset + size)));
        offset += size;
      }
      expect(documents).toHaveLength(2);
      expect(documents[1]).toEqual(input[1]);
    }
    expect(tracker.dataSyncedBytes).toBe(expectedBytes);
    expect(tracker.dataSentBytes).toBe(actualBytes);
    expect(actualBytes).toBeLessThan(expectedBytes);
    expect(resumed).toHaveBeenCalledWith({ operations_synced: 0, data_synced_bytes: expectedBytes });
  });

  test('closes its source on cancellation without reporting a correction', async () => {
    const controller = new AbortController();
    const report = vi.fn();
    const closed = vi.fn();
    async function* source() {
      try {
        yield [chunk()];
      } finally {
        closed();
      }
    }
    const adapter = createNodeZstdAdapter({ ...options(report), signal: controller.signal });
    const iterator = adapter.transform(source())[Symbol.asyncIterator]();
    controller.abort();
    await expect(iterator.next()).rejects.toMatchObject({ name: 'AbortError' });
    expect(closed).toHaveBeenCalledOnce();
    expect(report).not.toHaveBeenCalled();
  });
});
