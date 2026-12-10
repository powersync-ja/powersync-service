import type { CreateSyncStreamAdapterOptions, SyncStreamAdapter } from '@/sync/SyncStreamAdapter.js';
import { promisify } from 'node:util';
import { constants, zstdCompress } from 'node:zlib';

const compress = promisify(zstdCompress);

export const DEFAULT_NODE_ZSTD_OPTIONS = {
  level: 1,
  minDataBytes: 1024,
  minSavingsBytes: 8
};

/**
 * Example only: Node's per-row asynchronous Zstd calls are too slow for production sync throughput.
 * This file is deliberately outside the production build and is never selected by configuration.
 * Use through createDataCompressionAdapter with an explicitly supplied test provider.
 */
export function createNodeZstdAdapter(
  { signal, reportDataSyncedBytesDiff }: CreateSyncStreamAdapterOptions,
  settings: Partial<typeof DEFAULT_NODE_ZSTD_OPTIONS> = {}
): SyncStreamAdapter {
  const options = { ...DEFAULT_NODE_ZSTD_OPTIONS, ...settings };
  for (const [key, value] of Object.entries(options)) {
    if (!Number.isSafeInteger(value) || value < (key === 'minSavingsBytes' ? 0 : 1)) {
      throw new Error(`Invalid Node Zstd option: ${key}`);
    }
  }

  return {
    async *transform(source) {
      for await (const batch of source) {
        signal.throwIfAborted();
        let output = batch;
        let bytesDiff = 0;
        for (const [lineIndex, line] of batch.entries()) {
          if (typeof line === 'string' || !('data' in line)) {
            continue;
          }
          let entries = line.data.data;
          for (const [index, entry] of entries.entries()) {
            if (entry.op !== 'PUT' || typeof entry.data !== 'string') {
              continue;
            }
            // Avoid allocating an input buffer or invoking Zstd for small rows.
            const inputSize = Buffer.byteLength(entry.data, 'utf8');
            if (inputSize < options.minDataBytes) {
              continue;
            }
            signal.throwIfAborted();
            // Await each row to avoid enqueuing unbounded work in the shared libuv thread pool.
            const compressed = await compress(Buffer.from(entry.data, 'utf8'), {
              params: { [constants.ZSTD_c_compressionLevel]: options.level }
            });
            signal.throwIfAborted();
            // BSON `data` string: type + "data\0" + length + UTF-8 + NUL = inputSize + 11.
            // BSON `c` binary: type + "c\0" + length + subtype + bytes = compressed.length + 8.
            const savings = inputSize - compressed.length + 3;
            if (savings <= 0 || savings < options.minSavingsBytes) {
              continue;
            }
            if (entries === line.data.data) {
              entries = [...entries];
            }
            const { data: _plaintext, ...metadata } = entry;
            entries[index] = { ...metadata, c: compressed };
            bytesDiff += savings;
          }
          if (entries !== line.data.data) {
            if (output === batch) {
              output = [...batch];
            }
            output[lineIndex] = { data: { ...line.data, data: entries } };
          }
        }
        if (bytesDiff !== 0) {
          reportDataSyncedBytesDiff(bytesDiff);
        }
        yield output;
      }
    }
  };
}
