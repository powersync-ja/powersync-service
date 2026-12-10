import type { StreamingSyncBatch, StreamingSyncRequest } from '../util/protocol-types.js';

export interface CreateSyncStreamAdapterOptions {
  params: StreamingSyncRequest;
  isEncodingAsBson: boolean;
  /** Aborted on disconnect or token expiry. Use this to cancel pending transformation work. */
  signal: AbortSignal;
  /**
   * Report original serialized bytes minus transformed serialized bytes, including JSON/BSON
   * framing. Call immediately before yielding the output, after any asynchronous work. Positive
   * corrections count as synced bytes; negative corrections offset subsequent serialized bytes.
   * For example, replacing 300 bytes with 200 reports 100; inserting a dictionary reports its
   * negative serialized size. Multiple transformations can each report their own difference.
   */
  reportDataSyncedBytesDiff(diff: number): void;
}

export type CreateSyncStreamAdapter = (options: CreateSyncStreamAdapterOptions) => SyncStreamAdapter;

/**
 * Transforms one connection's checkpoint/data output before transport serialization.
 * Keepalive and token-expiry messages bypass the adapter.
 * Install a per-connection factory in SyncContextOptions.createSyncStreamAdapter for both HTTP
 * and WebSocket output. A no-op can return the source unchanged; other implementations may use
 * a generator or implement an async iterator directly.
 *
 * Preserve protocol ordering, completion batch boundaries, and empty batches used to release
 * retained data. Do not mutate input or stored row data, or retain batches while awaiting new input.
 * Report size changes through the factory's reportDataSyncedBytesDiff callback, including when
 * all lines are removed. Do not read past a completion batch before yielding
 * it: serialization must account for its bytes before the producer resumes checkpoint logging.
 * The returned iterable owns source iteration and resource cleanup: it must close the source on
 * early termination or failure, forward errors, and release its resources when iteration ends.
 */
export interface SyncStreamAdapter {
  transform(source: AsyncIterable<StreamingSyncBatch>): AsyncIterable<StreamingSyncBatch>;
}
