import { Logger, ObserverClient } from '@powersync/lib-services-framework';
import {
  BucketDataSource,
  HydratedSyncConfig,
  ParameterLookupRows,
  ScopedParameterLookup
} from '@powersync/service-sync-rules';
import * as bson from 'bson';
import { PerformanceTracer } from '../tracing/PerformanceTracer.js';
import * as util from '../util/util-index.js';
import { BucketStorageBatch, FlushedResult, SaveUpdate } from './BucketStorageBatch.js';
import { BucketStorageFactory } from './BucketStorageFactory.js';
import { ParsedSyncConfigSet } from './ParsedSyncConfigSet.js';
import type { ParseSyncConfigOptions } from './PersistedSyncConfigContent.js';
import { SourceEntityDescriptor } from './SourceEntity.js';
import { SourceTable } from './SourceTable.js';
import { SourceTableCandidateReconciler } from './SourceTableReconciler.js';
import { StorageVersionConfig } from './StorageVersionConfig.js';
import { SyncStorageWriteCheckpointAPI } from './WriteCheckpointAPI.js';

/**
 * Storage for a specific replication stream.
 *
 * Replication writes source changes, source table metadata, snapshot progress,
 * resume positions, and checkpoint boundaries through this interface. The sync
 * API reads the same stream state as checkpoints, checksums, bucket data,
 * parameter lookup rows, and write-checkpoint acknowledgements.
 */
export interface SyncRulesBucketStorage
  extends ObserverClient<SyncRulesBucketStorageListener>,
    SyncStorageWriteCheckpointAPI {
  readonly replicationStreamId: number;
  readonly replicationStreamName: string;
  readonly storageConfig: StorageVersionConfig;

  /**
   * Optional input row-count target for source connectors to coordinate fetch
   * sizes with storage. This is a hint, not a source query or transaction limit.
   */
  readonly replicationInputBatchSize?: number;

  readonly factory: BucketStorageFactory;
  readonly logger: Logger;

  /**
   * Create a writer for a source-specific unit of replication work.
   *
   * The writer may be used for a long-running streaming attempt, a table
   * snapshot, a page of snapshot work, or a short setup step. Pending work
   * that should be persisted must be flushed, committed, or kept alive at the
   * appropriate source boundary before the writer is disposed.
   */
  createWriter(options: CreateWriterOptions): Promise<BucketStorageBatch>;

  /**
   * Callback wrapper around `createWriter()`.
   *
   * @deprecated Use `createWriter()` with `await using` instead.
   */
  startBatch(
    options: CreateWriterOptions,
    callback: (batch: BucketStorageBatch) => Promise<void>
  ): Promise<FlushedResult | null>;

  /**
   * Get the canonical parsed sync config set for the given parse options.
   *
   * Repeated calls with the same options return the same instance for the lifetime of
   * this storage instance. This is the identity boundary for parsed sync config state:
   * all operations against this storage instance must use parsed objects from sets
   * returned here, never from an independent parse of the same content.
   */
  getParsedSyncConfigSet(options: ParseSyncConfigOptions): ParsedSyncConfigSet;

  /**
   * Shortcut for `getParsedSyncConfigSet(options).hydratedSyncConfig`.
   */
  getParsedSyncRules(options: ParseSyncConfigOptions): HydratedSyncConfig;

  /**
   * Terminate the replication stream.
   *
   * This clears the storage, and sets state to TERMINATED.
   *
   * Must only be called on stopped replication streams.
   */
  terminate(options?: TerminateOptions): Promise<void>;

  getStatus(): Promise<ReplicationStreamStatus>;

  /**
   * Clear the storage, without changing state.
   */
  clear(options?: ClearStorageOptions): Promise<void>;

  /**
   * Record a replication error.
   *
   * This could be a recoverable error (e.g. temporary network failure),
   * or a permanent error (e.g. missing toast data).
   *
   * Errors are cleared on flush.
   */
  reportError(e: any): Promise<void>;

  /**
   * Whether parameter compaction can run when {@link CompactOptions.incrementalOnly} is set.
   *
   * Storage implementations that do not support incremental parameter compaction must return
   * false; the compact command will skip parameter compaction in that mode.
   */
  supportsIncrementalParameterCompaction(): boolean;

  compact(options?: CompactOptions): Promise<void>;

  /**
   * Compact storage after initial replication, before the first checkpoint exists.
   */
  compactInitialReplication(options: CompactInitialReplicationOptions): Promise<CompactInitialReplicationResults>;

  // ## Read operations

  getCheckpoint(): Promise<ReplicationCheckpoint>;

  /**
   * Given two checkpoints, return the changes in bucket data and parameters that may have occurred
   * in that period.
   *
   * This is a best-effort optimization:
   * 1. This may include more changes than what actually occurred.
   * 2. This may return invalidateDataBuckets or invalidateParameterBuckets instead of returning
   *    specific changes.
   * @param options
   */
  getCheckpointChanges(options: GetCheckpointChangesOptions): Promise<CheckpointChanges>;

  /**
   * Yields the latest user write checkpoint whenever the sync checkpoint updates.
   *
   * The stream stops or errors if this is not the active sync config (anymore).
   */
  watchCheckpointChanges(options: WatchWriteCheckpointOptions): AsyncIterable<StorageCheckpointUpdate>;

  /**
   * Get a "batch" of data for a checkpoint.
   *
   * The results will be split into separate SyncBucketData chunks to:
   * 1. Separate buckets.
   * 2. Limit the size of each individual chunk according to options.batchSizeLimitBytes.
   *
   * The batch may not contain all data for the checkpoint, if the checkpoint is large. The caller must
   * continue querying if either:
   * 1. The last chunk for any bucket has has_more = true.
   * 2. A SyncBucketDataBatchEnd is returned with hasMore = true.
   *
   * The first check can be skipped if a SyncBucketDataBatchEnd is returned with hasMore = false.
   *
   * @param checkpoint the checkpoint
   * @param dataBuckets current bucket states
   * @param options batch size options
   */
  getBucketDataBatch(
    checkpoint: ReplicationCheckpoint,
    dataBuckets: BucketDataRequest[],
    options?: BucketDataBatchOptions
  ): AsyncIterable<SyncBucketDataChunk | SyncBucketDataBatchEnd>;

  /**
   * Compute checksums for a given list of buckets.
   *
   * Returns zero checksums for any buckets not found.
   *
   * This may be slow, depending on the size of the buckets.
   * The checksums are cached internally to compensate for this, but does not cover all cases.
   */
  getChecksums(
    checkpoint: ReplicationCheckpoint,
    buckets: BucketChecksumRequest[],
    options?: BucketChecksumOptions
  ): Promise<util.ChecksumMap>;

  /**
   * Clear checksum cache. Primarily intended for tests.
   */
  clearChecksumCache(): void;

  /**
   * Optional storage-provider cleanup for sync configs that have been stopped
   * inside this replication stream.
   */
  cleanupStoppedSyncConfigs?(options: CleanupStoppedSyncConfigsOptions): Promise<CleanupStoppedSyncConfigsResult>;
}

export interface SyncRulesBucketStorageListener {
  batchStarted: (batch: BucketStorageBatch) => void;
}

export interface BucketDataRequest {
  bucket: string;
  start: util.InternalOpId;
  source: BucketDataSource;
}
export interface BucketChecksumRequest {
  bucket: string;
  source: BucketDataSource;
}

export interface BucketChecksumOptions {
  requestHint?: BucketRequestHint;
}

export type BucketRequestHint = 'bulk' | 'incremental';

export interface ReplicationStreamStatus {
  /**
   * Source position to resume replication from.
   */
  resumeLsn: string | null;
  /**
   * True if _every_ active/processing sync config has a client-visible checkpoint.
   */
  snapshotDone: boolean;
}
export interface ResolveTablesOptions {
  connection_id: number;
  /**
   * Source table or collection metadata discovered during snapshot or streaming.
   */
  source: SourceEntityDescriptor;
  /**
   * Classifies overlapping persisted tables. Defaults to identity-based reconciliation.
   * This may run inside a storage transaction and must not mutate storage.
   */
  reconcileSourceTables?: SourceTableCandidateReconciler;
  /**
   * For tests only - custom id generator for stable ids.
   */
  idGenerator?: () => string | bson.ObjectId;
  /**
   * For tests only - override the parsed sync config set used.
   */
  parsedSyncConfig?: ParsedSyncConfigSet;
}

export interface ResolveTablesResult {
  /**
   * Current source table mappings that should receive replicated data.
   */
  tables: SourceTable[];
  /**
   * Outdated source table mappings that should be removed by the connector.
   */
  dropTables: SourceTable[];
}

/**
 * Options for creating a storage writer.
 */
export interface CreateWriterOptions extends ParseSyncConfigOptions {
  /**
   * Source-specific zero or empty replication position.
   */
  zeroLSN: string;
  /**
   * Whether or not to store a copy of the current data.
   *
   * This is needed if we need to apply partial updates, for example
   * when we get TOAST values from Postgres.
   *
   * This is not needed when we get the full document from the source
   * database, for example from MongoDB.
   */
  storeCurrentData: boolean;

  /**
   * Set to true for initial replication.
   *
   * This will avoid creating new operations for rows previously replicated.
   */
  skipExistingRows?: boolean;

  /**
   * Callback called when an update cannot reconstruct a complete current row,
   * including replay of an update whose incomplete row was already persisted.
   *
   * This is expected to happen in some initial replication edge cases, only if storeCurrentData = true.
   *
   * The callback must synchronously enqueue repair keys, without mutating the
   * record, throwing, returning a promise, or re-entering storage. It can run
   * during flush rather than save, including after the data transaction commits.
   * It is not an indication that a source checkpoint has advanced. Notifications
   * can repeat on source replay; consumers must tolerate repeated repair keys.
   *
   * Consumers must explicitly await flush(), complete its queued repairs, and
   * only then commit/keepalive, persist a resume position, or acknowledge the
   * source. Do not rely on commit() auto-flushing pending rows when supplying
   * this callback. Repair failures must stop progress and restart replication;
   * the in-memory repair queue is not durable. Keep input records stable until
   * their flush completes so deferred callbacks observe the original key. The
   * update's after record must contain the full repair key; the callback receives
   * that original update, rather than the merged current row.
   */
  markRecordUnavailable?: BucketStorageMarkRecordUnavailable;

  hooks?: StorageHooks;

  tracer?: PerformanceTracer<'storage' | 'evaluate'>;

  logger?: Logger;

  /**
   * Aborts long-running storage work started by this writer, such as uploads to object storage.
   *
   * This does not replace flushing or committing at the appropriate source boundary: it only
   * cancels work that is still in flight when replication stops.
   */
  signal?: AbortSignal;
}

export interface StorageHooks {
  beforeBatchFlush?: (batch: BucketStorageBatch) => Promise<void>;
  afterBatchFlush?: (batch: BucketStorageBatch) => Promise<void>;
}

/**
 * @deprecated Use `CreateWriterOptions`.
 */
export interface StartBatchOptions extends CreateWriterOptions {}

export interface CompactOptions {
  /**
   * Heap memory limit for the compact process.
   *
   * Add around 64MB to this to determine the "--max-old-space-size" argument.
   * Add another 80MB to get RSS usage / memory limits.
   */
  memoryLimitMB?: number;

  /**
   * If specified, ignore any operations newer than this when compacting.
   *
   * This is primarily for tests, where we want to test compacting at a specific
   * point.
   *
   * This can also be used to create a "safe buffer" of recent operations that should
   * not be compacted, to avoid invalidating checkpoints in use.
   */
  maxOpId?: util.InternalOpId;

  /**
   * If specified, compact only the specific buckets.
   *
   * If not specified, compacts all buckets.
   *
   * These must be full bucket names (e.g., "global[]", "mybucket[\"user1\"]").
   * Bucket definition names (e.g., "global") are not supported.
   */
  compactBuckets?: string[];

  compactParameterData?: boolean;

  /**
   * Only perform compaction that can be done incrementally.
   *
   * This includes full bucket compaction on MongoDB V3 storage.
   *
   * On MongoDB v1 and Postgres storage, this makes compacting a no-op.
   */
  incrementalOnly?: boolean;

  /**
   * Delete client-requested write checkpoints created before this time.
   *
   * Generated write checkpoints are not affected.
   */
  deleteCheckpointRequestsBefore?: Date;

  /** Minimum of 2 */
  clearBatchLimit?: number;

  /** Minimum of 1 */
  moveBatchLimit?: number;

  /** Minimum of 1 */
  moveBatchQueryLimit?: number;

  /** Byte cap per read batch for streaming compaction. Default 16MB. */
  moveBatchByteLimit?: number;

  /**
   * Minimum number new operations in a bucket to trigger compaction of that bucket.
   *
   * Minimum of 1, default of 10.
   */
  minBucketChanges?: number;

  /**
   * Minimum ratio of new operations to existing operations in a bucket to trigger compaction of that bucket.
   *
   * Number between 0 and 1, default of 0.1.
   */
  minChangeRatio?: number;

  /** Minimum delay before a V3 bucket is checked for chunk compaction. Default: five minutes. */
  minCompactChunkIntervalMs?: number;

  /** Minimum elapsed write pressure before the v3 sliding-scale full compact. Default: two hours. */
  minCompactFullIntervalMs?: number;

  /** Maximum age of writes not covered by a v3 full compact. */
  maxCompactFullIntervalMs?: number;

  /** How long a v3 worker owns a claimed bucket before another worker may recover it. */
  compactLeaseDurationMs?: number;

  /**
   * Internal/testing use: Cache size for compacting parameters.
   */
  compactParameterCacheLimit?: number;

  signal?: AbortSignal;

  logger?: Logger;
}

export interface CompactInitialReplicationOptions {
  /** Internal/testing use: bypass the new-chunk threshold in MongoDB V3/V4 storage. */
  forceChunkCompaction?: boolean;
  /**
   * Compact data up to this op id.
   *
   * Defaults to the highest persisted op id for the replication stream, which covers
   * the common case of compacting right after initial replication, before
   * the first checkpoint exists.
   */
  maxOpId?: util.InternalOpId;
  minBucketChanges?: number;
  signal?: AbortSignal;
}

export interface CompactInitialReplicationResults {
  /**
   * Number of buckets processed.
   */
  buckets: number;
}

export interface ClearStorageOptions {
  signal?: AbortSignal;
}

export interface CleanupStoppedSyncConfigsOptions {
  signal?: AbortSignal;
  logger?: Logger;
  defaultSchema: string;
  sourceConnectionTag: string;
}

export interface CleanupStoppedSyncConfigsResult {
  stoppedSyncConfigsRemoved: number;
  bucketDataCollectionsDropped: number;
  parameterIndexCollectionsDropped: number;
  /** Best-effort number, not accurate if the operation takes longer than the timeout. */
  bucketStateDocumentsDeleted: number;
  sourceRecordCollectionsDropped: number;
  sourceTablesUpdated: number;
  sourceTablesDeleted: number;
}

export interface TerminateOptions extends ClearStorageOptions {
  /**
   * If true, also clear the storage before terminating.
   */
  clearStorage: boolean;
}

export interface BucketDataBatchOptions {
  requestHint?: BucketRequestHint;

  /** Abort any in-progress work for this batch, including object-storage downloads. */
  signal?: AbortSignal;

  /** Traces data reads performed by the storage implementation. */
  tracer?: PerformanceTracer<string>;

  /** Limit number of documents returned. Defaults to 1000. */
  limit?: number;

  /**
   * Limit size of chunks returned. Defaults to 1MB.
   *
   * This is a lower bound, not an upper bound. As soon as the chunk size goes over this limit,
   * it is returned.
   *
   * Note that an individual data row can be close to 16MB in size, so this does not help in
   * extreme cases.
   */
  chunkLimitBytes?: number;
}

export interface SyncBucketDataChunk {
  chunkData: util.SyncBucketData;
  targetOp: util.InternalOpId | null;
}

export interface SyncBucketDataBatchEnd {
  /**
   * True if there may be more data for this checkpoint, and the caller should continue querying.
   *
   * This is different from `SyncBucketDataChunk.has_more`, which is per-bucket. This is a global signal for the
   * entire request, and may be true even if there is no returned chunk with has_more: true.
   */
  hasMore: boolean;
}

export function isBatchEnd(chunk: SyncBucketDataChunk | SyncBucketDataBatchEnd): chunk is SyncBucketDataBatchEnd {
  return (chunk as SyncBucketDataBatchEnd).hasMore !== undefined;
}

export interface ReplicationCheckpoint {
  readonly checkpoint: util.InternalOpId;
  readonly lsn: string | null;

  /**
   * Used to resolve "dynamic" parameter queries.
   *
   * This gets parameter sets specific to this checkpoint.
   *
   * @throws {@link ParameterSetLimitExceededError}
   * Thrown if resolved lookups in bucket storage exceed the `limit` parameter.
   */
  getParameterSets(lookups: ScopedParameterLookup[], limit: number): Promise<ParameterLookupRows[]>;
}

/**
 * An exception thrown by {@link ReplicationCheckpoint} implementations if there are too many parameter results.
 *
 * This is not a suitable exception to show to users, `BucketParameterState` adds additional context.
 */
export class ParameterSetLimitExceededError extends Error {
  constructor(
    readonly limit: number,
    readonly breakdown?: ParameterQueryInvocationLog[]
  ) {
    super(`Too many parameter results (limit was ${limit})`);
  }
}

export interface ParameterQueryInvocationLog {
  /**
   * The definition for which a parameter query was invoked.
   *
   * The exact format of definition is unspecified, it's shown to users to help them debug this failure.
   */
  definition: string;
  /**
   * If {@link didExceedLimit} is false, the amount of rows returned by the invocation.
   *
   * Otherwise, the maximum amount of rows this invocation was allowed to return.
   */
  resultsOrLimit: number;
  didExceedLimit: boolean;
}

export interface WatchWriteCheckpointOptions {
  /** user_id and client_id combined. */
  user_id: string;

  signal: AbortSignal;
}

export interface WatchFilterEvent {
  changedDataBucket?: string;
  changedParameterBucketDefinition?: string;
  invalidate?: boolean;
}

export interface WriteCheckpoint {
  base: ReplicationCheckpoint;
  writeCheckpoint: util.InternalOpId | null;
}

export interface StorageCheckpointUpdate extends WriteCheckpoint {
  update: CheckpointChanges;
}

export interface GetCheckpointChangesOptions {
  lastCheckpoint: ReplicationCheckpoint;
  nextCheckpoint: ReplicationCheckpoint;
}

export interface CheckpointChanges {
  updatedDataBuckets: Set<string>;
  invalidateDataBuckets: boolean;
  /** Serialized using JSONBig */
  updatedParameterLookups: Set<string>;
  invalidateParameterBuckets: boolean;
}

export const CHECKPOINT_INVALIDATE_ALL: CheckpointChanges = {
  updatedDataBuckets: new Set<string>(),
  invalidateDataBuckets: true,
  updatedParameterLookups: new Set<string>(),
  invalidateParameterBuckets: true
};

/**
 * Synchronously queues a repair; see CreateWriterOptions.markRecordUnavailable for ordering requirements.
 *
 * Requires an explicit undefined return type to avoid accidental async usage.
 */
export type BucketStorageMarkRecordUnavailable = (record: SaveUpdate) => undefined;
