import { RustError, RustParameter, RustRow, ToastableSqliteRow } from '@powersync/service-sync-rules';
import * as bson from 'bson';

import { storage } from '@powersync/service-core';
import { mongoTableId } from '../../utils/util.js';
import { DEFAULT_REPLICATION_BATCH_LIMITS, ReplicationBatchLimits } from './ReplicationBatchLimits.js';

/**
 * Maximum size of size of current_data documents we lookup at a time.
 */
const MAX_CURRENT_DATA_BATCH_SIZE = 16_000_000;

/**
 * Batch of input row operations and custom checkpoints.
 *
 * We accumulate operations up to the configured input count/byte targets,
 * then further split rows into sub-batches if MAX_CURRENT_DATA_BATCH_SIZE is exceeded.
 * Custom checkpoints bypass row evaluation and are persisted with the input's publication.
 */
export class OperationBatch {
  batch: RecordOperation[] = [];
  readonly customWriteCheckpoints: storage.CustomWriteCheckpointOptions[] = [];
  currentSize: number = 0;

  /**
   * Pending evaluation of undecoded rows in this batch, started when the batch is captured for a flush.
   *
   * Once resolved, all undecoded operations in this batch have {@link RecordOperation.rustResult} set.
   */
  rustEvaluation: Promise<void> | null = null;

  constructor(private readonly limits: ReplicationBatchLimits = DEFAULT_REPLICATION_BATCH_LIMITS) {}

  /** Row count only: custom checkpoints bypass source-record lookup and repair. */
  get length() {
    return this.batch.length;
  }

  push(op: RecordOperation) {
    this.batch.push(op);
    this.currentSize += op.estimatedSize;
  }

  addCustomWriteCheckpoint(checkpoint: storage.CustomWriteCheckpointOptions) {
    this.customWriteCheckpoints.push(checkpoint);
    this.currentSize += bson.calculateObjectSize(checkpoint);
  }

  shouldFlush() {
    return (
      this.batch.length >= this.limits.maxInputBatchCount ||
      this.customWriteCheckpoints.length >= this.limits.maxInputBatchCount ||
      this.currentSize > this.limits.maxInputBatchBytes
    );
  }

  hasData() {
    return this.length > 0 || this.customWriteCheckpoints.length > 0;
  }

  /**
   *
   * @param sizes Map of source key to estimated size of the current_data document, or undefined if current_data is not persisted.
   *
   */
  *batched(sizes: Map<string, number> | undefined): Generator<RecordOperation[]> {
    if (this.length === 0) {
      return;
    }
    if (sizes == null) {
      yield this.batch;
      return;
    }
    let currentBatch: RecordOperation[] = [];
    let currentBatchSize = 0;
    for (let op of this.batch) {
      const key = op.internalBeforeKey;
      const size = sizes.get(key) ?? 0;
      if (currentBatchSize + size > MAX_CURRENT_DATA_BATCH_SIZE && currentBatch.length > 0) {
        yield currentBatch;
        currentBatch = [];
        currentBatchSize = 0;
      }
      currentBatchSize += size;
      currentBatch.push(op);
    }
    if (currentBatch.length > 0) {
      yield currentBatch;
    }
  }
}

/** Outputs of evaluating an undecoded source row in Rust. */
export interface RustEvaluationResult {
  readonly rows: readonly RustRow[];
  readonly parameters: readonly RustParameter[];
  readonly errors: readonly RustError[];
}

export class RecordOperation {
  public readonly afterId: storage.ReplicaId | null;
  public readonly beforeId: storage.ReplicaId;
  public readonly internalBeforeKey: string;
  public readonly internalAfterKey: string | null;
  public readonly estimatedSize: number;

  /**
   * For undecoded rows, the result of evaluating the row in Rust.
   *
   * This is set by `MongoRustEvaluator.evaluate` before the operation is prepared. Operations moved into a resume
   * batch keep their results, so they're only evaluated once.
   */
  public rustResult: RustEvaluationResult | null = null;

  constructor(public readonly record: storage.SaveOptions | storage.SaveUndecodedOptions) {
    const afterId = record.afterReplicaId ?? null;
    const beforeId = record.beforeReplicaId ?? record.afterReplicaId;
    this.afterId = afterId;
    this.beforeId = beforeId;
    this.internalBeforeKey = cacheKey(mongoTableId(record.sourceTable.id), beforeId);
    this.internalAfterKey = afterId ? cacheKey(mongoTableId(record.sourceTable.id), afterId) : null;

    const after = record.after;
    this.estimatedSize =
      estimateRowSize(record.before) + (after instanceof Uint8Array ? 12 + after.byteLength : estimateRowSize(after));
  }

  /** The raw BSON document for undecoded inserts and updates, or null for decoded rows and deletes. */
  get undecodedAfter(): Uint8Array | null {
    const after = this.record.after;
    return after instanceof Uint8Array ? after : null;
  }
}

/**
 * In-memory cache key - must not be persisted.
 */
export function cacheKey(table: bson.ObjectId, id: storage.ReplicaId) {
  if (storage.isUUID(id)) {
    return `${table.toHexString()}.${id.toHexString()}`;
  } else if (typeof id == 'string') {
    return `${table.toHexString()}.${id}`;
  } else {
    return `${table.toHexString()}.${(bson.serialize({ id: id }) as Buffer).toString('base64')}`;
  }
}

/**
 * Estimate in-memory size of row.
 */
function estimateRowSize(record: ToastableSqliteRow | undefined) {
  if (record == null) {
    return 12;
  }
  let size = 0;
  for (let [key, value] of Object.entries(record)) {
    size += 12 + key.length;
    // number | string | null | bigint | Uint8Array
    if (value == null) {
      size += 4;
    } else if (typeof value == 'number') {
      size += 8;
    } else if (typeof value == 'bigint') {
      size += 8;
    } else if (typeof value == 'string') {
      size += value.length;
    } else if (value instanceof Uint8Array) {
      size += value.byteLength;
    }
  }
  return size;
}
