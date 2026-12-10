import { MetricsEngine } from '../metrics/MetricsEngine.js';

import { ServiceAssertionError } from '@powersync/lib-services-framework';
import { APIMetric } from '@powersync/service-types';
import { SyncBucketData } from '../util/protocol-types.js';

/**
 * Record sync stats per request stream.
 */
export class RequestTracker {
  operationsSynced = 0;
  /** Original JSON/BSON protocol size before data-level or transport compression. */
  dataSyncedBytes = 0;
  /** Output bytes after data-level compression and, when enabled, transport compression. */
  dataSentBytes = 0;
  operationCounts: OperationCounts = { put: 0, remove: 0, move: 0, clear: 0 };
  largeBuckets: Record<string, number> = {};

  private encoding: string | undefined = undefined;
  private lastCheckpointLogOperationsSynced = 0;
  private lastCheckpointLogDataSyncedBytes = 0;
  // Negative corrections must offset future bytes: OpenTelemetry counters cannot be decremented.
  private pendingDataSyncedBytesDiff = 0;

  constructor(private metrics: MetricsEngine) {
    this.metrics = metrics;
  }

  addOperationsSynced(operations: OperationsSentStats) {
    this.operationsSynced += operations.total;
    this.operationCounts.put += operations.operations.put;
    this.operationCounts.remove += operations.operations.remove;
    this.operationCounts.move += operations.operations.move;
    this.operationCounts.clear += operations.operations.clear;
    if (operations.total > 100 || operations.bucket in this.largeBuckets) {
      this.largeBuckets[operations.bucket] = (this.largeBuckets[operations.bucket] ?? 0) + operations.total;
    }

    this.metrics.getCounter(APIMetric.OPERATIONS_SYNCED).add(operations.total);
  }

  setCompressed(encoding: string) {
    this.encoding = encoding;
  }

  /**
   * Adjusts synced volume for data transformations without changing sent bytes. Positive differences
   * are recorded immediately; negative differences offset subsequent byte additions so metric
   * increments remain nonnegative. Report immediately before yielding the transformed output.
   */
  addDataSyncedBytesDiff(diff: number) {
    if (diff < 0) {
      this.pendingDataSyncedBytesDiff += diff;
    } else {
      this.addDataSyncedBytes(diff);
    }
  }

  private addDataSyncedBytes(bytes: number) {
    const adjustedBytes = bytes + this.pendingDataSyncedBytesDiff;
    this.pendingDataSyncedBytesDiff = Math.min(0, adjustedBytes);
    const syncedBytes = Math.max(0, adjustedBytes);
    this.dataSyncedBytes += syncedBytes;
    this.metrics.getCounter(APIMetric.DATA_SYNCED_BYTES).add(syncedBytes);
  }

  /** Records serialized output. Transformer corrections affect synced volume, never actual sent bytes. */
  addPlaintextDataSynced(bytes: number) {
    this.addDataSyncedBytes(bytes);

    if (this.encoding == null) {
      // This avoids having to create a separate stream just to track this
      this.dataSentBytes += bytes;
      this.metrics.getCounter(APIMetric.DATA_SENT_BYTES).add(bytes);
    }
  }

  /** Records actual transport-compressed output, for data_sent_bytes only. */
  addCompressedDataSent(bytes: number) {
    if (this.encoding == null) {
      throw new ServiceAssertionError('No compression encoding set');
    }
    this.dataSentBytes += bytes;
    this.metrics.getCounter(APIMetric.DATA_SENT_BYTES).add(bytes);
  }

  getLogMeta() {
    return {
      operations_synced: this.operationsSynced,
      data_synced_bytes: this.dataSyncedBytes,
      data_sent_bytes: this.dataSentBytes,
      operation_counts: this.operationCounts,
      large_buckets: this.largeBuckets,
      encoding: this.encoding
    };
  }

  getIncrementalCheckpointStats(): CheckpointLogStats {
    const operationsSynced = this.operationsSynced - this.lastCheckpointLogOperationsSynced;
    const dataSyncedBytes = this.dataSyncedBytes - this.lastCheckpointLogDataSyncedBytes;

    this.lastCheckpointLogOperationsSynced = this.operationsSynced;
    this.lastCheckpointLogDataSyncedBytes = this.dataSyncedBytes;

    return {
      operations_synced: operationsSynced,
      data_synced_bytes: dataSyncedBytes
    };
  }
}

export interface OperationCounts {
  put: number;
  remove: number;
  move: number;
  clear: number;
}

export interface OperationsSentStats {
  bucket: string;
  operations: OperationCounts;
  total: number;
}

export interface CheckpointLogStats {
  operations_synced: number;
  data_synced_bytes: number;
}

export function statsForBatch(batch: SyncBucketData): OperationsSentStats {
  let put = 0;
  let remove = 0;
  let move = 0;
  let clear = 0;

  for (const entry of batch.data) {
    switch (entry.op) {
      case 'PUT':
        put++;
        break;
      case 'REMOVE':
        remove++;
        break;
      case 'MOVE':
        move++;
        break;
      case 'CLEAR':
        clear++;
        break;
    }
  }

  return {
    bucket: batch.bucket,
    operations: {
      put,
      remove,
      move,
      clear
    },
    total: put + remove + move + clear
  };
}
