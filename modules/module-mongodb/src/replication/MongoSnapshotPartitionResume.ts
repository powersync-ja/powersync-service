import { bson } from '@powersync/service-core';
import type { MongoSnapshotPartitionPlan } from './MongoReplicationQueryProvider.js';

/**
 * Where a table snapshot continues.
 */
export interface SnapshotResumePosition {
  /**
   * Index of the partition to continue in.
   */
  partitionIndex: number;
  /**
   * Saved key whose `_id` is the last copied document in that partition, as accepted by `ChunkedSnapshotQuery`.
   */
  lastKey: Uint8Array | null;
  /**
   * Why saved progress could not be used with the current plan. The table snapshot then restarts.
   */
  discardedReason?: string;
}

/**
 * Finds where to continue a table snapshot from its saved key.
 *
 * Single-partition plans save `{ _id }`. Multi-partition plans save `{ fingerprint, partition, _id }`, so progress
 * saved under a different plan, or for a partition the plan no longer has, is discarded instead of misread.
 */
export function resolveSnapshotResumePosition(
  plan: MongoSnapshotPartitionPlan,
  savedKey: Uint8Array | null | undefined
): SnapshotResumePosition {
  if (savedKey == null) {
    return { partitionIndex: 0, lastKey: null };
  }
  const saved = bson.deserialize(savedKey, { useBigInt64: true });
  if (plan.partitions.length <= 1) {
    if (saved.fingerprint === undefined) {
      return { partitionIndex: 0, lastKey: savedKey };
    }
    return {
      partitionIndex: 0,
      lastKey: null,
      discardedReason: `progress was saved for partition plan ${JSON.stringify(saved.fingerprint)}, but the snapshot is no longer partitioned`
    };
  }
  if (saved.fingerprint !== plan.fingerprint) {
    return {
      partitionIndex: 0,
      lastKey: null,
      discardedReason:
        saved.fingerprint === undefined
          ? `progress was saved without partitions, but the snapshot uses partition plan ${JSON.stringify(plan.fingerprint)}`
          : `progress was saved for partition plan ${JSON.stringify(saved.fingerprint)}, but the snapshot uses ${JSON.stringify(plan.fingerprint)}`
    };
  }
  const partitionIndex = plan.partitions.findIndex((partition) => partition.id === saved.partition);
  if (partitionIndex < 0) {
    return {
      partitionIndex: 0,
      lastKey: null,
      discardedReason: `partition ${JSON.stringify(saved.partition)} is not in partition plan ${JSON.stringify(plan.fingerprint)}`
    };
  }
  return { partitionIndex, lastKey: savedKey };
}

/**
 * Builds the saved key for the last copied document of a partition from its serialized `{ _id }`.
 * Single-partition plans keep `{ _id }`; others add the plan fingerprint and partition ID.
 */
export function encodeSnapshotResumeKey(
  plan: MongoSnapshotPartitionPlan,
  partitionIndex: number,
  idBuffer: Uint8Array
): Uint8Array {
  if (plan.partitions.length <= 1) {
    return idBuffer;
  }
  // The key must keep the _id's exact BSON type, as the single-partition key does by storing the raw bytes. A default
  // round trip through JS values can change it, for example writing the double 1.0 back as the int32 1.
  // promoteValues: false keeps every value in its BSON wrapper (Double, Int32, Long, ...), so it is serialized again
  // unchanged.
  const { _id } = bson.deserialize(idBuffer, { promoteValues: false });
  return bson.serialize({ fingerprint: plan.fingerprint, partition: plan.partitions[partitionIndex].id, _id });
}
