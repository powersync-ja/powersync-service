import { ReplicationAssertionError } from '@powersync/lib-services-framework';
import { bson } from '@powersync/service-core';
import { z } from 'zod';
import type { MongoSnapshotPartitionPlan } from './MongoReplicationQueryProvider.js';

/**
 * Progress of one started partition: finished, or the serialized `{ _id }` of its last copied document, as accepted by
 * `ChunkedSnapshotQuery`.
 */
export type SnapshotPartitionProgress = { done: true } | { lastKey: Uint8Array };

/**
 * Where a table snapshot continues.
 */
export interface SnapshotResumeState {
  /**
   * Progress by partition ID. Partitions without an entry have not started.
   */
  progress: Map<string, SnapshotPartitionProgress>;
  /**
   * Why saved progress could not be used with the current plan. The table snapshot then restarts.
   */
  discardedReason?: string;
}

/**
 * Saved progress of one partition: either the `_id` of its last copied document, or `done`.
 *
 * This uses zod rather than ts-codec, which the rest of the module uses: ts-codec objects drop unknown fields and its
 * unions take the first branch that decodes, so an entry with both fields would silently read as one of them. Strict
 * zod objects in a union accept exactly one shape. `_id` may be `null`, which MongoDB allows, but not missing.
 */
const PartitionProgress = z.union([
  z.strictObject({ _id: z.unknown().refine((id) => id !== undefined) }),
  z.strictObject({ done: z.literal(true) })
]);

/**
 * Saved progress of a multi-partition snapshot.
 *
 * `partitions` maps the ID of every started partition to its progress; partitions without an entry have not started.
 * Progress doesn't depend on partition order, so the same shape works whether partitions are copied one at a time, as
 * now, or concurrently.
 *
 * There is deliberately no top-level `_id`: a service version that predates partitions reads `lastKey._id`, and
 * without it pages the whole table again instead of resuming after one partition's `_id`.
 */
const PartitionedResumeKey = z.strictObject({
  fingerprint: z.string(),
  partitions: z.record(z.string(), PartitionProgress)
});
type PartitionedResumeKey = z.infer<typeof PartitionedResumeKey>;

/**
 * Finds where to continue a table snapshot from its saved key.
 *
 * Single-partition plans save `{ _id }`, the format used before partitions. Multi-partition plans save a
 * `PartitionedResumeKey`. Progress saved under a different plan, or that doesn't match the plan's partitions, is
 * discarded instead of misread.
 */
export function resolveSnapshotResumeState(
  plan: MongoSnapshotPartitionPlan,
  savedKey: Uint8Array | null | undefined
): SnapshotResumeState {
  if (savedKey == null) {
    return { progress: new Map() };
  }
  const restart = (discardedReason: string): SnapshotResumeState => ({ progress: new Map(), discardedReason });
  const saved = bson.deserialize(savedKey, { useBigInt64: true });
  const isIdKey = Object.keys(saved).length == 1 && '_id' in saved;
  if (plan.partitions.length == 1) {
    return isIdKey
      ? { progress: new Map([[plan.partitions[0].id, { lastKey: savedKey }]]) }
      : restart('progress was saved for a partitioned snapshot, but the snapshot is no longer partitioned');
  }
  if (isIdKey) {
    return restart(
      `progress was saved without partitions, but the snapshot uses partition plan ${JSON.stringify(plan.fingerprint)}`
    );
  }

  const parsed = PartitionedResumeKey.safeParse(saved);
  if (!parsed.success) {
    return restart('saved partition progress has an unsupported shape');
  }
  const key = parsed.data;
  if (key.fingerprint !== plan.fingerprint) {
    return restart(
      `progress was saved for partition plan ${JSON.stringify(key.fingerprint)}, but the snapshot uses ${JSON.stringify(plan.fingerprint)}`
    );
  }
  const ids = new Set(plan.partitions.map((partition) => partition.id));
  // Re-read the _id values without promoting them, so resumed keys keep their exact BSON types.
  const exact = bson.deserialize(savedKey, { promoteValues: false }).partitions;
  const progress = new Map<string, SnapshotPartitionProgress>();
  for (const [id, entry] of Object.entries(key.partitions)) {
    if (!ids.has(id)) {
      return restart(
        `saved progress names partition ${JSON.stringify(id)}, which partition plan ${JSON.stringify(key.fingerprint)} does not have`
      );
    }
    progress.set(id, 'done' in entry ? { done: true } : { lastKey: bson.serialize({ _id: exact[id]._id }) });
  }
  return { progress };
}

/**
 * Builds the saved key from the progress of every started partition. Single-partition plans keep the `{ _id }` of the
 * last copied document; others save a `PartitionedResumeKey`.
 */
export function encodeSnapshotResumeKey(
  plan: MongoSnapshotPartitionPlan,
  progress: ReadonlyMap<string, SnapshotPartitionProgress>
): Uint8Array {
  if (plan.partitions.length == 1) {
    const only = progress.get(plan.partitions[0].id);
    if (only == null || !('lastKey' in only)) {
      throw new ReplicationAssertionError('A single-partition snapshot saves progress only after copying a page');
    }
    return only.lastKey;
  }
  const partitions: PartitionedResumeKey['partitions'] = {};
  for (const [id, entry] of progress) {
    // The key must keep each _id's exact BSON type, as the single-partition key does by storing the raw bytes. A
    // default round trip through JS values can change it, for example writing the double 1.0 back as the int32 1.
    // promoteValues: false keeps every value in its BSON wrapper (Double, Int32, Long, ...), so it is serialized
    // again unchanged.
    partitions[id] =
      'lastKey' in entry ? { _id: bson.deserialize(entry.lastKey, { promoteValues: false })._id } : { done: true };
  }
  const key: PartitionedResumeKey = { fingerprint: plan.fingerprint, partitions };
  return bson.serialize(key);
}
