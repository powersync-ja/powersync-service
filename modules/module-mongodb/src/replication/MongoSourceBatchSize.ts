import type { storage } from '@powersync/service-core';

/** Aim for two storage input blocks per source fetch, independently of publication slots. */
export function getMongoSourceBatchSize(
  bucketStorage: Pick<storage.SyncRulesBucketStorage, 'replicationInputBatchSize'>,
  overrideRows?: number
): number {
  if (overrideRows != null) {
    // Preserve explicit test/benchmark row counts.
    return overrideRows;
  }
  const inputRows = bucketStorage.replicationInputBatchSize;
  if (inputRows == null) {
    // Keep the historical source sizing for storage providers without input hints.
    return 6_000;
  }
  return 2 * inputRows;
}
