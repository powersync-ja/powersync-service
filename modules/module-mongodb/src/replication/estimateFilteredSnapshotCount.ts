import type { mongo } from '@powersync/lib-service-mongodb';
import type { Logger } from '@powersync/lib-services-framework';
import { performance } from 'node:perf_hooks';
import type { MongoSnapshotCountOptions } from './MongoReplicationQueryProvider.js';

const COUNT_TIMEOUT_MS = 10_000;
/**
 * Keep below 5% for MongoDB's random-cursor optimization on large collections.
 * https://www.mongodb.com/docs/manual/reference/operator/aggregation/sample/
 */
const SAMPLE_FRACTION = 0.01;
const MAX_SAMPLE_SIZE = 10_000;
/**
 * Time after which the default estimate stops counting further partitions, matching the count and sample budgets of
 * one filtered estimate. Counts run before copying and again after restarts, so many partitions must not delay
 * snapshots.
 */
const DEFAULT_COUNT_BUDGET_MS = 2 * COUNT_TIMEOUT_MS;

interface SampleCounts {
  sampled: { count: number }[];
  matches: { count: number }[];
}

/**
 * Try an exact filtered count, then estimate selectivity from a bounded sample.
 * Each attempt has a separate 10-second budget. Failures leave progress unknown (-1).
 */
export async function estimateFilteredSnapshotCount(options: {
  collection: mongo.Collection;
  filter: mongo.Filter<mongo.Document>;
  signal: AbortSignal;
  logger: Logger;
}): Promise<number> {
  const { collection, filter, signal, logger } = options;
  signal.throwIfAborted();
  try {
    return await collection.countDocuments(filter, {
      collation: { locale: 'simple' },
      readConcern: 'majority',
      maxTimeMS: COUNT_TIMEOUT_MS,
      signal
    });
  } catch (error) {
    signal.throwIfAborted();
    logger.debug(`Filtered snapshot count unavailable for ${collection.namespace}; trying a sample strategy`, error);
  }

  const sampleStartedAt = performance.now();
  try {
    const metadataOptions: mongo.EstimatedDocumentCountOptions & {
      // The signal is propagated, but missing from the type definition.
      signal?: AbortSignal;
    } = {
      maxTimeMS: COUNT_TIMEOUT_MS,
      signal
    };
    const totalCount = await collection.estimatedDocumentCount(metadataOptions);
    signal.throwIfAborted();
    if (totalCount <= 0) {
      // Metadata alone cannot establish that a filtered result is empty after the count failed.
      return -1;
    }
    const remainingTimeMS = Math.floor(COUNT_TIMEOUT_MS - (performance.now() - sampleStartedAt));
    if (remainingTimeMS <= 0) {
      return -1;
    }
    // Keep $sample first and below 5% for MongoDB's random-cursor optimization on large collections.
    // https://www.mongodb.com/docs/manual/reference/operator/aggregation/sample/
    const sampleSize = Math.min(MAX_SAMPLE_SIZE, Math.max(1, Math.floor(totalCount * SAMPLE_FRACTION)));
    const cursor = collection.aggregate<SampleCounts>(
      [
        { $sample: { size: sampleSize } },
        {
          $facet: {
            sampled: [{ $count: 'count' }],
            matches: [{ $match: filter }, { $count: 'count' }]
          }
        }
      ],
      {
        collation: { locale: 'simple' },
        readConcern: 'majority',
        maxTimeMS: remainingTimeMS,
        signal,
        allowDiskUse: false
      }
    );
    try {
      const sample = await cursor.next();
      const sampledCount = sample?.sampled[0]?.count ?? 0;
      const matchedCount = sample?.matches[0]?.count ?? 0;
      if (sampledCount == 0 || matchedCount == 0) {
        // A rare predicate can miss the whole sample; that does not establish an empty result.
        return -1;
      }
      return Math.round((matchedCount / sampledCount) * totalCount);
    } finally {
      await cursor.close();
    }
  } catch (error) {
    signal.throwIfAborted();
    logger.debug(`Filtered snapshot sample unavailable for ${collection.namespace}; total remains unknown`, error);
    return -1;
  }
}

/**
 * The default snapshot size estimate: the sum of each partition's estimate, which is the collection's estimated count
 * for an unfiltered partition and {@link estimateFilteredSnapshotCount} for a filtered one. The total is unknown (-1)
 * once any partition's estimate is, or when the partitions take longer than one filtered estimate's budget. A provider
 * that knows how its partitions relate can count them more cheaply, for example once across all of them.
 */
export async function estimateDefaultSnapshotCount(options: MongoSnapshotCountOptions): Promise<number> {
  const { collection, plan, signal, logger } = options;
  const deadline = performance.now() + DEFAULT_COUNT_BUDGET_MS;
  let total = 0;
  for (const { filter } of plan.partitions) {
    if (performance.now() > deadline) {
      logger.debug(`Snapshot count for ${collection.namespace} ran out of time; total remains unknown`);
      return -1;
    }
    const count =
      filter == null
        ? await collection.estimatedDocumentCount()
        : await estimateFilteredSnapshotCount({ collection, filter, signal, logger });
    if (count < 0) {
      return -1;
    }
    total += count;
  }
  return total;
}
