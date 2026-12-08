import { mongo } from '@powersync/lib-service-mongodb';
import { Logger, ReplicationAssertionError } from '@powersync/lib-services-framework';
import { SourceTable } from '@powersync/service-core';
import { HydratedSyncConfig } from '@powersync/service-sync-rules';
import { estimateDefaultSnapshotCount } from './estimateFilteredSnapshotCount.js';
import { MongoManager } from './MongoManager.js';
import type { MongoReplicationStreamBatch, MongoReplicationStreamContext } from './MongoReplicationStreamTypes.js';

/**
 * Sync config and source namespace information used to construct a provider for a replication attempt.
 */
export interface MongoReplicationQueryProviderContext {
  /**
   * Hydrated sync config from which the provider can read its connection-specific options.
   */
  syncConfig: HydratedSyncConfig;
  /**
   * Identifies the source connection whose options and tables this provider handles.
   */
  connectionTag: string;
  /**
   * MongoDB database used to resolve table references without an explicit schema.
   */
  defaultSchema: string;
}

/**
 * One part of a table snapshot. The snapshot pages each partition in `_id` order, one partition after another.
 */
export interface MongoSnapshotPartition {
  /**
   * Stable identifier recorded in snapshot resume keys. The snapshotter treats it as opaque, but it must be unique
   * within the plan, must not contain NUL characters and must not be `__proto__`, since resume keys store it as a
   * BSON field name.
   */
  id: string;
  /**
   * Find predicate selecting this partition's documents, or null to snapshot the whole collection.
   * Filtered partitions use simple collation, combined with the `_id` continuation predicate.
   */
  filter: mongo.Filter<mongo.Document> | null;
}

/**
 * How a table snapshot is split into partitions.
 *
 * Together the partitions must match exactly the documents that streaming treats as selected. They should not
 * overlap: overlapping partitions stay correct, because the snapshot writer skips rows it already wrote, but read the
 * same documents more than once. The same sync config and source indexes must produce the same partitions, in the
 * same order and with the same IDs, while a table's snapshot is in progress.
 */
export interface MongoSnapshotPartitionPlan {
  /**
   * Identifies the partitioning, so a resumed snapshot can detect a different plan and restart the table.
   */
  fingerprint: string;
  partitions: MongoSnapshotPartition[];
}

/**
 * What a provider receives to estimate a table snapshot's size.
 */
export interface MongoSnapshotCountOptions {
  table: SourceTable;
  collection: mongo.Collection;
  /**
   * The plan the snapshot uses, as returned by `getSnapshotPartitions`.
   */
  plan: MongoSnapshotPartitionPlan;
  /**
   * Replication cancellation.
   */
  signal: AbortSignal;
  logger: Logger;
}

/**
 * Adapts snapshot selection and the stream of source changes for one replication implementation.
 * The MongoDB module owns cursor options, namespaces, BSON parsing, large-event reassembly and durable progress.
 */
export interface MongoReplicationQueryProvider {
  /**
   * Validate source capabilities before either snapshot queries or streaming cursors are opened.
   * Throw if required capabilities are unavailable. Both the stream and snapshotter may call this hook
   * on the same provider, so validation must be safe to repeat.
   */
  validateSource?(options: { connectionManager: MongoManager; isDocumentDb: boolean }): Promise<void>;

  /**
   * Call context.open() with any additional stages/pre-image options. For filtering, pass its result
   * to filterMongoReplicationStream({ batches, filter }) with a MongoReplicationFilter callback.
   * The helper preserves checkpoints, DDL, batch boundaries, buffered-change flags and safe progress,
   * counts excluded events, and closes the source iterator on failure or early exit.
   * The default provider returns the opener's batches directly.
   * Each invocation is independent and also serves snapshot barriers and resume validation; keep
   * filter state local to that invocation. Snapshot selection must agree with streaming decisions.
   */
  openChangeStream(context: MongoReplicationStreamContext): AsyncIterableIterator<MongoReplicationStreamBatch>;

  /**
   * Returns the partitions to snapshot for a physical source table. Return a single partition, for example with
   * {@link singleSnapshotPartition}, for one filtered or unfiltered query. Snapshot selection must agree with the
   * provider's streaming rules so both paths replicate the same set of documents.
   * Expressions can be supplied as { $expr: ... }. The collection handle allows checks such as listing indexes.
   */
  getSnapshotPartitions(options: {
    table: SourceTable;
    collection: mongo.Collection;
  }): Promise<MongoSnapshotPartitionPlan>;

  /**
   * Estimates how many documents a table's snapshot will copy, for progress reporting, or returns -1 when unknown.
   * It receives the plan the snapshot uses, so a provider that split the table can count it the way its partitions
   * relate, for example once across all of them. {@link estimateDefaultSnapshotCount} gives the default behaviour, a
   * sum over the partitions, and {@link estimateFilteredSnapshotCount} counts one filter with a bounded sample
   * fallback. Implementations should stop on `signal`.
   */
  estimateSnapshotCount(options: MongoSnapshotCountOptions): Promise<number>;
}

/**
 * Creates a provider shared by a replication attempt's change stream, snapshotter and source probes.
 */
export type MongoReplicationQueryProviderFactory = (
  context: MongoReplicationQueryProviderContext
) => MongoReplicationQueryProvider;

/**
 * Uses the standard MongoDB reader and snapshot selection without additional filtering or event translation.
 */
export const DEFAULT_MONGO_REPLICATION_QUERY_PROVIDER: MongoReplicationQueryProvider = {
  getSnapshotPartitions: async () => singleSnapshotPartition(null),
  estimateSnapshotCount: estimateDefaultSnapshotCount,
  openChangeStream: ({ open }) => open({})
};

/**
 * A plan that snapshots the table with one query, optionally filtered.
 */
export function singleSnapshotPartition(filter: mongo.Filter<mongo.Document> | null): MongoSnapshotPartitionPlan {
  return { fingerprint: 'single', partitions: [{ id: 'all', filter }] };
}

/**
 * Checks the parts of a plan's contract that the snapshotter relies on: at least one partition, and unique partition
 * IDs that resume keys can store as BSON field names.
 */
export function assertSnapshotPartitionPlan(plan: MongoSnapshotPartitionPlan): void {
  if (plan.partitions.length == 0) {
    throw new ReplicationAssertionError(
      `Snapshot partition plan ${JSON.stringify(plan.fingerprint)} has no partitions`
    );
  }
  const ids = new Set<string>();
  for (const { id } of plan.partitions) {
    // Assigning `__proto__` on a plain object sets its prototype instead of a key, so the resume key would drop it.
    if (id.includes('\0') || id == '__proto__' || ids.has(id)) {
      throw new ReplicationAssertionError(
        `Snapshot partition plan ${JSON.stringify(plan.fingerprint)} has a duplicate or invalid partition ID: ${JSON.stringify(id)}`
      );
    }
    ids.add(id);
  }
}

/**
 * Places provider stages after namespace selection and before optional large-event splitting.
 * This lets provider stages inspect complete events; the shared reader reassembles any resulting fragments.
 */
export function buildMongoChangeStreamPipeline(options: {
  /**
   * Shared reader options, including resume position, stream scope and requested document images.
   */
  streamOptions: mongo.ChangeStreamOptions & mongo.Document;
  /**
   * Namespace predicate restricting the stream to the selected source collections and checkpoint events.
   */
  namespaceMatch: mongo.Document;
  /**
   * Additional aggregation stages supplied by the provider, in execution order.
   */
  pipelineStages: mongo.Document[];
  /**
   * Append MongoDB's large-event split stage. Disabled for DocumentDB by the shared reader.
   */
  includeSplitLargeEvent: boolean;
}): mongo.Document[] {
  const pipeline: mongo.Document[] = [
    { $changeStream: options.streamOptions },
    { $match: options.namespaceMatch },
    ...options.pipelineStages
  ];

  if (options.includeSplitLargeEvent) {
    pipeline.push({ $changeStreamSplitLargeEvent: {} });
  }

  return pipeline;
}
