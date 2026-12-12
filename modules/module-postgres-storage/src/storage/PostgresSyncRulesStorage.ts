import * as lib_postgres from '@powersync/lib-service-postgres';
import {
  BroadcastIterable,
  BucketChecksum,
  CHECKPOINT_INVALIDATE_ALL,
  CheckpointChanges,
  CompactInitialReplicationOptions,
  CompactInitialReplicationResults,
  GetCheckpointChangesOptions,
  InternalOpId,
  internalToExternalOpId,
  LastValueSink,
  maxLsn,
  ParameterSetLimitExceededError,
  PartialChecksum,
  ReplicationCheckpoint,
  storage,
  StorageVersionConfig,
  SyncRuleState,
  utils,
  WatchWriteCheckpointOptions
} from '@powersync/service-core';
import { JSONBig } from '@powersync/service-jsonbig';
import * as sync_rules from '@powersync/service-sync-rules';
import { orNull } from '@powersync/service-types';
import { LRUCache } from 'lru-cache';
import * as timers from 'timers/promises';
import { bigint, BIGINT_MAX, hexBuffer } from '../types/codecs.js';
import { models, RequiredOperationBatchLimits } from '../types/types.js';
import { replicaIdToSubkey } from '../utils/bson.js';
import { mapOpEntry } from '../utils/bucket-data.js';

import * as framework from '@powersync/lib-services-framework';
import type { Statement } from '@powersync/service-jpgwire';
import * as t from 'ts-codec';
import { ActiveCheckpointDecoded } from '../types/models/ActiveCheckpoint.js';
import * as checkpointUtils from '../utils/checkpoints.js';
import { pick } from '../utils/ts-codec.js';
import { PostgresBucketBatch } from './batch/PostgresBucketBatch.js';
import { PostgresWriteCheckpointAPI } from './checkpoints/PostgresWriteCheckpointAPI.js';
import { PostgresCurrentDataStore } from './current-data-store.js';
import { PostgresBucketStorageFactory } from './PostgresBucketStorageFactory.js';
import { PostgresCompactor } from './PostgresCompactor.js';

export type PostgresSyncRulesStorageOptions = {
  factory: PostgresBucketStorageFactory;
  db: lib_postgres.DatabaseClient;
  replicationStream: storage.PersistedReplicationStream;
  write_checkpoint_mode?: storage.WriteCheckpointMode;
  batchLimits: RequiredOperationBatchLimits;
  checksumCacheTtlMs?: number;
};

/**
 * Number of rows deleted per batch when clearing storage for a replication stream.
 */
export const CLEAR_BATCH_LIMIT = 50_000;

/**
 * Optional index used to find changed data buckets between checkpoints:
 * CREATE INDEX CONCURRENTLY bucket_data_op_id_index ON bucket_data (group_id, op_id)
 */
export const BUCKET_DATA_OP_ID_INDEX = 'bucket_data_op_id_index';

export class PostgresSyncRulesStorage
  extends framework.BaseObserver<storage.SyncRulesBucketStorageListener>
  implements storage.SyncRulesBucketStorage
{
  [framework.DO_NOT_LOG] = true;

  public readonly replicationStreamId: number;
  public readonly replicationStream: storage.PersistedReplicationStream;
  public readonly sync_rules: storage.PersistedSyncConfigContent;
  public readonly replicationStreamName: string;
  public readonly factory: PostgresBucketStorageFactory;
  public readonly storageConfig: StorageVersionConfig;
  public readonly logger: framework.Logger;

  private sharedIterator = new BroadcastIterable((signal) => this.watchActiveCheckpoint(signal));

  protected db: lib_postgres.DatabaseClient;
  protected writeCheckpointAPI: PostgresWriteCheckpointAPI;
  private readonly currentDataStore: PostgresCurrentDataStore;

  /**
   * Canonical parsed sync config sets, keyed by defaultSchema. Entries are never evicted,
   * so each parse options value maps to exactly one parsed set for the lifetime of this
   * storage instance.
   *
   * TODO we might be able to share this in an abstract class
   */
  private readonly parsedSyncConfigSets = new Map<string, storage.ParsedSyncConfigSet>();
  private _checksumCache: storage.ChecksumCache | undefined;

  constructor(protected options: PostgresSyncRulesStorageOptions) {
    super();
    this.replicationStream = options.replicationStream;
    this.replicationStreamId = options.replicationStream.replicationStreamId;
    this.db = options.db;
    this.sync_rules = options.replicationStream.syncConfigContent[0];
    this.replicationStreamName = options.replicationStream.replicationStreamName;
    this.factory = options.factory;
    this.storageConfig = options.replicationStream.getStorageConfig();
    this.currentDataStore = new PostgresCurrentDataStore(this.storageConfig);
    this.logger = this.sync_rules.logger;

    this.writeCheckpointAPI = new PostgresWriteCheckpointAPI({
      db: this.db,
      mode: options.write_checkpoint_mode ?? storage.WriteCheckpointMode.MANAGED
    });
  }

  /**
   * Lazy-instantiated cache.
   *
   * This means the cache only allocates memory once it is used for the first time.
   */
  private get checksumCache(): storage.ChecksumCache {
    this._checksumCache ??= new storage.ChecksumCache({
      ttlMs: this.options.checksumCacheTtlMs,
      fetchChecksums: (batch) => {
        return this.getChecksumsInternal(batch);
      }
    });
    return this._checksumCache;
  }

  get writeCheckpointMode(): storage.WriteCheckpointMode {
    return this.writeCheckpointAPI.writeCheckpointMode;
  }

  getParsedSyncConfigSet(options: storage.ParseSyncConfigOptions): storage.ParsedSyncConfigSet {
    let parsed = this.parsedSyncConfigSets.get(options.defaultSchema);
    if (parsed == null) {
      parsed = this.replicationStream.parsed(options);
      this.parsedSyncConfigSets.set(options.defaultSchema, parsed);
    }
    return parsed;
  }

  getParsedSyncRules(options: storage.ParseSyncConfigOptions): sync_rules.HydratedSyncConfig {
    return this.getParsedSyncConfigSet(options).hydratedSyncConfig;
  }

  async reportError(e: any): Promise<void> {
    const message = String(e.message ?? 'Replication failure');
    await this.db.sql`
      UPDATE sync_rules
      SET
        last_fatal_error = ${{ type: 'varchar', value: message }}
      WHERE
        id = ${{ type: 'int4', value: this.replicationStreamId }};
    `.execute();
  }

  supportsIncrementalParameterCompaction(): boolean {
    return false;
  }

  async compact(options?: storage.CompactOptions): Promise<void> {
    if (options?.incrementalOnly) {
      // Not supported yet
      this.logger.info('Incremental compacting is not supported on Postgres storage yet.');
      return;
    } else if (this.replicationStream.state != SyncRuleState.ACTIVE) {
      this.logger.info(`Skipping compacting of replication stream in ${this.replicationStream.state} state.`);
      return;
    }
    let maxOpId = options?.maxOpId;
    if (maxOpId == null) {
      const checkpoint = await this.getCheckpoint();
      // Note: If there is no active checkpoint, this will be 0, in which case no compacting is performed
      maxOpId = checkpoint.checkpoint;
    }

    return new PostgresCompactor(this.db, this.replicationStreamId, {
      ...options,
      maxOpId,
      logger: this.logger
    }).compact();
  }

  async compactInitialReplication(
    _options: CompactInitialReplicationOptions
  ): Promise<CompactInitialReplicationResults> {
    // no-op - checksum cache is not implemented for Postgres yet
    return { buckets: 0 };
  }

  lastWriteCheckpoint(filters: storage.SyncStorageLastWriteCheckpointFilters): Promise<bigint | null> {
    return this.writeCheckpointAPI.lastWriteCheckpoint({
      ...filters,
      sync_rules_id: this.replicationStreamId
    });
  }

  setWriteCheckpointMode(config: storage.WriteCheckpointModeConfig): void {
    return this.writeCheckpointAPI.setWriteCheckpointMode(config);
  }

  createManagedWriteCheckpoints(
    checkpoints: storage.ManagedWriteCheckpointOptions[]
  ): Promise<storage.CreateManagedWriteCheckpointsResult> {
    return this.writeCheckpointAPI.createManagedWriteCheckpoints(checkpoints);
  }

  async getCheckpoint(): Promise<storage.ReplicationCheckpoint> {
    const checkpointRow = await this.db.sql`
      SELECT
        last_checkpoint,
        last_checkpoint_lsn
      FROM
        sync_rules
      WHERE
        id = ${{ type: 'int4', value: this.replicationStreamId }}
    `
      .decoded(pick(models.SyncRules, ['last_checkpoint', 'last_checkpoint_lsn']))
      .first();

    return new PostgresReplicationCheckpoint(
      this,
      checkpointRow?.last_checkpoint ?? 0n,
      checkpointRow?.last_checkpoint_lsn ?? null
    );
  }

  async createWriter(options: storage.CreateWriterOptions): Promise<storage.BucketStorageBatch> {
    const syncRules = await this.db.sql`
      SELECT
        last_checkpoint_lsn,
        no_checkpoint_before,
        keepalive_op,
        snapshot_lsn
      FROM
        sync_rules
      WHERE
        id = ${{ type: 'int4', value: this.replicationStreamId }}
    `
      .decoded(pick(models.SyncRules, ['last_checkpoint_lsn', 'no_checkpoint_before', 'keepalive_op', 'snapshot_lsn']))
      .first();

    const checkpoint_lsn = syncRules?.last_checkpoint_lsn ?? null;

    const writer = new PostgresBucketBatch({
      logger: options.logger ?? this.logger,
      db: this.db,
      sync_rules: this.getParsedSyncRules(options),
      replicationStreamId: this.replicationStreamId,
      replicationStreamName: this.replicationStreamName,
      last_checkpoint_lsn: checkpoint_lsn,
      keep_alive_op: syncRules?.keepalive_op,
      resumeFromLsn: maxLsn(syncRules?.snapshot_lsn, checkpoint_lsn),
      store_current_data: options.storeCurrentData,
      skip_existing_rows: options.skipExistingRows ?? false,
      batch_limits: this.options.batchLimits,
      markRecordUnavailable: options.markRecordUnavailable,
      hooks: options.hooks,
      storageConfig: this.storageConfig
    });
    this.iterateListeners((cb) => cb.batchStarted?.(writer));
    return writer;
  }

  /**
   * @deprecated Use `createWriter()` with `await using` instead.
   */
  async startBatch(
    options: storage.CreateWriterOptions,
    callback: (batch: storage.BucketStorageBatch) => Promise<void>
  ): Promise<storage.FlushedResult | null> {
    await using writer = await this.createWriter(options);
    await callback(writer);
    await writer.flush();
    return writer.last_flushed_op != null ? { flushed_op: writer.last_flushed_op } : null;
  }

  async getParameterSets(
    checkpoint: ReplicationCheckpoint,
    lookups: sync_rules.ScopedParameterLookup[],
    limit: number
  ): Promise<sync_rules.ParameterLookupRows[]> {
    const rows = await this.db.sql`
      WITH
        rows AS (
          SELECT DISTINCT
            ON (lookup, source_table, source_key) requested.index - 1 AS index,
            bucket_parameters
          FROM
            bucket_parameters,
            jsonb_array_elements(${{
        type: 'jsonb',
        value: lookups.map((l) => storage.serializeLookupBuffer(l).toString('hex'))
      }}) WITH ORDINALITY AS requested (value, index)
          WHERE
            group_id = ${{ type: 'int4', value: this.replicationStreamId }}
            AND lookup = decode((requested.value ->> 0)::text, 'hex') -- Decode the hex string to bytea
            AND id <= ${{ type: 'int8', value: checkpoint.checkpoint }}
          ORDER BY
            lookup,
            source_table,
            source_key,
            id DESC
        )
      SELECT
        index,
        bucket_parameters
      FROM
        rows
      WHERE
        bucket_parameters != '[]'
      LIMIT
        ${{ type: 'int4', value: limit + 1 }}
    `
      .decoded(parameterSetsRow)
      .rows();

    let totalRows = 0;
    const resultsByLookup = new Map<sync_rules.ScopedParameterLookup, sync_rules.SqliteJsonRow[]>();
    for (const row of rows) {
      const parameterRows = JSONBig.parse(row.bucket_parameters) as sync_rules.SqliteJsonRow[];
      const lookup = lookups[Number(row.index)];
      totalRows += parameterRows.length;

      const existingResults = resultsByLookup.get(lookup);
      if (existingResults != null) {
        existingResults.push(...parameterRows);
      } else {
        resultsByLookup.set(lookup, parameterRows);
      }
    }

    if (totalRows > limit) {
      // Note that the LIMIT in the query allows more rows than parameters (because each row stores an array of
      // parameter results). That array is very small though, and it doesn't allow fewer rows (due to the != []), so
      // the SQL limit is good enough.
      throw new ParameterSetLimitExceededError(limit);
    }

    const results: sync_rules.ParameterLookupRows[] = [];
    resultsByLookup.forEach((rows, lookup) => results.push({ lookup, rows }));
    return results;
  }

  async *getBucketDataBatch(
    checkpoint: storage.ReplicationCheckpoint,
    dataBuckets: storage.BucketDataRequest[],
    options?: storage.BucketDataBatchOptions
  ): AsyncIterable<storage.SyncBucketDataChunk> {
    if (dataBuckets.length == 0) {
      return;
    }

    // Internal naming:
    // We do a query for one "batch", which may be returend in multiple "chunks".
    // Each chunk is limited to single bucket, and is limited in length and size.
    // There are also overall batch length and size limits.
    // Each batch query batch are streamed in separate sets of rows, which may or may
    // not match up with chunks.

    const end = checkpoint.checkpoint ?? BIGINT_MAX;
    const sortedBuckets = [...dataBuckets].sort((a, b) => a.bucket.localeCompare(b.bucket));
    const startOpByBucket = new Map(dataBuckets.map((request) => [request.bucket, request.start]));

    const batchRowLimit = options?.limit ?? storage.DEFAULT_DOCUMENT_BATCH_LIMIT;
    const chunkSizeLimitBytes = options?.chunkLimitBytes ?? storage.DEFAULT_DOCUMENT_CHUNK_LIMIT_BYTES;

    let chunkSizeBytes = 0;
    let currentChunk: utils.SyncBucketData | null = null;
    let targetOp: InternalOpId | null = null;
    let batchRowCount = 0;

    const requestedBuckets = sortedBuckets
      .map((_, index) => `($${index * 2 + 4}, $${index * 2 + 5}, ${index})`)
      .join(', ');

    // Use one round trip while keeping a parameterized index range scan per bucket. Ordering the non-flattened request
    // subquery gives Postgres a presorted bucket key, allowing an incremental sort and the outer limit to stop the
    // nested loop early. The inner limit cannot exclude rows needed by the outer batch because both limits are equal.
    const query: Statement = {
      statement: `
        SELECT
          bucket_data.*
        FROM
          (
            SELECT
              *
            FROM
              (
                VALUES ${requestedBuckets}
              ) AS bucket_requests(bucket_name, start_op_id, bucket_order)
            -- Present requests in bucket order so the final sort can be incremental.
            ORDER BY
              bucket_order ASC
            -- Prevent the planner from flattening away the ordered request path.
            OFFSET
              0
          ) AS requested
          CROSS JOIN LATERAL (
            SELECT
              *
            FROM
              bucket_data
            WHERE
              group_id = $1
              AND bucket_name = requested.bucket_name
              AND op_id > requested.start_op_id
              AND op_id <= $2
            -- Keep each bucket's index range scan ordered and bounded.
            ORDER BY
              op_id ASC
            LIMIT
              $3
          ) AS bucket_data
        -- Guarantee contiguous bucket chunks while allowing the presorted bucket key to stop scans early.
        ORDER BY
          requested.bucket_order ASC,
          bucket_data.op_id ASC
        LIMIT
          $3;`,
      params: [
        { type: 'int4', value: this.replicationStreamId },
        { type: 'int8', value: end },
        { type: 'int4', value: batchRowLimit },
        ...sortedBuckets.flatMap((request) => [
          { type: 'varchar' as const, value: request.bucket },
          { type: 'int8' as const, value: request.start }
        ])
      ]
    };

    for await (const rows of this.db.streamRows(query)) {
      const decodedRows = rows.map((r) => models.BucketData.decode(r as any));

      for (const row of decodedRows) {
        const { bucket_name } = row;
        const rowSizeBytes = row.data ? row.data.length : 0;

        const sizeExceeded =
          chunkSizeBytes >= chunkSizeLimitBytes ||
          (currentChunk?.data.length && chunkSizeBytes + rowSizeBytes > chunkSizeLimitBytes) ||
          (currentChunk?.data.length ?? 0) >= batchRowLimit;

        if (currentChunk == null || currentChunk.bucket != bucket_name || sizeExceeded) {
          let start: string | undefined = undefined;
          if (currentChunk != null) {
            if (currentChunk.bucket == bucket_name) {
              currentChunk.has_more = true;
              start = currentChunk.next_after;
            }

            const yieldChunk = currentChunk;
            currentChunk = null;
            chunkSizeBytes = 0;
            yield { chunkData: yieldChunk, targetOp: targetOp };
            targetOp = null;
            if (batchRowCount >= batchRowLimit) {
              // We've yielded all the requested rows
              break;
            }
          }

          if (start == null) {
            const startOpId = startOpByBucket.get(bucket_name);
            if (startOpId == null) {
              throw new framework.ServiceAssertionError(`data for unexpected bucket: ${bucket_name}`);
            }
            start = internalToExternalOpId(startOpId);
          }
          currentChunk = {
            bucket: bucket_name,
            after: start,
            // this is updated when we yield the batch
            has_more: false,
            data: [],
            // this is updated incrementally
            next_after: start
          };
          targetOp = null;
        }

        const entry = mapOpEntry(row);

        if (row.source_table && row.source_key) {
          entry.subkey = replicaIdToSubkey(row.source_table, storage.deserializeReplicaId(row.source_key));
        }

        if (row.target_op != null) {
          // MOVE, CLEAR
          const rowTargetOp = row.target_op;
          if (targetOp == null || rowTargetOp > targetOp) {
            targetOp = rowTargetOp;
          }
        }

        currentChunk.data.push(entry);
        currentChunk.next_after = entry.op_id;

        chunkSizeBytes += rowSizeBytes;

        // Manually track the total rows yielded
        batchRowCount++;
      }
    }

    if (currentChunk != null) {
      const yieldChunk = currentChunk;
      currentChunk = null;
      // This is the final chunk in the batch.
      // There may be more data if and only if the batch we retrieved isn't complete.
      // If batchRowCount == batchRowLimit, we don't actually know whether there is more data,
      // but it is safe to return true in that case.
      yieldChunk.has_more = batchRowCount >= batchRowLimit;
      yield { chunkData: yieldChunk, targetOp: targetOp, requestHasMore: yieldChunk.has_more };
      targetOp = null;
    }
  }

  async getChecksums(
    checkpoint: storage.ReplicationCheckpoint,
    buckets: storage.BucketChecksumRequest[],
    _options?: storage.BucketChecksumOptions
  ): Promise<utils.ChecksumMap> {
    return this.checksumCache.getChecksumMap(checkpoint.checkpoint, buckets);
  }

  clearChecksumCache() {
    this.checksumCache.clear();
  }

  async terminate(options?: storage.TerminateOptions) {
    if (!options || options?.clearStorage) {
      await this.clear(options);
    }
    await this.db.sql`
      UPDATE sync_rules
      SET
        state = ${{ type: 'varchar', value: storage.SyncRuleState.TERMINATED }},
        snapshot_done = ${{ type: 'bool', value: false }}
      WHERE
        id = ${{ type: 'int4', value: this.replicationStreamId }}
    `.execute();
  }

  async getStatus(): Promise<storage.ReplicationStreamStatus> {
    const syncRulesRow = await this.db.sql`
      SELECT
        snapshot_done,
        snapshot_lsn,
        last_checkpoint_lsn,
        state
      FROM
        sync_rules
      WHERE
        id = ${{ type: 'int4', value: this.replicationStreamId }}
    `
      .decoded(pick(models.SyncRules, ['snapshot_done', 'last_checkpoint_lsn', 'snapshot_lsn']))
      .first();

    if (syncRulesRow == null) {
      throw new Error('Cannot find replication stream status');
    }

    return {
      snapshotDone: syncRulesRow.snapshot_done && syncRulesRow.last_checkpoint_lsn != null,
      resumeLsn: maxLsn(syncRulesRow.snapshot_lsn, syncRulesRow.last_checkpoint_lsn)
    };
  }

  async clear(options?: storage.ClearStorageOptions): Promise<void> {
    const signal = options?.signal;
    if (signal?.aborted) {
      throw new framework.ReplicationAbortedError('Aborted clearing data', signal.reason);
    }

    await this.db.sql`
      UPDATE sync_rules
      SET
        snapshot_done = FALSE,
        last_checkpoint_lsn = NULL,
        last_checkpoint = NULL,
        no_checkpoint_before = NULL,
        checkpoint_changes_invalid_before = nextval('op_id_sequence')
      WHERE
        id = ${{ type: 'int4', value: this.replicationStreamId }}
    `.execute();

    // Delete in batches - a single DELETE covering the entire group can run for
    // hours on large deployments, never completing once it exceeds statement or
    // socket timeouts. Each batch is its own autocommit statement, so progress
    // is durable and a retry continues where the previous attempt stopped.
    await this.clearBatched('bucket_data', signal, () => this.deleteGroupBatch('bucket_data'));
    await this.clearBatched('bucket_parameters', signal, () => this.deleteGroupBatch('bucket_parameters'));
    await this.clearBatched('current_data', signal, () =>
      this.currentDataStore.deleteGroupRowsBatch(this.db, {
        groupId: this.replicationStreamId,
        limit: CLEAR_BATCH_LIMIT
      })
    );
    await this.clearBatched('source_tables', signal, () => this.deleteGroupBatch('source_tables'));
  }

  private async clearBatched(
    label: string,
    signal: AbortSignal | undefined,
    deleteBatch: () => Promise<bigint>
  ): Promise<void> {
    while (true) {
      if (signal?.aborted) {
        throw new framework.ReplicationAbortedError('Aborted clearing data', signal.reason);
      }
      const count = await deleteBatch();
      if (count < CLEAR_BATCH_LIMIT) {
        return;
      }
      this.logger.info(`Cleared batch of ${count} ${label} rows, continuing...`);
    }
  }

  /**
   * Delete up to {@link CLEAR_BATCH_LIMIT} rows for this group from the given table,
   * returning the number of candidate rows found by the scan.
   *
   * The count is taken from the scan (`batch`) rather than the delete: with a
   * concurrent process deleting the same rows, the delete may remove fewer rows
   * than the scan found, and counting deleted rows could stop the loop while
   * rows remain.
   */
  private async deleteGroupBatch(table: 'bucket_data' | 'bucket_parameters' | 'source_tables'): Promise<bigint> {
    const [row] = await this.db.queryRows<{ count: bigint }>({
      statement: `
        WITH batch AS (
          SELECT ctid FROM ${table}
          WHERE group_id = $1
          LIMIT $2
        ),
        deleted AS (
          DELETE FROM ${table}
          WHERE ctid IN (SELECT ctid FROM batch)
          RETURNING 1
        )
        SELECT COUNT(*) AS count FROM batch
      `,
      params: [
        { type: 'int4', value: this.replicationStreamId },
        { type: 'int4', value: CLEAR_BATCH_LIMIT }
      ]
    });
    return row?.count ?? 0n;
  }

  private async getChecksumsInternal(batch: storage.FetchPartialBucketChecksum[]): Promise<storage.PartialChecksumMap> {
    if (batch.length == 0) {
      return new Map();
    }

    const rangedBatch = batch.map((b) => ({
      bucket: b.bucket,
      start: String(b.start ?? 0n),
      end: String(b.end)
    }));

    const results = await this.db.sql`
      WITH
        filter_data AS (
          SELECT
            FILTER ->> 'bucket' AS bucket_name,
            (FILTER ->> 'start')::BIGINT AS start_op_id,
            (FILTER ->> 'end')::BIGINT AS end_op_id
          FROM
            jsonb_array_elements(${{ type: 'jsonb', value: rangedBatch }}::jsonb) AS FILTER
        )
      SELECT
        b.bucket_name AS bucket,
        SUM(b.checksum) AS checksum_total,
        COUNT(*) AS total,
        MAX(
          CASE
            WHEN b.op = 'CLEAR' THEN 1
            ELSE 0
          END
        ) AS has_clear_op
      FROM
        bucket_data b
        JOIN filter_data f ON b.bucket_name = f.bucket_name
        AND b.op_id > f.start_op_id
        AND b.op_id <= f.end_op_id
      WHERE
        b.group_id = ${{ type: 'int4', value: this.replicationStreamId }}
      GROUP BY
        b.bucket_name;
    `.rows<{ bucket: string; checksum_total: bigint; total: bigint; has_clear_op: number }>();

    return new Map<string, storage.PartialOrFullChecksum>(
      results.map((doc) => {
        const checksum = Number(BigInt(doc.checksum_total) & 0xffffffffn) & 0xffffffff;

        return [
          doc.bucket,
          doc.has_clear_op == 1
            ? ({
                // full checksum
                bucket: doc.bucket,
                count: Number(doc.total),
                checksum
              } satisfies BucketChecksum)
            : ({
                bucket: doc.bucket,
                partialCount: Number(doc.total),
                partialChecksum: checksum
              } satisfies PartialChecksum)
        ];
      })
    );
  }

  async getActiveCheckpoint(): Promise<storage.ReplicationCheckpoint> {
    const activeCheckpointDocument = await checkpointUtils.getActiveCheckpointDocument({ db: this.db });
    return this.makeActiveCheckpoint(activeCheckpointDocument);
  }

  /**
   * Pending write checkpoint lookups, by LSN.
   */
  private writeCheckpointLookups = new Map<string, { user_ids: Set<string>; result: Promise<Map<string, bigint>> }>();

  /**
   * All connections receive a new checkpoint from the shared iterator at about the same time. Instead of one write
   * checkpoint query per connection, the lookups for the same LSN made until the next event loop iteration are combined
   * into a single query.
   */
  private batchedLastWriteCheckpoint(user_id: string, lsn: string | null): Promise<bigint | null> {
    const key = lsn ?? '';
    let batch = this.writeCheckpointLookups.get(key);
    if (batch == null) {
      const user_ids = new Set<string>();
      const result = new Promise<void>((resolve) => setImmediate(resolve)).then(() => {
        // Lookups from here on start a new batch.
        this.writeCheckpointLookups.delete(key);
        return this.writeCheckpointAPI.lastWriteCheckpoints({
          user_ids: [...user_ids],
          sync_rules_id: this.replicationStreamId,
          heads: lsn ? { 1: lsn } : {}
        });
      });
      batch = { user_ids, result };
      this.writeCheckpointLookups.set(key, batch);
    }
    batch.user_ids.add(user_id);
    return batch.result.then((checkpoints) => checkpoints.get(user_id) ?? null);
  }

  async *watchCheckpointChanges(options: WatchWriteCheckpointOptions): AsyncIterable<storage.StorageCheckpointUpdate> {
    let lastCheckpoint: storage.ReplicationCheckpoint | null = null;
    let lastWriteCheckpoint: bigint | null = null;

    const { signal, user_id } = options;

    const iter = this.sharedIterator[Symbol.asyncIterator](signal);
    for await (const cp of iter) {
      const { checkpoint, lsn } = cp;

      // lsn changes are not important by itself.
      // What is important is:
      // 1. checkpoint (op_id) changes.
      // 2. write checkpoint changes for the specific user
      const currentWriteCheckpoint = await this.batchedLastWriteCheckpoint(user_id, lsn);

      if (currentWriteCheckpoint == lastWriteCheckpoint && checkpoint == lastCheckpoint?.checkpoint) {
        // No change - wait for next one
        // In some cases, many LSNs may be produced in a short time.
        // Add a delay to throttle the write checkpoint lookup a bit.
        await timers.setTimeout(20 + 10 * Math.random());
        continue;
      }

      let update: CheckpointChanges;
      if (lastCheckpoint == null || checkpoint < lastCheckpoint.checkpoint) {
        update = CHECKPOINT_INVALIDATE_ALL;
      } else {
        update = await this.getCheckpointChanges({ lastCheckpoint, nextCheckpoint: cp });
      }

      lastWriteCheckpoint = currentWriteCheckpoint;
      lastCheckpoint = cp;

      yield {
        base: cp,
        writeCheckpoint: currentWriteCheckpoint,
        update
      };
    }
  }

  protected async *watchActiveCheckpoint(signal: AbortSignal): AsyncIterable<storage.ReplicationCheckpoint> {
    const sink = new LastValueSink<string | null>(null);

    // Listen for changes before reading the initial doc
    const disposeListener = this.db.registerListener({
      notificationEvent: (event) => {
        switch (event.type) {
          case 'notification':
            sink.write(event.notification.payload);
            break;
          case 'channels-registered':
            // Add a null value to the stream, indicating the loop should query the value.
            sink.write(null);
            break;
          case 'connection-error':
            // End the watcher after reconnect attempts are exhausted. Consumers will
            // retry the watcher, which registers a new listener and pokes the slot.
            sink.error(event.error);
            break;
        }
      }
    });

    try {
      const initialCheckpointDocument = requireActiveCheckpointDocument(
        await checkpointUtils.getActiveCheckpointDocument({ db: this.db })
      );
      const initialCheckpoint = this.makeActiveCheckpoint(initialCheckpointDocument);
      let lastOp = initialCheckpoint;

      yield initialCheckpoint;

      for await (const payload of sink.withSignal(signal)) {
        if (signal.aborted) {
          return;
        }

        let baseActiveCheckpoint: ActiveCheckpointDecoded | null = null;
        if (payload == null) {
          // Reconnected (or manually triggered) - re-query the current checkpoint.
          // Unlike the initial read, a missing document here (e.g. sync rules being
          // replaced) must not abort the stream: keep waiting for the next notification.
          baseActiveCheckpoint = await checkpointUtils.getActiveCheckpointDocument({ db: this.db });
          if (baseActiveCheckpoint == null) {
            continue;
          }
        } else {
          let notification: models.ActiveCheckpointNotificationDecoded;
          try {
            notification = models.ActiveCheckpointNotification.decode(payload);
          } catch (error) {
            // A malformed payload must not abort the shared stream for every
            // subscriber. Skip it and wait for the next notification.
            this.logger.warn('Failed to decode active checkpoint notification, ignoring', error);
            continue;
          }
          if (notification.active_checkpoint == null) {
            continue;
          }
          baseActiveCheckpoint = notification.active_checkpoint;
        }

        if (baseActiveCheckpoint.id != initialCheckpointDocument.id) {
          // Active replication stream changed - abort and restart the stream
          break;
        }

        const activeCheckpoint = this.makeActiveCheckpoint(baseActiveCheckpoint);

        const checkpointAdvanced = activeCheckpoint.checkpoint > lastOp.checkpoint;
        const checkpointRegressed = activeCheckpoint.checkpoint < lastOp.checkpoint;
        const lsnAdvanced =
          lastOp.lsn == null
            ? activeCheckpoint.lsn != null
            : activeCheckpoint.lsn != null && activeCheckpoint.lsn > lastOp.lsn;
        const lsnRegressed = lastOp.lsn != null && (activeCheckpoint.lsn == null || activeCheckpoint.lsn < lastOp.lsn);

        // Notifications buffered before a query or reconnect may be stale. Neither
        // coordinate may regress, but only one needs to advance: an empty checkpoint
        // updates the LSN while keeping the operation checkpoint unchanged.
        if (!checkpointRegressed && !lsnRegressed && (checkpointAdvanced || lsnAdvanced)) {
          lastOp = activeCheckpoint;
          yield activeCheckpoint;
        }
      }
    } finally {
      disposeListener();
    }
  }

  /**
   * Shared between all connections: every connection waking up on the same checkpoint asks for the same pair.
   */
  private checkpointChangesCache = new LRUCache<string, CheckpointChanges, { options: GetCheckpointChangesOptions }>({
    max: 50,
    maxSize: 12 * 1024 * 1024,
    // When we have more fetches than the cache size, complete the fetches instead
    // of failing with Error('evicted').
    ignoreFetchAbort: true,
    sizeCalculation: (value: CheckpointChanges) => {
      const paramSize = [...value.updatedParameterLookups].reduce<number>((a, b) => a + b.length, 0);
      const bucketSize = [...value.updatedDataBuckets].reduce<number>((a, b) => a + b.length, 0);
      return 100 + paramSize + bucketSize;
    },
    fetchMethod: async (_key, _staleValue, options) => {
      return this.getCheckpointChangesInternal(options.context.options);
    }
  });

  async getCheckpointChanges(options: GetCheckpointChangesOptions): Promise<CheckpointChanges> {
    const { lastCheckpoint, nextCheckpoint } = options;
    if (nextCheckpoint.checkpoint < lastCheckpoint.checkpoint) {
      return CHECKPOINT_INVALIDATE_ALL;
    }
    const key = `${lastCheckpoint.checkpoint}__${nextCheckpoint.checkpoint}`;
    const result = await this.checkpointChangesCache.fetch(key, { context: { options } });
    return result!;
  }

  private async getCheckpointChangesInternal(options: GetCheckpointChangesOptions): Promise<CheckpointChanges> {
    if (await this.clearedSince(options.lastCheckpoint)) {
      return CHECKPOINT_INVALIDATE_ALL;
    }
    return {
      ...(await this.getDataBucketChanges(options)),
      ...(await this.getParameterBucketChanges(options))
    };
  }

  /**
   * Whether the storage was cleared (and possibly re-snapshotted) since the given checkpoint.
   *
   * Unlike MongoDB storage, op_id_sequence is not reset by clear(), so the next checkpoint does not go backwards. The
   * range queries would then only see the recreated rows, and lookups or buckets that disappeared would never be
   * reported. clear() stores a fence in checkpoint_changes_invalid_before: the next value of op_id_sequence, which is
   * above every checkpoint made before the clear and below every op_id written after it. Changes cannot be derived
   * for a checkpoint below the fence.
   */
  private async clearedSince(lastCheckpoint: storage.ReplicationCheckpoint): Promise<boolean> {
    const row = await this.db.sql`
      SELECT
        checkpoint_changes_invalid_before AS fence
      FROM
        sync_rules
      WHERE
        id = ${{ type: 'int4', value: this.replicationStreamId }}
    `
      .decoded(t.object({ fence: orNull(bigint) }))
      .first();
    return row?.fence != null && lastCheckpoint.checkpoint < row.fence;
  }

  private opIdIndexCheckedAt = 0;
  private opIdIndexReady = false;
  private opIdIndexWarned = false;

  /**
   * Data bucket changes need an index on bucket_data (group_id, op_id). The migration only creates it while
   * bucket_data is small, because it cannot build it concurrently. Without it, all data buckets are invalidated as
   * before, and a warning asks to create it manually. Checked again every minute, so a manually created index is
   * used without a restart.
   */
  private async hasOpIdIndex(): Promise<boolean> {
    const now = Date.now();
    if (now - this.opIdIndexCheckedAt > 60_000) {
      this.opIdIndexCheckedAt = now;
      const row = await this.db.sql`
        SELECT
          i.indisvalid AS valid
        FROM
          pg_index i
        WHERE
          i.indexrelid = to_regclass(${{ type: 'varchar', value: BUCKET_DATA_OP_ID_INDEX }})
      `
        .decoded(t.object({ valid: t.boolean }))
        .first();
      this.opIdIndexReady = row?.valid === true;
      if (!this.opIdIndexReady && !this.opIdIndexWarned) {
        this.opIdIndexWarned = true;
        this.logger.warn(
          `Index ${BUCKET_DATA_OP_ID_INDEX} is missing, so every checkpoint re-checks all data buckets of connected clients. ` +
            `Create it in the storage schema with: CREATE INDEX CONCURRENTLY ${BUCKET_DATA_OP_ID_INDEX} ON bucket_data (group_id, op_id)`
        );
      }
    }
    return this.opIdIndexReady;
  }

  /**
   * Data buckets with operations after lastCheckpoint.
   *
   * There is deliberately no upper bound at nextCheckpoint, like MongoDB storage (last_op > lastCheckpoint).
   * Compaction turns operations into MOVE in place, or replaces them with a CLEAR at the highest removed op_id. A
   * compaction that runs while the changes are computed can therefore remove an operation in
   * (lastCheckpoint, nextCheckpoint], but it always leaves an op_id at least as high in the same bucket. Buckets
   * written after nextCheckpoint are reported too, which only means they are checked again.
   */
  private async getDataBucketChanges(
    options: GetCheckpointChangesOptions
  ): Promise<Pick<CheckpointChanges, 'updatedDataBuckets' | 'invalidateDataBuckets'>> {
    if (!(await this.hasOpIdIndex())) {
      return { invalidateDataBuckets: true, updatedDataBuckets: new Set<string>() };
    }
    // Bounds the rows read for a connection that skipped many checkpoints.
    const limit = 10_000;
    const rows = await this.db.sql`
      SELECT
        bucket_name
      FROM
        bucket_data
      WHERE
        group_id = ${{ type: 'int4', value: this.replicationStreamId }}
        AND op_id > ${{ type: 'int8', value: options.lastCheckpoint.checkpoint }}
      ORDER BY
        op_id
      LIMIT
        ${{ type: 'int4', value: limit + 1 }}
    `.rows<{ bucket_name: string }>();

    if (rows.length > limit) {
      return { invalidateDataBuckets: true, updatedDataBuckets: new Set<string>() };
    }
    return { invalidateDataBuckets: false, updatedDataBuckets: new Set(rows.map((r) => r.bucket_name)) };
  }

  /**
   * Parameter lookups changed between the two checkpoints.
   *
   * bucket_parameters ids come from op_id_sequence, like bucket_data op_ids. Every row with an id up to a
   * checkpoint is committed before the checkpoint is persisted (getParameterSets relies on the same property),
   * so the rows in (lastCheckpoint, nextCheckpoint] are exactly the lookups written in between. REMOVE entries
   * ('[]') get a new id as well.
   *
   * This depends on parameter rows never being deleted within that range. Postgres storage does not compact
   * bucket_parameters yet; once it does, it needs an invalidation fence like MongoDB storage
   * (parameterChangesInvalidBefore).
   */
  private async getParameterBucketChanges(
    options: GetCheckpointChangesOptions
  ): Promise<Pick<CheckpointChanges, 'updatedParameterLookups' | 'invalidateParameterBuckets'>> {
    const limit = 1000;
    const rows = await this.db.sql`
      SELECT DISTINCT
        lookup
      FROM
        bucket_parameters
      WHERE
        group_id = ${{ type: 'int4', value: this.replicationStreamId }}
        AND id > ${{ type: 'int8', value: options.lastCheckpoint.checkpoint }}
        AND id <= ${{ type: 'int8', value: options.nextCheckpoint.checkpoint }}
      LIMIT
        ${{ type: 'int4', value: limit + 1 }}
    `
      .decoded(changedLookupRow)
      .rows();

    if (rows.length > limit) {
      return {
        invalidateParameterBuckets: true,
        updatedParameterLookups: new Set<string>()
      };
    }

    return {
      invalidateParameterBuckets: false,
      updatedParameterLookups: new Set<string>(
        rows.map((row) => JSONBig.stringify(storage.deserializeBson(row.lookup).l))
      )
    };
  }

  private makeActiveCheckpoint(row: models.ActiveCheckpointDecoded | null) {
    return new PostgresReplicationCheckpoint(this, row?.last_checkpoint ?? 0n, row?.last_checkpoint_lsn ?? null);
  }
}

class PostgresReplicationCheckpoint implements storage.ReplicationCheckpoint {
  constructor(
    private storage: PostgresSyncRulesStorage,
    public readonly checkpoint: utils.InternalOpId,
    public readonly lsn: string | null
  ) {}

  getParameterSets(
    lookups: sync_rules.ScopedParameterLookup[],
    limit: number
  ): Promise<sync_rules.ParameterLookupRows[]> {
    return this.storage.getParameterSets(this, lookups, limit);
  }
}

const changedLookupRow = t.object({
  lookup: hexBuffer
});

const parameterSetsRow = t.object({
  index: bigint,
  bucket_parameters: t.string
});

function requireActiveCheckpointDocument(doc: models.ActiveCheckpointDecoded | null): models.ActiveCheckpointDecoded {
  if (doc == null) {
    // Used for the initial checkpoint read only: with no active replication stream
    // at stream start, fail fast so clients disconnect and retry later. Mid-stream
    // reconnects tolerate a transiently missing document instead of aborting.
    throw new framework.ServiceError(framework.ErrorCode.PSYNC_S2302, 'No active replication stream available');
  }

  return doc;
}
