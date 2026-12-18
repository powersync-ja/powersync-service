import * as lib_postgres from '@powersync/lib-service-postgres';
import {
  BaseObserver,
  container,
  ErrorCode,
  errors,
  Logger,
  ReplicationAssertionError,
  ServiceAssertionError,
  ServiceError
} from '@powersync/lib-services-framework';
import {
  BucketStorageMarkRecordUnavailable,
  CheckpointResult,
  ColumnDescriptor,
  deserializeReplicaId,
  InternalOpId,
  mergeTableProgress,
  storage,
  utils
} from '@powersync/service-core';
import * as sync_rules from '@powersync/service-sync-rules';
import { orNull } from '@powersync/service-types';
import * as timers from 'timers/promises';
import * as t from 'ts-codec';
import * as uuid from 'uuid';
import { bigint } from '../../types/codecs.js';
import { CurrentBucket, V3CurrentDataDecoded } from '../../types/models/CurrentData.js';
import { SourceTableDecoded, StoredRelationId } from '../../types/models/SourceTable.js';
import { models, RequiredOperationBatchLimits } from '../../types/types.js';
import { NOTIFICATION_CHANNEL } from '../../utils/db.js';
import { pick } from '../../utils/ts-codec.js';
import { batchCreateCustomWriteCheckpoints } from '../checkpoints/PostgresWriteCheckpointAPI.js';
import { PostgresCurrentDataStore } from '../current-data-store.js';
import { postgresTableId } from '../table-id.js';
import { cacheKey, encodedCacheKey, OperationBatch, RecordOperation } from './OperationBatch.js';
import { PostgresPersistedBatch } from './PostgresPersistedBatch.js';

export interface PostgresBucketBatchOptions {
  logger: Logger;
  db: lib_postgres.DatabaseClient;
  sync_rules: sync_rules.HydratedSyncConfig;
  replicationStreamId: number;
  replicationStreamName: string;
  last_checkpoint_lsn: string | null;
  store_current_data: boolean;
  keep_alive_op?: InternalOpId | null;
  resumeFromLsn: string | null;
  /**
   * Set to true for initial replication.
   */
  skip_existing_rows: boolean;
  batch_limits: RequiredOperationBatchLimits;

  markRecordUnavailable: BucketStorageMarkRecordUnavailable | undefined;
  hooks: storage.StorageHooks | undefined;
  storageConfig: storage.StorageVersionConfig;
}

/**
 * Intermediate type which helps for only watching the active replication stream
 * via the Postgres NOTIFY protocol.
 */
const StatefulCheckpoint = models.ActiveCheckpoint.and(t.object({ state: t.Enum(storage.SyncRuleState) }));

const CheckpointWithStatus = StatefulCheckpoint.and(
  t.object({
    snapshot_done: t.boolean,
    no_checkpoint_before: orNull(t.string),
    can_checkpoint: t.boolean,
    keepalive_op: orNull(bigint),
    new_last_checkpoint: orNull(bigint),
    created_checkpoint: t.boolean
  })
);
type CheckpointWithStatusDecoded = t.Decoded<typeof CheckpointWithStatus>;

/**
 * 15MB. Currently matches MongoDB.
 * This could be increased in future.
 */
const MAX_ROW_SIZE = 15 * 1024 * 1024;

export class PostgresBucketBatch
  extends BaseObserver<storage.BucketBatchStorageListener>
  implements storage.BucketStorageBatch
{
  private logger: Logger;

  public last_flushed_op: InternalOpId | null = null;

  public resumeFromLsn: string | null;
  public readonly skipExistingRows: boolean;

  protected db: lib_postgres.DatabaseClient;
  protected group_id: number;
  protected last_checkpoint_lsn: string | null;

  protected persisted_op: InternalOpId | null;

  protected write_checkpoint_batch: storage.CustomWriteCheckpointOptions[];
  protected readonly sync_rules: sync_rules.HydratedSyncConfig;
  protected batch: OperationBatch | null;
  private lastWaitingLogThrottled = 0;
  private markRecordUnavailable: BucketStorageMarkRecordUnavailable | undefined;
  private hooks: storage.StorageHooks | undefined;
  private needsActivation = true;
  private clearedError = false;
  private readonly storageConfig: storage.StorageVersionConfig;
  private readonly currentDataStore: PostgresCurrentDataStore;

  constructor(protected options: PostgresBucketBatchOptions) {
    super();
    this.logger = options.logger;
    this.db = options.db;
    this.group_id = options.replicationStreamId;
    this.last_checkpoint_lsn = options.last_checkpoint_lsn;
    this.resumeFromLsn = options.resumeFromLsn;
    this.skipExistingRows = options.skip_existing_rows;
    this.write_checkpoint_batch = [];
    this.sync_rules = options.sync_rules;
    this.markRecordUnavailable = options.markRecordUnavailable;
    this.hooks = options.hooks;
    this.batch = null;
    this.persisted_op = null;
    this.storageConfig = options.storageConfig;
    this.currentDataStore = new PostgresCurrentDataStore(this.storageConfig);
    if (options.keep_alive_op) {
      this.persisted_op = options.keep_alive_op;
    }
  }

  async [Symbol.asyncDispose]() {
    if (this.batch != null || this.write_checkpoint_batch.length > 0) {
      // We don't error here, since:
      // 1. In error states, this is expected (we can't distinguish between disposing after success or error).
      // 2. SuppressedError is messy to deal with.
      this.logger.warn('Disposing writer with unflushed changes');
    }
    super.clearListeners();
  }

  async dispose() {
    await this[Symbol.asyncDispose]();
  }

  async resolveTables(options: storage.ResolveTablesOptions): Promise<storage.ResolveTablesResult> {
    const syncRules = options.parsedSyncConfig?.hydratedSyncConfig ?? this.sync_rules;
    const reconcile = options.reconcileSourceTables ?? storage.defaultSourceTableReconciler;
    const { connection_id, source } = options;
    const { schema, name: table, objectId, replicaIdColumns, connectionTag, sendsCompleteRows } = source;

    const normalizedReplicaIdColumns = replicaIdColumns.map((column) => ({
      name: column.name,
      type: column.type,
      type_oid: typeof column.typeId !== 'undefined' ? Number(column.typeId) : column.typeId
    }));

    return this.db.transaction(async (db) => {
      // Find records that overlap by name or relation id.
      let candidateRows: SourceTableDecoded[];
      if (objectId != null) {
        candidateRows = await db.sql`
          SELECT
            *
          FROM
            source_tables
          WHERE
            group_id = ${{ type: 'int4', value: this.group_id }}
            AND connection_id = ${{ type: 'int4', value: connection_id }}
            AND (
              relation_id = ${{ type: 'jsonb', value: { object_id: objectId } satisfies StoredRelationId }}
              OR (
                schema_name = ${{ type: 'varchar', value: schema }}
                AND table_name = ${{ type: 'varchar', value: table }}
              )
            )
        `
          .decoded(models.SourceTable)
          .rows();
      } else {
        candidateRows = await db.sql`
          SELECT
            *
          FROM
            source_tables
          WHERE
            group_id = ${{ type: 'int4', value: this.group_id }}
            AND connection_id = ${{ type: 'int4', value: connection_id }}
            AND schema_name = ${{ type: 'varchar', value: schema }}
            AND table_name = ${{ type: 'varchar', value: table }}
        `
          .decoded(models.SourceTable)
          .rows();
      }

      const candidateTables = candidateRows.map((row) => {
        const table = this.sourceTableFromRow(row, connectionTag, syncRules);
        table.storeCurrentData = sendsCompleteRows !== true;
        return table;
      });
      const candidates = candidateTables.map((table) => table.clone());
      const resolution = await reconcile({ source, candidates });
      storage.validateSourceTableCandidateResolution(candidates, resolution);

      const materializedResolution = storage.materializeSourceTableResolution(candidateTables, resolution);
      const compatibleTables = materializedResolution.compatibleTables;

      if (!syncRules.tableSyncsAny(source)) {
        // Still reconcile old mappings so renames out of scope remove previously replicated data.
        // Skip updating source_metadata below: these records are dropped by the caller in this
        // same transaction, so persisting new metadata into them first is wasted work.
        return {
          tables: [],
          dropTables: [...materializedResolution.incompatibleTables, ...compatibleTables]
        };
      }

      for (const { id, sourceMetadata } of storage.diffSourceTableUpdates(candidateTables, resolution)) {
        await db.sql`
          UPDATE source_tables
          SET
            source_metadata = ${{ type: 'jsonb', value: sourceMetadata ?? null }}
          WHERE
            id = ${{ type: 'varchar', value: id.toString() }}
        `.execute();
      }

      // Keep one record, preferring one that has already been snapshotted.
      const reuse = compatibleTables.find((candidate) => candidate.snapshotComplete) ?? compatibleTables[0] ?? null;

      let sourceTable: storage.SourceTable;
      if (reuse != null) {
        sourceTable = reuse;
      } else {
        const id = options.idGenerator ? postgresTableId(options.idGenerator()) : uuid.v4();
        const insertedRow = await db.sql`
          INSERT INTO
            source_tables (
              id,
              group_id,
              connection_id,
              relation_id,
              schema_name,
              table_name,
              replica_id_columns,
              source_metadata
            )
          VALUES
            (
              ${{ type: 'varchar', value: id }},
              ${{ type: 'int4', value: this.group_id }},
              ${{ type: 'int4', value: connection_id }},
              ${{ type: 'jsonb', value: { object_id: objectId } satisfies StoredRelationId }},
              ${{ type: 'varchar', value: schema }},
              ${{ type: 'varchar', value: table }},
              ${{ type: 'jsonb', value: normalizedReplicaIdColumns }},
              ${{ type: 'jsonb', value: resolution.newTableValues.sourceMetadata ?? null }}
            )
          RETURNING
            *
        `
          .decoded(models.SourceTable)
          .first();
        sourceTable = this.sourceTableFromRow(insertedRow!, connectionTag, syncRules);
        sourceTable.storeCurrentData = sendsCompleteRows !== true;
      }

      const dropTables = [
        ...materializedResolution.incompatibleTables,
        // PostgreSQL storage only keeps one SourceTable per physical table.
        ...compatibleTables.filter((candidate) => !storage.sourceTableIdEquals(candidate.id, sourceTable.id))
      ];

      return {
        tables: [sourceTable],
        dropTables
      };
    });
  }

  async getSourceTableStatus(table: storage.SourceTable): Promise<storage.SourceTable | null> {
    const row = await this.db.sql`
      SELECT
        *
      FROM
        source_tables
      WHERE
        group_id = ${{ type: 'int4', value: this.group_id }}
        AND id = ${{ type: 'varchar', value: table.id.toString() }}
    `
      .decoded(models.SourceTable)
      .first();

    if (row == null) {
      return null;
    }

    return this.sourceTableFromRow(row, table.ref.connectionTag, this.sync_rules);
  }

  private sourceTableFromRow(
    row: SourceTableDecoded,
    connectionTag: string,
    syncRules: sync_rules.HydratedSyncConfig
  ): storage.SourceTable {
    const ref = { connectionTag, schema: row.schema_name, name: row.table_name };
    const sourceTable = new storage.SourceTable({
      id: row.id,
      ref,
      objectId: row.relation_id?.object_id,
      replicaIdColumns:
        row.replica_id_columns?.map(
          (column) => ({ name: column.name, typeId: column.type_oid, type: column.type }) satisfies ColumnDescriptor
        ) ?? [],
      snapshotComplete: row.snapshot_done ?? true,
      sourceMetadata: row.source_metadata,
      ...syncRules.getMatchingSources(ref)
    });

    if (!sourceTable.snapshotComplete) {
      sourceTable.snapshotStatus = {
        totalEstimatedCount:
          row.snapshot_total_estimated_count == null ? null : Number(row.snapshot_total_estimated_count),
        replicatedCount: Number(row.snapshot_replicated_count ?? 0n),
        lastKey: row.snapshot_last_key,
        updatedAt: row.snapshot_updated_at,
        replicationRate: row.snapshot_replication_rate
      };
    }
    sourceTable.syncEvent = syncRules.tableTriggersEvent(ref);
    sourceTable.syncData = sourceTable.bucketDataSources.length > 0;
    sourceTable.syncParameters = sourceTable.parameterLookupSources.length > 0;
    return sourceTable;
  }

  async save(record: storage.SaveOptions): Promise<storage.FlushedResult | null> {
    // TODO maybe share with abstract class
    const { after, before, sourceTable, tag } = record;
    const storeCurrentData = this.options.store_current_data && sourceTable.storeCurrentData;
    // PostgreSQL storage resolves each physical table to one SourceTable. syncEvent records whether
    // that table matches any event definition; each matching definition is evaluated once here and
    // may produce multiple payloads from its matching queries.
    if (sourceTable.syncEvent) {
      for (const event of this.getTableEvents(sourceTable)) {
        this.iterateListeners((cb) =>
          cb.replicationEvent?.({
            batch: this,
            table: sourceTable,
            data: {
              op: tag,
              after: after && utils.isCompleteRow(storeCurrentData, after) ? after : undefined,
              before: before && utils.isCompleteRow(storeCurrentData, before) ? before : undefined
            },
            event
          })
        );
      }
    }
    /**
     * Return if the table is just an event table
     */
    if (!sourceTable.syncData && !sourceTable.syncParameters) {
      return null;
    }

    this.logger.debug(`Saving ${record.tag}:${record.before?.id}/${record.after?.id}`);

    this.batch ??= new OperationBatch(this.options.batch_limits);
    this.batch.push(new RecordOperation(record));

    if (this.batch.shouldFlush()) {
      const r = await this.flush();
      // HACK: Give other streams a  chance to also flush
      await timers.setTimeout(5);
      return r;
    }
    return null;
  }

  async truncate(sourceTables: storage.SourceTable[]): Promise<storage.FlushedResult | null> {
    await this.flush();

    let last_op: InternalOpId | null = null;
    for (let table of sourceTables) {
      last_op = await this.truncateSingle(table);
    }

    if (last_op) {
      this.persisted_op = last_op;
      return {
        flushed_op: last_op
      };
    } else {
      return null;
    }
  }

  protected async truncateSingle(sourceTable: storage.SourceTable) {
    // To avoid too large transactions, we limit the amount of data we delete per transaction.
    // Since we don't use the record data here, we don't have explicit size limits per batch.
    const BATCH_LIMIT = 2000;
    let lastBatchCount = BATCH_LIMIT;
    let processedCount = 0;
    while (lastBatchCount == BATCH_LIMIT) {
      lastBatchCount = 0;
      let clearedError = false;
      await this.withReplicationTransaction(async (db) => {
        clearedError = false;
        const persistedBatch = new PostgresPersistedBatch({
          group_id: this.group_id,
          storageConfig: this.storageConfig,
          db,
          ...this.options.batch_limits
        });

        // Read in full rather than streamed, since the batch may write on this connection while
        // the rows are processed (see PostgresPersistedBatch). BATCH_LIMIT bounds the rows in memory.
        const rows = await this.currentDataStore.queryTruncateRows(db, {
          groupId: this.group_id,
          sourceTableId: postgresTableId(sourceTable.id),
          limit: BATCH_LIMIT
        });
        lastBatchCount = rows.length;
        processedCount += rows.length;

        for (const row of rows) {
          const value = this.currentDataStore.decodeTruncateRow(row);
          const source_key = deserializeReplicaId(value.source_key);
          await persistedBatch.saveBucketData({
            before_buckets: value.buckets,
            evaluated: [],
            table: sourceTable,
            source_key
          });
          await persistedBatch.saveParameterData({
            existing_lookups: value.lookups,
            evaluated: [],
            table: sourceTable,
            source_key
          });
          persistedBatch.deleteCurrentData({
            // This is serialized since we got it from a DB query
            serialized_source_key: value.source_key,
            source_table_id: postgresTableId(sourceTable.id),
            // No need for soft delete, since this is not streaming replication
            soft: false
          });
        }
        const { flushedAny } = await persistedBatch.flush();
        clearedError = flushedAny && !this.clearedError;
      });
      if (clearedError) {
        // No need to clear an error more than once per batch, since an error would always result in restarting the batch.
        // Cleared outside the replication transaction - see flushInner.
        await this.clearError();
        this.clearedError = true;
      }
    }
    if (processedCount == 0) {
      // The op sequence should not have progressed
      return null;
    }

    return this.getLastOpIdSequence(this.db);
  }

  async drop(sourceTables: storage.SourceTable[]): Promise<storage.FlushedResult | null> {
    await this.truncate(sourceTables);
    const result = await this.flush();

    await this.db.transaction(async (db) => {
      for (const table of sourceTables) {
        await db.sql`
          DELETE FROM source_tables
          WHERE
            id = ${{ type: 'varchar', value: table.id }}
        `.execute();
      }
    });
    return result;
  }

  async flush(): Promise<storage.FlushedResult | null> {
    let result: storage.FlushedResult | null = null;
    // One flush may be split over multiple transactions.
    // Each flushInner() is one transaction.
    while (this.batch != null) {
      let r = await this.flushInner();
      if (r) {
        result = r;
      }
    }
    await batchCreateCustomWriteCheckpoints(this.db, this.write_checkpoint_batch);
    this.write_checkpoint_batch = [];
    return result;
  }

  private async flushInner(): Promise<storage.FlushedResult | null> {
    const batch = this.batch;
    // Don't flush empty batches
    // This helps prevent feedback loops when using the same database for
    // the source data and sync bucket storage
    if (batch == null || batch.length == 0) {
      return null;
    }

    await this.hooks?.beforeBatchFlush?.(this);

    let resumeBatch: OperationBatch | null = null;
    let clearedError = false;

    const lastOp = await this.withReplicationTransaction(async (db) => {
      clearedError = false;
      const result = await this.replicateBatch(db, batch);
      resumeBatch = result.resumeBatch;
      clearedError ||= result.clearedError;

      return this.getLastOpIdSequence(db);
    });

    if (clearedError) {
      // Clear the error outside the replication transaction (plain autocommit update,
      // like the keepalive), to avoid serialization conflicts on the sync_rules row
      // when multiple writers flush concurrently.
      await this.clearError();
      this.clearedError = true;
    }

    // null if done, set if we need another flush
    this.batch = resumeBatch;

    if (lastOp == null) {
      throw new ServiceAssertionError('Unexpected last_op == null');
    }

    this.persisted_op = lastOp;
    this.last_flushed_op = lastOp;
    await this.hooks?.afterBatchFlush?.(this);
    return { flushed_op: lastOp };
  }

  async commit(lsn: string, options?: storage.BucketBatchCommitOptions): Promise<CheckpointResult> {
    const createEmptyCheckpoints = options?.createEmptyCheckpoints ?? true;

    await this.flush();

    const now = new Date().toISOString();

    const persisted_op = this.persisted_op ?? null;

    // Transaction failures restart replication from the last durable checkpoint.
    const result = await this.db.transaction(async (db) => {
      const checkpoint = await db.sql`
        WITH
          selected AS (
            SELECT
              id,
              state,
              last_checkpoint,
              last_checkpoint_lsn,
              snapshot_done,
              no_checkpoint_before,
              keepalive_op,
              (
                snapshot_done = TRUE
                AND (
                  last_checkpoint_lsn IS NULL
                  OR last_checkpoint_lsn <= ${{ type: 'varchar', value: lsn }}
                )
                AND (
                  no_checkpoint_before IS NULL
                  OR no_checkpoint_before <= ${{ type: 'varchar', value: lsn }}
                )
              ) AS can_checkpoint
            FROM
              sync_rules
            WHERE
              id = ${{ type: 'int4', value: this.group_id }}
            FOR UPDATE
          ),
          computed AS (
            SELECT
              selected.*,
              CASE
                WHEN selected.can_checkpoint THEN GREATEST(
                  selected.last_checkpoint,
                  ${{ type: 'int8', value: persisted_op }},
                  selected.keepalive_op,
                  0
                )
                ELSE selected.last_checkpoint
              END AS new_last_checkpoint,
              CASE
                WHEN selected.can_checkpoint THEN NULL
                ELSE GREATEST(
                  selected.keepalive_op,
                  ${{ type: 'int8', value: persisted_op }},
                  0
                )
              END AS new_keepalive_op
            FROM
              selected
          ),
          updated AS (
            UPDATE sync_rules AS sr
            SET
              last_checkpoint_lsn = CASE
                WHEN computed.can_checkpoint THEN ${{ type: 'varchar', value: lsn }}
                ELSE sr.last_checkpoint_lsn
              END,
              last_checkpoint_ts = CASE
                WHEN computed.can_checkpoint THEN ${{ type: 1184, value: now }}
                ELSE sr.last_checkpoint_ts
              END,
              last_keepalive_ts = ${{ type: 1184, value: now }},
              last_fatal_error = CASE
                WHEN computed.can_checkpoint THEN NULL
                ELSE sr.last_fatal_error
              END,
              keepalive_op = computed.new_keepalive_op,
              last_checkpoint = computed.new_last_checkpoint,
              snapshot_lsn = CASE
                WHEN computed.can_checkpoint THEN NULL
                ELSE sr.snapshot_lsn
              END
            FROM
              computed
            WHERE
              sr.id = computed.id
              AND (
                sr.keepalive_op IS DISTINCT FROM computed.new_keepalive_op
                OR sr.last_checkpoint IS DISTINCT FROM computed.new_last_checkpoint
                OR ${{ type: 'bool', value: createEmptyCheckpoints }}
              )
            RETURNING
              sr.id,
              sr.state,
              sr.last_checkpoint,
              sr.last_checkpoint_lsn,
              sr.snapshot_done,
              sr.no_checkpoint_before,
              computed.can_checkpoint,
              computed.keepalive_op,
              computed.new_last_checkpoint
          )
        SELECT
          id,
          state,
          last_checkpoint,
          last_checkpoint_lsn,
          snapshot_done,
          no_checkpoint_before,
          can_checkpoint,
          keepalive_op,
          new_last_checkpoint,
          TRUE AS created_checkpoint
        FROM
          updated
        UNION ALL
        SELECT
          id,
          state,
          new_last_checkpoint AS last_checkpoint,
          last_checkpoint_lsn,
          snapshot_done,
          no_checkpoint_before,
          can_checkpoint,
          keepalive_op,
          new_last_checkpoint,
          FALSE AS created_checkpoint
        FROM
          computed
        WHERE
          NOT EXISTS (
            SELECT
              1
            FROM
              updated
          )
      `
        .decoded(CheckpointWithStatus)
        .first();

      if (checkpoint?.can_checkpoint && checkpoint.state == storage.SyncRuleState.ACTIVE) {
        await notifySyncRulesUpdate(db, checkpoint);
      }
      return checkpoint;
    });

    if (result == null) {
      throw new ReplicationAssertionError('Failed to update sync_rules during checkpoint');
    }

    if (!result.can_checkpoint) {
      if (Date.now() - this.lastWaitingLogThrottled > 5_000) {
        this.logger.info(
          `Waiting before creating checkpoint, currently at ${lsn}. Last op: ${result.keepalive_op}. Current state: ${JSON.stringify(
            {
              snapshot_done: result.snapshot_done,
              last_checkpoint_lsn: result.last_checkpoint_lsn,
              no_checkpoint_before: result.no_checkpoint_before
            }
          )}`
        );
        this.lastWaitingLogThrottled = Date.now();
      }
      return { checkpointBlocked: true, checkpointCreated: false };
    }

    if (result.created_checkpoint) {
      this.logger.debug(`Created checkpoint at ${lsn}. Last op: ${result.last_checkpoint}`);

      if (result.last_checkpoint != null) {
        await this.currentDataStore.cleanupPendingDeletes(this.db, {
          groupId: this.group_id,
          lastCheckpoint: result.last_checkpoint
        });
      }
    }
    await this.autoActivate(lsn, {
      id: result.id,
      last_checkpoint: result.last_checkpoint,
      last_checkpoint_lsn: result.last_checkpoint_lsn
    });

    this.persisted_op = null;
    this.last_checkpoint_lsn = lsn;

    // Even if created_checkpoint is false, if can_checkpoint is true, we need to return not blocked.
    return { checkpointBlocked: false, checkpointCreated: result.created_checkpoint };
  }

  async keepalive(lsn: string): Promise<CheckpointResult> {
    return await this.commit(lsn, { createEmptyCheckpoints: true });
  }

  async setResumeLsn(lsn: string): Promise<void> {
    await this.db.sql`
      UPDATE sync_rules
      SET
        snapshot_lsn = ${{ type: 'varchar', value: lsn }}
      WHERE
        id = ${{ type: 'int4', value: this.group_id }}
    `.execute();
  }

  async markAllSnapshotDone(no_checkpoint_before_lsn: string): Promise<void> {
    await this.db.transaction(async (db) => {
      await db.sql`
        UPDATE sync_rules
        SET
          snapshot_done = TRUE,
          last_keepalive_ts = ${{ type: 1184, value: new Date().toISOString() }},
          no_checkpoint_before = CASE
            WHEN no_checkpoint_before IS NULL
            OR no_checkpoint_before < ${{ type: 'varchar', value: no_checkpoint_before_lsn }} THEN ${{
          type: 'varchar',
          value: no_checkpoint_before_lsn
        }}
            ELSE no_checkpoint_before
          END
        WHERE
          id = ${{ type: 'int4', value: this.group_id }}
      `.execute();
    });
  }

  async markSnapshotDone(no_checkpoint_before_lsn: string, options?: { throwOnConflict?: boolean }): Promise<void> {
    await this.db.transaction(async (db) => {
      const blockingTables = await db.sql`
        SELECT
          schema_name,
          table_name
        FROM
          source_tables
        WHERE
          group_id = ${{ type: 'int4', value: this.group_id }}
          AND snapshot_done = FALSE
      `
        .decoded(t.object({ schema_name: t.string, table_name: t.string }))
        .rows();
      if (blockingTables.length > 0) {
        if (options?.throwOnConflict ?? true) {
          throw new ReplicationAssertionError(
            `Cannot mark snapshot done while source tables still require snapshotting. Tables: ${blockingTables.map((t) => `${t.schema_name}.${t.table_name}`).join(', ')}`
          );
        } else {
          return;
        }
      }

      await db.sql`
        UPDATE sync_rules
        SET
          snapshot_done = TRUE,
          last_keepalive_ts = ${{ type: 1184, value: new Date().toISOString() }},
          no_checkpoint_before = CASE
            WHEN no_checkpoint_before IS NULL
            OR no_checkpoint_before < ${{ type: 'varchar', value: no_checkpoint_before_lsn }} THEN ${{
          type: 'varchar',
          value: no_checkpoint_before_lsn
        }}
            ELSE no_checkpoint_before
          END
        WHERE
          id = ${{ type: 'int4', value: this.group_id }}
      `.execute();
    });
  }

  async markTableSnapshotRequired(table: storage.SourceTable): Promise<void> {
    await this.db.sql`
      UPDATE sync_rules
      SET
        snapshot_done = FALSE
      WHERE
        id = ${{ type: 'int4', value: this.group_id }}
    `.execute();
  }

  async markTableSnapshotDone(
    tables: storage.SourceTable[],
    no_checkpoint_before_lsn?: string
  ): Promise<storage.SourceTable[]> {
    const ids = tables.map((table) => table.id.toString());

    await this.db.transaction(async (db) => {
      // The counts are kept, so that a PROCESSING sync config's snapshot progress
      // still includes completed tables. They are cleared at activation.
      await db.sql`
        UPDATE source_tables
        SET
          snapshot_done = TRUE,
          snapshot_last_key = NULL
        WHERE
          id IN (
            SELECT
              (value ->> 0)::TEXT
            FROM
              jsonb_array_elements(${{ type: 'jsonb', value: ids }}) AS value
          );
      `.execute();

      if (no_checkpoint_before_lsn != null) {
        await db.sql`
          UPDATE sync_rules
          SET
            last_keepalive_ts = ${{ type: 1184, value: new Date().toISOString() }},
            no_checkpoint_before = CASE
              WHEN no_checkpoint_before IS NULL
              OR no_checkpoint_before < ${{ type: 'varchar', value: no_checkpoint_before_lsn }} THEN ${{
            type: 'varchar',
            value: no_checkpoint_before_lsn
          }}
              ELSE no_checkpoint_before
            END
          WHERE
            id = ${{ type: 'int4', value: this.group_id }}
        `.execute();
      }
    });
    return tables.map((table) => {
      const copy = table.clone();
      copy.snapshotComplete = true;
      // Retained counts stay in storage only: in memory, snapshotStatus is resume state.
      copy.snapshotStatus = undefined;
      return copy;
    });
  }

  async updateTableProgress(
    table: storage.SourceTable,
    progress: Partial<storage.TableSnapshotStatus>
  ): Promise<storage.SourceTable> {
    const copy = table.clone();
    const snapshotStatus = mergeTableProgress(copy.snapshotStatus, progress, new Date());
    copy.snapshotStatus = snapshotStatus;

    await this.db.sql`
      UPDATE source_tables
      SET
        snapshot_total_estimated_count = ${{ type: 'int8', value: snapshotStatus.totalEstimatedCount }},
        snapshot_replicated_count = ${{ type: 'int8', value: snapshotStatus.replicatedCount }},
        snapshot_last_key = ${{ type: 'bytea', value: snapshotStatus.lastKey }},
        snapshot_updated_at = ${{ type: 1184, value: snapshotStatus.updatedAt?.toISOString() ?? null }},
        snapshot_replication_rate = ${{ type: 'float8', value: snapshotStatus.replicationRate }}
      WHERE
        id = ${{ type: 'varchar', value: table.id }}
    `.execute();

    return copy;
  }

  addCustomWriteCheckpoint(checkpoint: storage.BatchedCustomWriteCheckpointOptions): void {
    this.write_checkpoint_batch.push({
      ...checkpoint,
      sync_rules_id: this.group_id
    });
  }

  protected async replicateBatch(
    db: lib_postgres.WrappedConnection,
    batch: OperationBatch
  ): Promise<{ resumeBatch: OperationBatch | null; clearedError: boolean }> {
    let sizes: Map<string, number> | undefined = undefined;
    // Check if any table in this batch needs to store current_data
    const anyTableStoresCurrentData =
      this.options.store_current_data && batch.batch.some((r) => r.record.sourceTable.storeCurrentData);

    if (anyTableStoresCurrentData && !this.options.skip_existing_rows) {
      // We skip this step if no tables store current_data, since the sizes will
      // always be small in that case.

      // With skipExistingRows, we don't load the full documents into memory,
      // so we can also skip the size lookup step.

      // Find sizes of current_data documents, to assist in intelligent batching without
      // exceeding memory limits.
      // Within this branch the batch stores current_data, so the per-table flag is the
      // effective value - only look up sizes for tables that actually store current_data.
      const sizeLookups = batch.batch
        .filter((r) => r.record.sourceTable.storeCurrentData)
        .map((r) => {
          return {
            source_table: postgresTableId(r.record.sourceTable.id),
            /**
             * Encode to hex in order to pass a jsonb
             */
            source_key: storage.serializeReplicaId(r.beforeId).toString('hex')
          };
        });

      sizes = new Map<string, number>();

      for await (const rows of this.currentDataStore.streamSizeRows(db, {
        groupId: this.group_id,
        lookups: sizeLookups
      })) {
        for (const row of rows) {
          const key = cacheKey(row.source_table, row.source_key);
          sizes.set(key, row.data_size);
        }
      }
    }

    // If set, we need to start a new transaction with this batch.
    let resumeBatch: OperationBatch | null = null;
    let didFlush = false;

    // Now batch according to the sizes
    // This is a single batch if storeCurrentData == false
    for await (const b of batch.batched(sizes)) {
      if (resumeBatch) {
        // These operations need to be completed in a new transaction.
        for (let op of b) {
          resumeBatch.push(op);
        }
        continue;
      }

      const lookups = b.map((r) => {
        return {
          source_table: postgresTableId(r.record.sourceTable.id),
          source_key: storage.serializeReplicaId(r.beforeId).toString('hex')
        };
      });

      const current_data_lookup = new Map<string, V3CurrentDataDecoded>();
      for await (const currentDataRows of this.currentDataStore.streamLookupRows(db, {
        groupId: this.group_id,
        lookups,
        skipExistingRows: this.options.skip_existing_rows
      })) {
        for (const row of currentDataRows) {
          const decoded = this.currentDataStore.decodeLookupRow(row, this.options.skip_existing_rows);
          current_data_lookup.set(
            encodedCacheKey(decoded.source_table, decoded.source_key),
            decoded as V3CurrentDataDecoded
          );
        }
      }

      let persistedBatch: PostgresPersistedBatch | null = new PostgresPersistedBatch({
        group_id: this.group_id,
        storageConfig: this.storageConfig,
        db,
        ...this.options.batch_limits
      });

      for (const op of b) {
        // These operations need to be completed in a new transaction
        if (resumeBatch) {
          resumeBatch.push(op);
          continue;
        }

        const currentData = current_data_lookup.get(op.internalBeforeKey) ?? null;
        if (currentData != null) {
          // If it will be used again later, it will be set again using nextData below
          current_data_lookup.delete(op.internalBeforeKey);
        }
        const nextData = await this.saveOperation(persistedBatch!, op, currentData);
        if (nextData != null) {
          // Update our current_data and size cache
          current_data_lookup.set(op.internalAfterKey!, nextData);
          sizes?.set(op.internalAfterKey!, nextData.data.byteLength);
        }

        if (persistedBatch!.shouldFlushTransaction()) {
          const { flushedAny } = await persistedBatch!.flush();
          didFlush ||= flushedAny;
          // The operations stored in this batch will be processed in the `resumeBatch`
          persistedBatch = null;
          // Return the remaining entries for the next resume transaction
          resumeBatch = new OperationBatch(this.options.batch_limits);
        }
      }

      if (persistedBatch) {
        /**
         * The operations were less than the max size if here. Flush now.
         * `persistedBatch` will be `null` if the operations should be flushed in a new transaction.
         */
        const { flushedAny } = await persistedBatch.flush();
        didFlush ||= flushedAny;
      }
    }

    // The error itself is cleared by the caller, outside the replication transaction - see flushInner.
    const clearedError = didFlush && !this.clearedError;

    // Don't return empty batches
    return {
      resumeBatch: resumeBatch?.batch.length ? resumeBatch : null,
      clearedError
    };
  }

  protected async saveOperation(
    persistedBatch: PostgresPersistedBatch,
    operation: RecordOperation,
    currentData?: V3CurrentDataDecoded | null
  ) {
    const record = operation.record;
    // We store bytea colums for source keys
    const beforeId = operation.beforeId;
    const afterId = operation.afterId;
    let after = record.after;
    const sourceTable = record.sourceTable;
    // Effective per-record flag: store current_data only if both the batch (source-level)
    // and the table (e.g. non-FULL replica identity) require it.
    const storeCurrentData = this.options.store_current_data && sourceTable.storeCurrentData;

    let existingBuckets: CurrentBucket[] = [];
    let newBuckets: CurrentBucket[] = [];
    let existingLookups: Buffer<ArrayBuffer>[] = [];
    let newLookups: Buffer<ArrayBuffer>[] = [];

    if (this.options.skip_existing_rows) {
      if (record.tag == storage.SaveOperationTag.INSERT) {
        if (currentData != null) {
          // Initial replication, and we already have the record.
          // This may be a different version of the record, but streaming replication
          // will take care of that.
          // Skip the insert here.
          return null;
        }
      } else {
        throw new ReplicationAssertionError(`${record.tag} not supported with skipExistingRows: true`);
      }
    }

    if (record.tag == storage.SaveOperationTag.UPDATE) {
      const result = currentData;
      if (result == null) {
        // Not an error if we re-apply a transaction
        existingBuckets = [];
        existingLookups = [];
        // A complete row is evaluated and stored in current_data below, so a resnapshot is only
        // needed when TOAST values are missing.
        if (!utils.isCompleteRow(storeCurrentData, after!)) {
          if (this.markRecordUnavailable != null) {
            // This will trigger a "resnapshot" of the record.
            // This is not relevant if storeCurrentData is false, since we'll get the full row
            // directly in the replication stream.
            this.markRecordUnavailable(record);
          } else {
            // Log to help with debugging if there was a consistency issue
            this.logger.warn(
              `Cannot find previous record for update on ${record.sourceTable.qualifiedName}: ${beforeId} / ${record.before?.id}`
            );
          }
        }
      } else {
        existingBuckets = result.buckets;
        existingLookups = result.lookups;
        if (storeCurrentData) {
          const data = storage.deserializeBson(result.data) as sync_rules.SqliteRow;
          after = storage.mergeToast(after!, data);
        }
      }
    } else if (record.tag == storage.SaveOperationTag.DELETE) {
      const result = currentData;
      if (result == null) {
        // Not an error if we re-apply a transaction
        existingBuckets = [];
        existingLookups = [];
        // Log to help with debugging if there was a consistency issue.
        // Gate on the batch-level flag: FULL tables (per-record flag false) still get a
        // current_data entry, so a missing record on DELETE is meaningful for them too.
        if (this.options.store_current_data && this.markRecordUnavailable == null) {
          this.logger.warn(
            `Cannot find previous record for delete on ${record.sourceTable.qualifiedName}: ${beforeId} / ${record.before?.id}`
          );
        }
      } else {
        existingBuckets = result.buckets;
        existingLookups = result.lookups;
      }
    }

    let afterData: Buffer<ArrayBuffer> | undefined;
    if (afterId != null && !storeCurrentData) {
      afterData = storage.serializeBson({});
    } else if (afterId != null) {
      try {
        afterData = storage.serializeBson(after);
        if (afterData!.byteLength > MAX_ROW_SIZE) {
          throw new ServiceError(ErrorCode.PSYNC_S1002, `Row too large: ${afterData?.byteLength}`);
        }
      } catch (e) {
        // Replace with empty values, equivalent to TOAST values
        after = Object.fromEntries(
          Object.entries(after!).map(([key, value]) => {
            return [key, undefined];
          })
        );
        afterData = storage.serializeBson(after);

        container.reporter.captureMessage(
          `Data too big on ${record.sourceTable.qualifiedName}.${record.after?.id}: ${e.message}`,
          {
            level: errors.ErrorSeverity.WARNING,
            metadata: {
              replication_slot: this.options.replicationStreamName,
              table: record.sourceTable.qualifiedName
            }
          }
        );
      }
    }

    // 2. Save bucket data
    if (beforeId != null && (afterId == null || !storage.replicaIdEquals(beforeId, afterId))) {
      // Source ID updated
      if (sourceTable.syncData) {
        // Delete old record
        await persistedBatch.saveBucketData({
          source_key: beforeId,
          table: sourceTable,
          before_buckets: existingBuckets,
          evaluated: []
        });
        // Clear this, so we don't also try to REMOVE for the new id
        existingBuckets = [];
      }

      if (sourceTable.syncParameters) {
        // Delete old parameters
        await persistedBatch.saveParameterData({
          source_key: beforeId,
          table: sourceTable,
          evaluated: [],
          existing_lookups: existingLookups
        });
        existingLookups = [];
      }
    }

    // If we re-apply a transaction, we can end up with a partial row.
    //
    // We may end up with toasted values, which means the record is not quite valid.
    // However, it will be valid by the end of the transaction.
    //
    // In this case, we don't save the op, but we do save the current data.
    if (afterId && after && utils.isCompleteRow(storeCurrentData, after)) {
      // Insert or update
      if (sourceTable.syncData) {
        const { results: evaluated, errors: syncErrors } = this.sync_rules.evaluateRowWithErrors({
          record: after,
          sourceTable: sourceTable.ref,
          bucketDataSources: sourceTable.bucketDataSources
        });

        for (const error of syncErrors) {
          container.reporter.captureMessage(
            `Failed to evaluate data query on ${record.sourceTable.qualifiedName}.${record.after?.id}: ${error.error}`,
            {
              level: errors.ErrorSeverity.WARNING,
              metadata: {
                replication_slot: this.options.replicationStreamName,
                table: record.sourceTable.qualifiedName
              }
            }
          );
          this.logger.error(
            `Failed to evaluate data query on ${record.sourceTable.qualifiedName}.${record.after?.id}: ${error.error}`
          );
        }

        // Save new one
        await persistedBatch.saveBucketData({
          source_key: afterId,
          evaluated,
          table: sourceTable,
          before_buckets: existingBuckets
        });

        newBuckets = evaluated.map((e) => {
          return {
            bucket: e.bucket,
            table: e.table,
            id: e.id
          };
        });
      }

      if (sourceTable.syncParameters) {
        // Parameters
        const { results: paramEvaluated, errors: paramErrors } = this.sync_rules.evaluateParameterRowWithErrors(
          sourceTable.ref,
          after,
          { parameterLookupSources: sourceTable.parameterLookupSources }
        );

        for (let error of paramErrors) {
          container.reporter.captureMessage(
            `Failed to evaluate parameter query on ${record.sourceTable.qualifiedName}.${record.after?.id}: ${error.error}`,
            {
              level: errors.ErrorSeverity.WARNING,
              metadata: {
                replication_slot: this.options.replicationStreamName,
                table: record.sourceTable.qualifiedName
              }
            }
          );
          this.logger.error(
            `Failed to evaluate parameter query on ${record.sourceTable.qualifiedName}.${after.id}: ${error.error}`
          );
        }

        await persistedBatch.saveParameterData({
          source_key: afterId,
          table: sourceTable,
          evaluated: paramEvaluated,
          existing_lookups: existingLookups
        });

        newLookups = paramEvaluated.map((p) => {
          return storage.serializeLookupBuffer(p.lookup);
        });
      }
    }

    let result: V3CurrentDataDecoded | null = null;

    // 5. TOAST: Update current data and bucket list.
    if (afterId) {
      // Insert or update
      result = {
        source_key: afterId,
        group_id: this.group_id,
        data: afterData!,
        source_table: postgresTableId(sourceTable.id),
        buckets: newBuckets,
        lookups: newLookups,
        pending_delete: null
      };
      persistedBatch.upsertCurrentData(result);
    }

    if (afterId == null || !storage.replicaIdEquals(beforeId, afterId)) {
      // Either a delete (afterId == null), or replaced the old replication id
      persistedBatch.deleteCurrentData({
        source_table_id: postgresTableId(sourceTable.id),
        source_key: beforeId!,
        soft: true
      });
    }

    return result;
  }

  /**
   * Switch from processing -> active if relevant.
   *
   * Called on new commits.
   */
  private async autoActivate(lsn: string, checkpoint: models.ActiveCheckpointDecoded): Promise<void> {
    if (!this.needsActivation) {
      // Already activated
      return;
    }

    const activationResult = await this.db.transaction(async (db) => {
      const syncRulesRow = await db.sql`
        SELECT
          state,
          snapshot_done
        FROM
          sync_rules
        WHERE
          id = ${{ type: 'int4', value: this.group_id }}
        FOR NO KEY UPDATE;
      `
        .decoded(pick(models.SyncRules, ['state', 'snapshot_done']))
        .first();

      if (syncRulesRow && syncRulesRow.state == storage.SyncRuleState.PROCESSING && syncRulesRow.snapshot_done) {
        await db.sql`
          UPDATE sync_rules
          SET
            state = ${{ type: 'varchar', value: storage.SyncRuleState.ACTIVE }}
          WHERE
            id = ${{ type: 'int4', value: this.group_id }}
        `.execute();

        await db.sql`
          UPDATE sync_rules
          SET
            state = ${{ type: 'varchar', value: storage.SyncRuleState.STOP }}
          WHERE
            (
              state = ${{ value: storage.SyncRuleState.ACTIVE, type: 'varchar' }}
              OR state = ${{ value: storage.SyncRuleState.ERRORED, type: 'varchar' }}
            )
            AND id != ${{ type: 'int4', value: this.group_id }}
        `.execute();

        // Clear the retained snapshot progress for completed tables
        await db.sql`
          UPDATE source_tables
          SET
            snapshot_total_estimated_count = NULL,
            snapshot_replicated_count = NULL,
            snapshot_updated_at = NULL,
            snapshot_replication_rate = NULL
          WHERE
            group_id = ${{ type: 'int4', value: this.group_id }}
            AND snapshot_done = TRUE
        `.execute();
        await notifySyncRulesUpdate(db, checkpoint);
        return 'activated';
      } else if (syncRulesRow?.state != storage.SyncRuleState.PROCESSING) {
        return 'not-processing';
      }
      return 'pending';
    });

    if (activationResult != 'pending') {
      this.needsActivation = false;
    }
    if (activationResult == 'activated') {
      this.logger.info(`Activated new replication stream at ${lsn}`);
    }
  }

  /**
   * Gets relevant {@link HydratedEventDescriptor}s for the given {@link SourceTable}
   * TODO maybe share this with an abstract class
   */
  protected getTableEvents(table: storage.SourceTable): sync_rules.HydratedEventDescriptor[] {
    return this.sync_rules.eventDescriptors.filter((evt) =>
      [...evt.getSourceTables()].some((sourceTable) => sourceTable.matches(table.ref))
    );
  }

  protected async withReplicationTransaction<T>(
    callback: (tx: lib_postgres.WrappedConnection) => Promise<T>
  ): Promise<T> {
    try {
      // Try for up to a minute
      const lastTry = Date.now() + 60_000;
      while (true) {
        try {
          return await this.db.transaction(async (db) => {
            // The isolation level is required to protect against concurrent updates to the same data.
            // In theory the "select ... for update" locks may be able to protect against this, but we
            // still have failing tests if we use that as the only isolation mechanism.
            await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;');
            return await callback(db);
          });
        } catch (err) {
          const code = err.cause?.code;
          if ((code == '40001' || code == '40P01') && Date.now() < lastTry) {
            // Serialization (lock) failure, retry
            this.logger.warn(`Serialization failure during replication transaction, retrying: ${err.message}`);
            await timers.setTimeout(100 + Math.random() * 200);
            continue;
          }
          throw err;
        }
      }
    } finally {
      await this.db.sql`
        UPDATE sync_rules
        SET
          last_keepalive_ts = ${{ type: 1184, value: new Date().toISOString() }}
        WHERE
          id = ${{ type: 'int4', value: this.group_id }}
      `.execute();
    }
  }

  protected async clearError(
    db: lib_postgres.AbstractPostgresConnection | lib_postgres.DatabaseClient = this.db
  ): Promise<void> {
    await db.sql`
      UPDATE sync_rules
      SET
        last_fatal_error = ${{ type: 'varchar', value: null }}
      WHERE
        id = ${{ type: 'int4', value: this.group_id }}
    `.execute();
  }

  private async getLastOpIdSequence(db: lib_postgres.AbstractPostgresConnection) {
    // When no op_id has been generated, last_value = 1 and nextval() will be 1.
    // To cater for this case, we check is_called, and default to 0 if no value has been generated.
    const sequence = await db.sql`
      SELECT
        (
          CASE
            WHEN is_called THEN last_value
            ELSE 0
          END
        ) AS value
      FROM
        op_id_sequence;
    `.first<{ value: bigint }>();
    return sequence!.value;
  }
}

/**
 * Uses Postgres' NOTIFY functionality to update different processes when the
 * active checkpoint has been updated.
 */
export const notifySyncRulesUpdate = async (
  db: lib_postgres.AbstractPostgresConnection,
  update: models.ActiveCheckpointDecoded
) => {
  const payload = models.ActiveCheckpointNotification.encode({ active_checkpoint: update });

  await db.sql`
    SELECT
      pg_notify (
        ${{ type: 'varchar', value: NOTIFICATION_CHANNEL }},
        ${{ type: 'varchar', value: payload }}
      )
  `.execute();
};
