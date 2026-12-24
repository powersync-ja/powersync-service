import { framework, GetIntanceOptions, storage } from '@powersync/service-core';
import * as pg_wire from '@powersync/service-jpgwire';
import crypto from 'crypto';
import * as uuid from 'uuid';

import * as lib_postgres from '@powersync/lib-service-postgres';
import { models, NormalizedPostgresStorageConfig } from '../types/types.js';

import { getStorageApplicationName } from '../utils/application-name.js';
import { NOTIFICATION_CHANNEL, STORAGE_SCHEMA_NAME } from '../utils/db.js';
import { PostgresSyncRulesStorage } from './PostgresSyncRulesStorage.js';
import { PostgresPersistedReplicationStream } from './sync-rules/PostgresPersistedSyncConfigContent.js';

/**
 * There are normally at most a few live rows: active, processing, and stopped ones waiting for cleanup.
 */
const MAX_CACHED_SYNC_CONFIGS = 4;

export interface PostgresBucketStorageOptions extends storage.BucketStorageFactoryOptions {
  config: NormalizedPostgresStorageConfig;
  replicationStreamNamePrefix: string;
  checksumCacheTtlMs?: number;
  defaultStorageVersion?: number;
}

export class PostgresBucketStorageFactory extends storage.BucketStorageFactory<PostgresPersistedReplicationStream> {
  [framework.DO_NOT_LOG] = true;
  readonly db: lib_postgres.DatabaseClient;
  public readonly replicationStreamNamePrefix: string;

  private activeStorageCache: storage.SyncRulesBucketStorage | undefined;

  /**
   * The large columns of recently used rows, by slot name. These columns are only written on insert.
   *
   * The key is the slot name rather than the id, since ids restart if the storage is re-created.
   */
  private syncConfigContentCache = new Map<string, Pick<models.SyncRulesDecoded, 'content' | 'sync_plan'>>();

  constructor(protected options: PostgresBucketStorageOptions) {
    super(options);
    this.db = new lib_postgres.DatabaseClient({
      config: options.config,
      schema: STORAGE_SCHEMA_NAME,
      notificationChannels: [NOTIFICATION_CHANNEL],
      applicationName: getStorageApplicationName()
    });
    this.replicationStreamNamePrefix = options.replicationStreamNamePrefix;

    this.db.registerListener({
      connectionCreated: async (connection) => this.prepareStatements(connection)
    });
  }

  async [Symbol.asyncDispose]() {
    try {
      await super[Symbol.asyncDispose]();
    } finally {
      await this.db[Symbol.asyncDispose]();
    }
  }

  async prepareStatements(connection: pg_wire.PgConnection) {
    // It should be possible to prepare statements for some common operations here.
    // This has not been implemented yet.
  }

  getInstance(
    replicationStream: storage.PersistedReplicationStream,
    options?: GetIntanceOptions
  ): storage.SyncRulesBucketStorage {
    const syncRuleStorage = new PostgresSyncRulesStorage({
      factory: this,
      db: this.db,
      replicationStream,
      batchLimits: this.options.config.batch_limits,
      checksumCacheTtlMs: this.options.checksumCacheTtlMs
    });
    if (!options?.skipLifecycleHooks) {
      this.iterateListeners((cb) => cb.syncStorageCreated?.(syncRuleStorage));
    }
    syncRuleStorage.registerListener({
      batchStarted: (batch) => {
        batch.registerListener({
          replicationEvent: (payload) => this.iterateListeners((cb) => cb.replicationEvent?.(payload))
        });
      }
    });
    return syncRuleStorage;
  }

  async getStorageMetrics(): Promise<storage.StorageMetrics> {
    const activeSyncConfig = await this.getActiveSyncConfig();
    if (activeSyncConfig == null) {
      return {
        operations_size_bytes: 0,
        parameters_size_bytes: 0,
        replication_size_bytes: 0,
        object_storage_size_bytes: 0
      };
    }

    const sizes = await this.db.sql`
      SELECT
        COALESCE(
          pg_total_relation_size(to_regclass('current_data')),
          0
        ) AS v1_current_size_bytes,
        COALESCE(
          pg_total_relation_size(to_regclass('v3_current_data')),
          0
        ) AS v3_current_size_bytes,
        pg_total_relation_size('bucket_parameters') AS parameter_size_bytes,
        pg_total_relation_size('bucket_data') AS operations_size_bytes;
    `.first<{
      v1_current_size_bytes: bigint;
      v3_current_size_bytes: bigint;
      parameter_size_bytes: bigint;
      operations_size_bytes: bigint;
    }>();

    return {
      operations_size_bytes: Number(sizes!.operations_size_bytes),
      parameters_size_bytes: Number(sizes!.parameter_size_bytes),
      replication_size_bytes: Number(sizes!.v1_current_size_bytes) + Number(sizes!.v3_current_size_bytes),
      object_storage_size_bytes: 0
    };
  }

  async getPowerSyncInstanceId(): Promise<string> {
    const instanceRow = await this.db.sql`
      SELECT
        id
      FROM
        instance
    `
      .decoded(models.Instance)
      .first();
    if (instanceRow) {
      return instanceRow.id;
    }
    const lockManager = new lib_postgres.PostgresLockManager({
      db: this.db,
      name: `instance-id-insertion-lock`
    });
    await lockManager.lock(async () => {
      await this.db.sql`
        INSERT INTO
          instance (id)
        VALUES
          (${{ type: 'varchar', value: uuid.v4() }})
      `.execute();
    });
    const newInstanceRow = await this.db.sql`
      SELECT
        id
      FROM
        instance
    `
      .decoded(models.Instance)
      .first();
    return newInstanceRow!.id;
  }

  async getSystemIdentifier(): Promise<storage.BucketStorageSystemIdentifier> {
    const id = lib_postgres.utils.encodePostgresSystemIdentifier(
      await lib_postgres.utils.queryPostgresSystemIdentifier(this.db.pool)
    );

    return {
      id,
      type: lib_postgres.POSTGRES_CONNECTION_TYPE
    };
  }

  async stopProcessingSyncConfigs(): Promise<void> {
    await this.db.sql`
      UPDATE sync_rules
      SET
        state = ${{ type: 'varchar', value: storage.SyncRuleState.STOP }}
      WHERE
        state = ${{ type: 'varchar', value: storage.SyncRuleState.PROCESSING }}
    `.execute();
  }

  protected async persistSyncConfig(
    options: storage.UpdateSyncRulesOptions
  ): Promise<PostgresPersistedReplicationStream> {
    return this.db.transaction((db) => this.updateSyncRulesInTransaction(options, db));
  }

  private async updateSyncRulesInTransaction(
    options: storage.UpdateSyncRulesOptions,
    db: lib_postgres.WrappedConnection
  ): Promise<PostgresPersistedReplicationStream> {
    const storageVersion =
      options.storageVersion ??
      options.config.parsed.config.storageVersion ??
      this.options.defaultStorageVersion ??
      storage.STORAGE_VERSION_2;
    const storageConfig = storage.STORAGE_VERSION_CONFIG[storageVersion];
    if (storageConfig == null || storageVersion >= storage.STORAGE_VERSION_4) {
      throw new framework.ServiceError(
        framework.ErrorCode.PSYNC_S1005,
        `Unsupported storage version ${storageVersion} for PostgreSQL storage`
      );
    }
    await this.initializeStorageVersion(storageConfig, db);
    await db.sql`
      UPDATE sync_rules
      SET
        state = ${{ type: 'varchar', value: storage.SyncRuleState.STOP }}
      WHERE
        state = ${{ type: 'varchar', value: storage.SyncRuleState.PROCESSING }}
    `.execute();

    // Uses the legacy sequence name "sync_rules_id_sequence" for backwards-compatibility. See AGENTS.md.
    const newSyncRulesRow = await db.sql`
      WITH
        next_id AS (
          SELECT
            nextval('sync_rules_id_sequence') AS id
        )
      INSERT INTO
        sync_rules (
          id,
          content,
          sync_plan,
          state,
          slot_name,
          storage_version,
          version_label
        )
      VALUES
        (
          (
            SELECT
              id
            FROM
              next_id
          ),
          ${{ type: 'varchar', value: options.config.yaml }},
          ${{ type: 'json', value: options.config.plan }},
          ${{ type: 'varchar', value: storage.SyncRuleState.PROCESSING }},
          CONCAT(
            ${{ type: 'varchar', value: this.replicationStreamNamePrefix }},
            (
              SELECT
                id
              FROM
                next_id
            ),
            '_',
            ${{ type: 'varchar', value: crypto.randomBytes(2).toString('hex') }}
          ),
          ${{ type: 'int4', value: storageVersion }},
          ${{ type: 'varchar', value: options.version_label ?? null }}
        )
      RETURNING
        *
    `
      .decoded(models.SyncRules)
      .first();

    return new PostgresPersistedReplicationStream(this.db, newSyncRulesRow!);
  }

  /**
   * Lazy-initializes storage-version-specific structures, if needed.
   */
  private async initializeStorageVersion(
    storageConfig: storage.StorageVersionConfig,
    db: lib_postgres.WrappedConnection
  ) {
    if (!storageConfig.softDeleteCurrentData) {
      return;
    }

    await db.sql`
      CREATE TABLE IF NOT EXISTS v3_current_data (
        group_id integer NOT NULL,
        source_table TEXT NOT NULL,
        source_key bytea NOT NULL,
        CONSTRAINT unique_v3_current_data_id PRIMARY KEY (group_id, source_table, source_key),
        buckets jsonb NOT NULL,
        data bytea NOT NULL,
        lookups bytea[] NOT NULL,
        pending_delete BIGINT NULL
      )
    `.execute();

    await db.sql`
      CREATE INDEX IF NOT EXISTS v3_current_data_pending_deletes ON v3_current_data (group_id, pending_delete)
      WHERE
        pending_delete IS NOT NULL
    `.execute();
  }

  async restartReplication(replicationStreamId: number): Promise<void> {
    await this.db.transaction(async (db) => {
      // Protect the absence of pending work as well as existing rows. Deployments and activation
      // take ROW EXCLUSIVE locks, so neither can change the decision before recovery commits.
      await db.sql`LOCK TABLE sync_rules IN SHARE ROW EXCLUSIVE MODE`.execute();
      const rows = await db.sql`
        SELECT
          *
        FROM
          sync_rules
        WHERE
          state IN (
            ${{ value: storage.SyncRuleState.PROCESSING, type: 'varchar' }},
            ${{ value: storage.SyncRuleState.ACTIVE, type: 'varchar' }},
            ${{ value: storage.SyncRuleState.ERRORED, type: 'varchar' }}
          )
        ORDER BY
          id DESC
      `
        .decoded(models.SyncRules)
        .rows();
      const next = rows.find((row) => row.state === storage.SyncRuleState.PROCESSING);
      const active = rows.find(
        (row) => row.state === storage.SyncRuleState.ACTIVE || row.state === storage.SyncRuleState.ERRORED
      );

      if (next?.id === replicationStreamId) {
        // Replace the failed pending stream only while it is still the current deployment.
        await this.updateSyncRulesInTransaction(this.resolvedSyncConfigFromRow(next).content.asUpdateOptions(), db);
      } else if (active?.id === replicationStreamId) {
        if (next == null) {
          await this.updateSyncRulesInTransaction(this.resolvedSyncConfigFromRow(active).content.asUpdateOptions(), db);
        }
        // Keep serving the old data, but stop replication. An existing newer deployment takes
        // precedence over recovery and must remain eligible to activate.
        await db.sql`
          UPDATE sync_rules
          SET
            state = ${{ value: storage.SyncRuleState.ERRORED, type: 'varchar' }}
          WHERE
            id = ${{ value: active.id, type: 'int4' }}
            AND state = ${{ value: storage.SyncRuleState.ACTIVE, type: 'varchar' }}
        `.execute();
      }
    });
  }

  async getActiveSyncConfig(): Promise<storage.ResolvedSyncConfig | null> {
    const [activeRow] = await this.loadSyncRules([storage.SyncRuleState.ACTIVE, storage.SyncRuleState.ERRORED], 1);
    if (!activeRow) {
      return null;
    }

    return this.resolvedSyncConfigFromRow(activeRow, { cacheActiveStorage: true });
  }

  /**
   * Load the rows in the given states, newest first.
   *
   * This is called on every replicator refresh, so it must not download `content` and `sync_plan` each time.
   */
  private async loadSyncRules(
    states: storage.SyncRuleState[],
    limit: number | null = null
  ): Promise<models.SyncRulesDecoded[]> {
    // Keep a snapshot of the cache across the query: another poll may evict entries while this one is in flight.
    const cachedConfigs = new Map(this.syncConfigContentCache);
    const rows = await this.db.sql`
      WITH
        cached_slots AS (
          SELECT
            json_array_elements_text(${{ value: JSON.stringify([...cachedConfigs.keys()]), type: 'varchar' }}::json)
        )
      SELECT
        id,
        state,
        snapshot_done,
        snapshot_lsn,
        last_checkpoint,
        last_checkpoint_lsn,
        no_checkpoint_before,
        slot_name,
        last_checkpoint_ts,
        last_keepalive_ts,
        last_fatal_error,
        keepalive_op,
        storage_version,
        version_label,
        CASE
          WHEN slot_name IN (
            SELECT
              *
            FROM
              cached_slots
          ) THEN ''
          ELSE content
        END AS content,
        CASE
          WHEN slot_name IN (
            SELECT
              *
            FROM
              cached_slots
          ) THEN NULL
          ELSE sync_plan
        END AS sync_plan
      FROM
        sync_rules
      WHERE
        state IN (
          SELECT
            json_array_elements_text(${{ value: JSON.stringify(states), type: 'varchar' }}::json)
        )
      ORDER BY
        id DESC
      LIMIT
        ${{ value: limit, type: 'int4' }}
    `
      .decoded(models.SyncRules)
      .rows()
      .catch((error: unknown) => {
        // Teardown also reads storage before migrations. Older rows may lack optional columns.
        if (error instanceof Error && error.name === 'PgError.42703') {
          return this.db.sql`
            SELECT
              *
            FROM
              sync_rules
            WHERE
              state IN (
                SELECT
                  json_array_elements_text(${{ value: JSON.stringify(states), type: 'varchar' }}::json)
              )
            ORDER BY
              id DESC
            LIMIT
              ${{ value: limit, type: 'int4' }}
          `
            .decoded(models.SyncRules)
            .rows();
        }
        throw error;
      });

    for (const row of rows) {
      const cached = cachedConfigs.get(row.slot_name);
      if (cached != null) {
        Object.assign(row, cached);
      } else {
        this.syncConfigContentCache.set(row.slot_name, { content: row.content, sync_plan: row.sync_plan });
        if (this.syncConfigContentCache.size > MAX_CACHED_SYNC_CONFIGS) {
          this.syncConfigContentCache.delete(this.syncConfigContentCache.keys().next().value!);
        }
      }
    }
    return rows;
  }

  async getDeployingSyncConfig(): Promise<storage.ResolvedSyncConfig | null> {
    const row = await this.db.sql`
      SELECT
        *
      FROM
        sync_rules
      WHERE
        state = ${{ value: storage.SyncRuleState.PROCESSING, type: 'varchar' }}
      ORDER BY
        id DESC
      LIMIT
        1
    `
      .decoded(models.SyncRules)
      .first();

    return row == null ? null : this.resolvedSyncConfigFromRow(row);
  }

  async getReplicatingReplicationStreams(): Promise<storage.PersistedReplicationStream[]> {
    const rows = await this.loadSyncRules([storage.SyncRuleState.ACTIVE, storage.SyncRuleState.PROCESSING]);
    return rows.map((row) => new PostgresPersistedReplicationStream(this.db, row));
  }

  async getStoppedReplicationStreams(): Promise<storage.PersistedReplicationStream[]> {
    const rows = await this.loadSyncRules([storage.SyncRuleState.STOP]);
    return rows.map((row) => new PostgresPersistedReplicationStream(this.db, row));
  }

  private resolvedSyncConfigFromRow(
    row: models.SyncRulesDecoded,
    options: { cacheActiveStorage?: boolean } = {}
  ): storage.ResolvedSyncConfig {
    const stream = new PostgresPersistedReplicationStream(this.db, row);
    const content = stream.syncConfigContent[0];
    const thisFactory = this;

    return {
      content,
      replicationStream: stream,
      get storage() {
        // It is important that this instance is cached.
        // Not for the instance construction itself, but to ensure that internal caches on the instance
        // are re-used properly.
        if (options.cacheActiveStorage) {
          const activeStorageCache = thisFactory.activeStorageCache;
          if (activeStorageCache?.replicationStreamId == stream.replicationStreamId) {
            return activeStorageCache;
          }
        }

        const instance = thisFactory.getInstance(stream);
        if (options.cacheActiveStorage) {
          thisFactory.activeStorageCache = instance;
        }
        return instance;
      }
    };
  }
}
