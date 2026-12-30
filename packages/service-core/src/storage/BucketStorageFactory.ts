import { BaseObserver, logger } from '@powersync/lib-services-framework';
import {
  parseSyncConfig,
  PrecompiledSyncConfig,
  SerializedSyncPlan as RawSerializedSyncPlan,
  SerializedCompatibilityContext,
  serializeSyncPlan,
  SyncConfigWithErrors
} from '@powersync/service-sync-rules';
import { ReplicationError, ValidationDiagnostic } from '@powersync/service-types';
import type { MigrationGuard } from '../migrations/PowerSyncMigrationManager.js';
import { syncConfigYamlErrorToReplicationError } from '../util/errors.js';
import { PersistedReplicationStream } from './PersistedReplicationStream.js';
import { PersistedSyncConfigContent } from './PersistedSyncConfigContent.js';
import { ReplicationEventPayload } from './ReplicationEventPayload.js';
import { ReplicationLock } from './ReplicationLock.js';
import { ReportStorage } from './ReportStorage.js';
import { SyncRulesBucketStorage } from './SyncRulesBucketStorage.js';

export interface BucketStorageFactoryOptions {
  /**
   * Required for service-managed storage. Standalone factories used by migrations and test fixtures can omit it.
   */
  migrations?: MigrationGuard;
}

/**
 * Represents a configured storage provider.
 *
 * The provider can handle multiple replication streams concurrently, each with their own storage.
 * This is to handle replication of a new version of sync config, while the old replication stream is still active.
 *
 * Storage APIs for a specific replication stream are provided by the `SyncRulesBucketStorage` instances.
 */
export abstract class BucketStorageFactory<Stream extends PersistedReplicationStream = PersistedReplicationStream>
  extends BaseObserver<BucketStorageFactoryListener>
  implements AsyncDisposable
{
  protected constructor(private readonly factoryOptions: BucketStorageFactoryOptions) {
    super();
  }

  /**
   * Update sync config from configuration, if changed.
   */
  async configureSyncRules(
    options: UpdateSyncRulesOptions
  ): Promise<{ updated: boolean; persisted_sync_rules?: Stream; lock?: ReplicationLock }> {
    // Verify the schema before the lookups, which can fail themselves on unmigrated storage.
    await this.factoryOptions.migrations?.ensureMigrations();
    const deploying = await this.getDeployingSyncConfig();
    const active = await this.getActiveSyncConfig();

    if (
      deploying?.content.sync_rules_content == options.config.yaml &&
      deploying.content.version_label == options.version_label
    ) {
      logger.info('Sync config unchanged');
      return { updated: false };
    } else if (
      deploying == null &&
      active?.content.sync_rules_content == options.config.yaml &&
      active.content.version_label == options.version_label
    ) {
      logger.info('Sync config unchanged');
      return { updated: false };
    } else {
      logger.info('Sync config updated');
      const persisted_sync_rules = await this.persistSyncConfig(options);
      return { updated: true, persisted_sync_rules, lock: persisted_sync_rules.current_lock ?? undefined };
    }
  }

  /**
   * Get a storage instance to query sync data for specific sync config.
   */
  abstract getInstance(
    replicationStream: PersistedReplicationStream,
    options?: GetIntanceOptions
  ): SyncRulesBucketStorage;

  /**
   * Deploy a compiled sync config after checking storage migrations with the configured guard.
   * This always requests a deployment. Use {@link configureSyncRules} to skip an unchanged config.
   */
  async updateSyncRules(options: UpdateSyncRulesOptions): Promise<Stream> {
    await this.factoryOptions.migrations?.ensureMigrations();
    return this.persistSyncConfig(options);
  }

  /**
   * Write the compiled config using the storage backend and return the stream that will process it.
   * {@link updateSyncRules} and {@link configureSyncRules} verify migrations before calling this hook.
   */
  protected abstract persistSyncConfig(options: UpdateSyncRulesOptions): Promise<Stream>;

  /**
   * Stop pending processing atomically, preserving active configs. Used for rejected startup submissions.
   */
  abstract stopProcessingSyncConfigs(): Promise<void>;

  /**
   * Indicate that a slot was removed, and we should re-sync by creating
   * a new replication stream.
   *
   * This is roughly the same as deploying a new version of the current sync
   * config, but also accounts for cases where the current sync config is not
   * the latest one.
   *
   * Recovery of the active config must atomically recheck pending work and create its replacement,
   * preserving any newer pending deployment rather than superseding it with the active config.
   * Replication should be restarted after this.
   */
  abstract restartReplication(replicationStreamId: number): Promise<void>;

  /**
   * Get the sync config and storage used for querying.
   */
  abstract getActiveSyncConfig(): Promise<ResolvedSyncConfig | null>;

  /**
   * Get the sync config and storage that is still deploying.
   */
  abstract getDeployingSyncConfig(): Promise<ResolvedSyncConfig | null>;

  /**
   * Get all replication streams currently replicating.
   */
  abstract getReplicatingReplicationStreams(): Promise<PersistedReplicationStream[]>;

  /**
   * Get all replication streams stopped but not terminated yet.
   */
  abstract getStoppedReplicationStreams(): Promise<PersistedReplicationStream[]>;

  /**
   * Get storage size of active replication stream.
   */
  abstract getStorageMetrics(): Promise<StorageMetrics>;

  /**
   * Get the unique identifier for this instance of Powersync.
   */
  abstract getPowerSyncInstanceId(): Promise<string>;

  /**
   * Get a unique identifier for the system used for storage.
   */
  abstract getSystemIdentifier(): Promise<BucketStorageSystemIdentifier>;

  async [Symbol.asyncDispose](): Promise<void> {
    await this.iterateAsyncListeners(async (listener) => listener.beforeDispose?.());
  }
}

export interface BucketStorageFactoryListener {
  /** Release owned resources before the factory closes its database connections. */
  beforeDispose: () => Promise<void>;
  syncStorageCreated: (storage: SyncRulesBucketStorage) => void;
  replicationEvent: (event: ReplicationEventPayload) => void;
}

export interface ResolvedSyncConfig {
  content: PersistedSyncConfigContent;
  replicationStream: PersistedReplicationStream;
  storage: SyncRulesBucketStorage;
}

export interface StorageMetrics {
  /**
   * Size of operations (bucket_data)
   */
  operations_size_bytes: number;

  /**
   * Size of parameter storage.
   *
   * Replication storage -> raw data as received from Postgres.
   */
  parameters_size_bytes: number;

  /**
   * Size of current_data.
   */
  replication_size_bytes: number;

  /**
   * Size of active object-storage references, such as S3 bucket-data objects.
   */
  object_storage_size_bytes?: number;

  /**
   * Per-sync-config storage sizes, when the storage backend can provide them.
   */
  sync_config_metrics?: StorageSyncConfigMetrics[];
}

export interface StorageSyncConfigMetrics {
  sync_config_id: string;
  sync_config_state: string;
  /** Optional operator-supplied label identifying this sync config version. */
  version_label?: string;
  attributed_bucket_data_bytes: number;
  attributed_parameter_indexes_bytes: number;
  attributed_source_records_bytes: number;
  attributed_object_storage_bytes: number;
}

/**
 * Sync config content and its compiled representation, shared by startup validation and deployment.
 * Validation errors are retained in parsed even when the config cannot be deployed.
 */
export interface CompiledSyncConfig {
  yaml: string;
  /**
   * The serialized sync plan for the sync configuration, or `null` for configurations not using the Sync Streams
   * compiler.
   */
  plan: SerializedSyncPlan | null;

  /**
   * Parsed sync config, primarily to generate a definition mapping.
   * Not persisted, and the defaultSchema used for parsing is not relevant.
   */
  parsed: SyncConfigWithErrors;
}

export interface UpdateSyncRulesOptions {
  /** Optional operator-supplied label identifying this deployed sync config version. */
  version_label?: string;
  config: CompiledSyncConfig;
  lock?: boolean;
  storageVersion?: number;

  /**
   * Start a replacement replication stream instead of incrementally reprocessing a
   * compatible active stream. Used when the current stream needs a full reprocess.
   */
  forceNewReplicationStream?: boolean;

  /**
   * Only relevant if the result is used. This does not affect the persisted config.
   */
  defaultSchema?: string;
}

export interface SerializedSyncPlan {
  /**
   * The serialized plan, from {@link serializeSyncPlan}.
   */
  plan: RawSerializedSyncPlan;
  compatibility: SerializedCompatibilityContext;
  /**
   * Raw event SQL persisted as a compatibility mirror for compiled {@link plan} events.
   *
   * Compiled events are an additive plan field. Older services ignore that field and restore these descriptors through
   * the legacy evaluator. Keep dual-writing this field until a future plan version explicitly removes that support.
   */
  eventDescriptors: Record<string, string[]>;
  errors?: ReplicationError[];
}

export function updateSyncRulesFromYaml(
  content: string,
  options?: Omit<UpdateSyncRulesOptions, 'config'> & { validate?: boolean }
): UpdateSyncRulesOptions {
  const { validate, ...updateOptions } = options ?? {};
  const config = parseSyncConfig(content, {
    // No schema-based validation at this point
    schema: undefined,
    defaultSchema: options?.defaultSchema ?? 'not_applicable', // Not needed for validation
    throwOnError: validate ?? false
  });

  return updateSyncRulesFromConfig(config, updateOptions);
}

export function updateSyncRulesFromConfig(
  parsed: SyncConfigWithErrors,
  options?: Omit<UpdateSyncRulesOptions, 'config'>
): UpdateSyncRulesOptions {
  let plan: SerializedSyncPlan | null = null;
  const { config, errors } = parsed;
  if (config instanceof PrecompiledSyncConfig) {
    const eventDescriptors: Record<string, string[]> = {};
    for (const event of config.plan.events) {
      eventDescriptors[event.name] = event.sourceQueries.map((query) => query.sql);
    }

    plan = {
      compatibility: config.compatibility.serialize(),
      plan: serializeSyncPlan(config.plan),
      // Dual-write raw SQL so older services can ignore additive compiled plan events without losing event behavior.
      eventDescriptors,
      errors: errors.map((e) => syncConfigYamlErrorToReplicationError(e))
    };
  }

  return { config: { yaml: config.content, plan, parsed }, ...options };
}

/**
 * Log parser errors and warnings from a parsed config, or combined parsing and source-capability
 * diagnostics from SyncConfigEngine. Use when loading or deploying a sync config so operators see
 * diagnostics in service logs as well as API responses. Fatal diagnostics are logged at error level;
 * warnings remain advisory. Uses the supplied logger or the service logger by default.
 */
export function logSyncConfigErrors(
  result: SyncConfigWithErrors | ValidationDiagnostic[],
  log: typeof logger = logger
) {
  const diagnostics = Array.isArray(result)
    ? result
    : result.errors.map((error) => ({ level: error.type, message: error.message }));
  for (const diagnostic of diagnostics) {
    if (diagnostic.level == 'warning') {
      log.warn(`Sync config warning: ${diagnostic.message}`);
    } else {
      log.error(`Sync config error: ${diagnostic.message}`);
    }
  }
}

export interface GetIntanceOptions {
  /**
   * The job lease, including a lease acquired during initial configuration.
   * Required for writing; optional for reading.
   */
  replicationLock?: ReplicationLock;
  /**
   * Set to true to skip trigger any events for creating the instance.
   *
   * This is used when creating the instance only for clearing data.
   *
   * When this is used, note that some functionality such as write checkpoint mode
   * may not be configured correctly.
   */
  skipLifecycleHooks?: boolean;
}

export interface BucketStorageSystemIdentifier {
  /**
   * A unique identifier for the system used for storage.
   * For Postgres this can be the cluster `system_identifier` and database name.
   * For MongoDB this can be the replica set name.
   */
  id: string;
  /**
   * A unique type for the storage implementation.
   * e.g. `mongodb`, `postgresql`.
   */
  type: string;
}

/**
 * Helper for tests.
 * This is not in the `service-core-tests` package in order for storage modules
 * to provide relevant factories without requiring `service-core-tests` as a direct dependency.
 */
export interface TestStorageOptions {
  /**
   * By default, collections are only cleared/
   * Setting this to true will drop the collections completely.
   */
  dropAll?: boolean;

  doNotClear?: boolean;
}
export type TestStorageFactory = (options?: TestStorageOptions) => Promise<BucketStorageFactory>;
export type TestReportStorageFactory = (options?: TestStorageOptions) => Promise<ReportStorage>;

export interface TestStorageConfig {
  factory: TestStorageFactory;
  tableIdStrings: boolean;
  storageVersion?: number;
  compressedBucketStorage?: boolean;
}
