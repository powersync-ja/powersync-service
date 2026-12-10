import { configFile } from '@powersync/service-types';
import { CompoundKeyCollector } from '../../auth/CompoundKeyCollector.js';
import { KeyStore } from '../../auth/KeyStore.js';

export enum ServiceRunner {
  UNIFIED = 'unified',
  API = 'api',
  SYNC = 'sync'
}

export type RunnerConfig = {
  config_path?: string;
  config_base64?: string;
  sync_config_base64?: string;
};

export type MigrationContext = {
  runner_config: RunnerConfig;
};

export type Runner = (config: RunnerConfig) => Promise<void>;

/**
 * Sync config supplied through service configuration: a filesystem path, Base64 input, or inline YAML.
 * This excludes configs submitted through the deployment API; `present: false` selects API-managed mode.
 */
export type SyncRulesConfig = {
  present: boolean;
  version_label?: string;
  content?: string;
  path?: string;
  exit_on_error: boolean;
};

export type ResolvedPowerSyncConfig = {
  base_config: configFile.PowerSyncConfig;
  connections?: configFile.GenericDataSourceConfig[];
  storage: configFile.GenericStorageConfig;
  client_keystore: KeyStore<CompoundKeyCollector>;
  port: number;
  sync_rules: SyncRulesConfig;
  api_tokens: string[];
  data_compression: { enabled: boolean };
  jwt_audiences: string[];
  token_max_expiration: string;
  metadata: Record<string, string>;
  migrations?: {
    disable_auto_migration?: boolean;
  };

  telemetry: {
    prometheus_port?: number;
    disable_telemetry_sharing: boolean;
    internal_service_endpoint: string;
  };

  api_parameters: {
    max_concurrent_connections: number;
    max_data_fetch_concurrency: number;
    max_buckets_per_connection: number;
    max_parameter_query_results: number;
    checkpoint_request_retention_minutes: number;
    bucket_count_cache_ttl_minutes: number;
  };

  /** Prefix for postgres replication slot names, as well as replication stream names. */
  slot_name_prefix: string;

  healthcheck: {
    probes: {
      use_filesystem: boolean;
      use_http: boolean;
      /**
       * @deprecated This maintains backwards compatibility with the legacy default.
       * Explicit probe configuration should be used instead.
       */
      use_legacy: boolean;
    };
  };

  parameters: Record<string, number | string | boolean | null>;
};
