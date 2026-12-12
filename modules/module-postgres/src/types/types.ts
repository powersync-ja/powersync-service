import * as lib_postgres from '@powersync/lib-service-postgres';
import { ErrorCode, ServiceError } from '@powersync/lib-services-framework';
import * as service_types from '@powersync/service-types';
import * as t from 'ts-codec';

// Maintain backwards compatibility by exporting these
export const validatePort = lib_postgres.validatePort;
export const baseUri = lib_postgres.baseUri;
export interface NormalizedPostgresConnectionConfig extends lib_postgres.NormalizedBasePostgresConnectionConfig {
  snapshot_socket_timeout_ms?: number | undefined;
  slot_failover?: boolean | undefined;
  replica_identity_full_use_primary_key?: boolean | undefined;
}
export const POSTGRES_CONNECTION_TYPE = lib_postgres.POSTGRES_CONNECTION_TYPE;

export const PostgresConnectionConfig = service_types.configFile.DataSourceConfig.and(
  lib_postgres.BasePostgresConnectionConfig
).and(
  t.object({
    /**
     * Idle timeout in seconds for snapshot connection sockets.
     *
     * Defaults to 30 seconds. When the storage cannot keep up with the snapshot,
     * a storage flush can stall the snapshot loop for longer than this, killing
     * the source connection mid-snapshot. Raising the timeout gives the source
     * connection more slack under storage backpressure.
     */
    snapshot_socket_timeout: t.number.optional(),
    /**
     * Interval in seconds between source connection heartbeats. Null or omitted uses the default.
     */
    heartbeat_interval_seconds: service_types.orNull(t.number).optional(),
    /**
     * Whether to enable logical replication slot failover (PostgreSQL 17+).
     *
     * This only affects new replication slots, and is disabled by default.
     *
     * @see {@link https://www.postgresql.org/docs/current/logical-replication-failover.html}
     */
    slot_failover: t.boolean.optional(),
    /**
     * Whether to use the primary key columns as the replica id for tables with
     * `REPLICA IDENTITY FULL` that have a primary key.
     *
     * By default, `REPLICA IDENTITY FULL` uses all columns as the replica id, so any column
     * change (add, drop, rename, retype) changes the replica id and triggers a full re-snapshot
     * of the table, and every UPDATE is replicated as a delete+insert pair. When enabled and the
     * table has a primary key, the primary key is used as the replica id instead while still
     * receiving complete rows from Postgres, avoiding both issues.
     *
     * Tables without a primary key are unaffected. Note that if the primary key of such a table
     * is changed while streaming, the change is only detected when Postgres sends a new relation
     * message, which may require manual intervention to fully recover.
     *
     * Enabling this on an existing deployment changes the replica id of affected tables, so each
     * `REPLICA IDENTITY FULL` table with a primary key is re-snapshotted once.
     */
    replica_identity_full_use_primary_key: t.boolean.optional()
  })
);

/**
 * Config input specified when starting services
 */
export type PostgresConnectionConfig = t.Decoded<typeof PostgresConnectionConfig>;

/**
 * Resolved version of {@link PostgresConnectionConfig}
 */
export type ResolvedConnectionConfig = PostgresConnectionConfig &
  NormalizedPostgresConnectionConfig & {
    heartbeat_interval_seconds: number;
  };

export function isPostgresConfig(
  config: service_types.configFile.DataSourceConfig
): config is PostgresConnectionConfig {
  return config.type == lib_postgres.POSTGRES_CONNECTION_TYPE;
}

/**
 * Validate and normalize connection options.
 *
 * Returns destructured options.
 */
export function normalizeConnectionConfig(options: PostgresConnectionConfig) {
  return {
    ...lib_postgres.normalizeConnectionConfig(options),
    snapshot_socket_timeout_ms: lib_postgres.parseConnectTimeout(options.snapshot_socket_timeout, undefined),
    heartbeat_interval_seconds: normalizeHeartbeatInterval(options.heartbeat_interval_seconds),
    slot_failover: options.slot_failover ?? false,
    replica_identity_full_use_primary_key: options.replica_identity_full_use_primary_key ?? false
  } satisfies NormalizedPostgresConnectionConfig & { heartbeat_interval_seconds: number };
}

const DEFAULT_PING_INTERVAL_SECONDS = 60;
const MIN_PING_INTERVAL_SECONDS = 5;
const MAX_PING_INTERVAL_SECONDS = 60;

function normalizeHeartbeatInterval(value: number | null | undefined): number {
  if (value == null) {
    return DEFAULT_PING_INTERVAL_SECONDS;
  }
  if (!Number.isFinite(value) || value < MIN_PING_INTERVAL_SECONDS || value > MAX_PING_INTERVAL_SECONDS) {
    throw new ServiceError(
      ErrorCode.PSYNC_S1109,
      `Postgres connection: heartbeat_interval_seconds must be between ${MIN_PING_INTERVAL_SECONDS} and ${MAX_PING_INTERVAL_SECONDS} seconds`
    );
  }
  return value;
}
