# @powersync/service-types

## 0.22.1

### Patch Changes

- c0dfa65: Include compiled JavaScript and TypeScript declarations in published packages when packing with pnpm 12.

## 0.22.0

### Minor Changes

- 4d8334d: Add `/api/admin/v1/validate-token` endpoint, which checks a client token and returns why it's rejected.

## 0.21.0

### Minor Changes

- 85c5e12: Add `powersync_sync_connections_total` to track sync stream close outcomes and setup rejections across HTTP and RSocket.

### Patch Changes

- 574ddbd: Change license from FSL to Apache-2.0

## 0.20.0

### Minor Changes

- 44ce423: Add `config.source_table_options` to edition 3 sync configs, including MongoDB pre-filtering expressions. Generate editor schemas with examples and report validation errors at their YAML source locations.

  MongoDB replication pre-filtering is not supported in the Open Edition; unsupported configurations report `PSYNC_S1348`. For example:

  ```yaml
  config:
    edition: 3
    source_table_options:
      orders:
        mongodb_filter_expression:
          $and:
            - $eq: ['$$doc.active', true]
            - $in: ['$$doc.status', ['pending', 'shipped']]
  streams:
    orders:
      query: SELECT * FROM orders
  ```

  Validation and deployment reject filters when the feature is unavailable. Parsing accepts an optional map of connection tags to connection types, rejecting MongoDB pre-filtering expressions on known non-MongoDB sources. Unknown connections or missing connection metadata produce advisory warnings. The service supplies connection metadata during validation, deployment, and filesystem loading. Filesystem-loaded sync configs also run source-capability checks. With `exit_on_error` disabled, configs remain available to diagnostics. Changing source-table options requires replacement processing when deploying a new sync config.

  Source capability validation returns structured `ValidationDiagnostic` entries, allowing multiple fatal issues and
  advisory warnings. Deployment and reprocessing reject fatal diagnostics while validation continues collecting
  independent findings. Existing `ReplicationError` consumers retain the same diagnostic shape.

- 51a1a89: Add `sync_config_source` and `ServiceInfo` to `DiagnosticsResponse`.

## 0.19.0

### Minor Changes

- 5078032: Change the default MongoDB storage version from 2 to 4.

## 0.18.0

### Minor Changes

- 33a3c23: Add optional version_label for sync configs.

### Patch Changes

- fccdff2: Add object storage metrics, and storage metrics split by sync config.
- 4e4063b: Optimize runtime type checks, closes https://github.com/powersync-ja/powersync-service/issues/771.
- 4037e8f: Add storage.default_storage_version config option.

## 0.17.0

### Minor Changes

- 2189250: Add `/sync/checkpoint-request` for client-supplied checkpoint request ids, previously called write checkpoint ids. The route returns the stored `checkpoint_request_id`, storage now treats managed request ids as monotonic per user/client, custom checkpoint request ids continue to use the existing `checkpoint` field for backwards compatibility, and `checkpoint_requested_at` metadata lets compact jobs remove expired request-derived checkpoint records.

  This release includes storage migrations for the checkpoint request metadata. Self-hosters should run migrations as part of the upgrade.

## 0.16.1

### Patch Changes

- c2edf86: Add `api.parameters.bucket_count_cache_ttl_minutes` configuration option.

## 0.16.0

### Minor Changes

- a91a08f: [Experimental] Enable incremental reprocessing for MongoDB source + MongoDB storage. This includes significant changes to the v3 storage format.

## 0.15.2

### Patch Changes

- ad9ea06: Fix typo to allow P-521 EC curves in JWKs.
- 040fffd: Improve consistency of logs and error messages

## 0.15.1

### Patch Changes

- 41875f7: Detect WAL slot invalidation mid-snapshot, warn on WAL budget depletion, block futile retries, and surface WAL budget in the diagnostics API.

## 0.15.0

### Minor Changes

- 0998251: For errors related to a sync configuration, report a source offset.
- c683322: Renamed `sync_rules` to `sync_config` in the PowerSync service configuration. The old `sync_rules` field is deprecated but still supported for backwards compatibility.

## 0.14.0

### Minor Changes

- a02cc58: Add config options to set logging level and log entry format

## 0.13.3

### Patch Changes

- dc696b1: Clear replication errors when any replication progress has been made.

## 0.13.2

### Patch Changes

- 57f7660: General client connections analytics added

## 0.13.1

### Patch Changes

- 80fd68b: Add SDK usage reporting support.
- 88982d9: Migrate to trusted publishing

## 0.13.0

### Minor Changes

- 86807d0: Support gzip and zstd compression in http streams.

### Patch Changes

- f56acce: Enable permessage-deflate for websockets.
- 060b829: Update license abbreviation to FSL-1.1-ALv2.

## 0.12.1

### Patch Changes

- ba1ceef: Remove unused dev config.

## 0.12.0

### Minor Changes

- 0ccd470: Add powersync_replication_lag_seconds metric

## 0.11.0

### Minor Changes

- c672380: Added JSON schema export for base PowerSyncConfig
- ca0a566: Added healthcheck types to PowerSyncConfig

## 0.10.0

### Minor Changes

- d1b83ce: Refactored Metrics to use a MetricsEngine which is telemetry framework agnostic.

## 0.9.0

### Minor Changes

- ba7baeb: Make some service limits configurable.

## 0.8.0

### Minor Changes

- 4b43cdb: Exit replication process when sync rules are not valid; configurable with a new `sync_rules.exit_on_error` option.

## 0.7.1

### Patch Changes

- 8675236: Minor config changes.

## 0.7.0

### Minor Changes

- fea550f: Moved MongoDB sync bucket storage implementation to the MongoDB module.

## 0.6.0

### Minor Changes

- 0bf1309: Add ECDSA support for JWTs

## 0.5.0

### Minor Changes

- ebc62ff: Add EdDSA support for JWTs.

## 0.4.0

### Minor Changes

- 35c267f: Add "supabase_jwt_secret" config option to simplify static Supabase auth.

## 0.3.0

### Minor Changes

- 57bd18b: - Introduced modules to the powersync service architecture
  - Core functionality has been moved to "engine" classes. Modules can register additional functionality with these engines.
  - The sync API functionality used by the routes has been abstracted to an interface. API routes are now managed by the RouterEngine.
  - Replication is managed by the ReplicationEngine and new replication data sources can be registered to the engine by modules.
  - Refactored existing Postgres replication as a module.
  - Removed Postgres specific code from the core service packages.

### Patch Changes

- 57bd18b: Updates from Replication events changes

## 0.2.0

### Minor Changes

- c9ad713: Removed unused development routes

## 0.1.0

### Minor Changes

- 3d9feb2: Added the ability to capture anonymous usage metrics

## 0.0.2

### Patch Changes

- 285f368: Initial public release
