# @powersync/service-core

## 1.32.4

### Patch Changes

- c0dfa65: Include compiled JavaScript and TypeScript declarations in published packages when packing with pnpm 12.
- Updated dependencies [c0dfa65]
  - @powersync/service-types@0.22.1

## 1.32.3

### Patch Changes

- b639ca8: Warn on failure to load the optional Rust addon and continue service initialization without it. Features that explicitly require Rust evaluation still fail if the addon is unavailable.
- Updated dependencies [c7915d8]
- Updated dependencies [3348425]
  - @powersync/service-rsocket-router@0.3.7
  - @powersync/service-sync-rules@0.45.6
  - @powersync/lib-services-framework@0.10.12

## 1.32.2

### Patch Changes

- 2c5a8a3: Fix overly-strict migration check that rejected state for instances that previously upgraded from v1.15.8.
- Updated dependencies [2c5a8a3]
  - @powersync/lib-services-framework@0.10.11
  - @powersync/service-rsocket-router@0.3.6

## 1.32.1

### Patch Changes

- 9b9844f: Upgrade `fastify`
- Updated dependencies [c0b7e6a]
  - @powersync/service-sync-rules@0.45.5
  - @powersync/lib-services-framework@0.10.10
  - @powersync/service-rsocket-router@0.3.5

## 1.32.0

### Minor Changes

- 4d8334d: Add `/api/admin/v1/validate-token` endpoint, which checks a client token and returns why it's rejected.
- e4f7204: Update mongodb driver to 7.10.0.

### Patch Changes

- e72e251: Restructure http response batching, which can reduce the number of individual HTTP 2 frames.
- 4fe0c64: Bump Node.js to 24.24.0 and Alpine base image to 3.25.
- adbe85a: Coordinate MongoDB snapshot and change stream fetch sizes with the storage replication batch profile, requesting twice the storage input row-count target per source fetch.
- 32e22cb: Check storage migrations before deploying a new sync config, reprocessing a sync config, or starting a replication job. Report pending, unreadable, and inconsistent migration history with distinct error codes. Existing replication jobs continue receiving heartbeats while new jobs wait.
- Updated dependencies [4d8334d]
- Updated dependencies [32e22cb]
- Updated dependencies [e4f7204]
  - @powersync/service-types@0.22.0
  - @powersync/lib-services-framework@0.10.9
  - @powersync/service-rsocket-router@0.3.4
  - @powersync/service-sync-rules@0.45.4

## 1.31.1

## 1.31.0

### Minor Changes

- 88f65dd: Add `rust_evaluation` option to MongoDB storage configurations. When set to `force`, replicated rows are processed through an experimental Rust implementation of Sync Streams.

  Note that the option required incremental reprocessing and `edition: 3` Sync Streams, doesn't support most SQL functions and expressions yet and only works for MongoDB source databases.

### Patch Changes

- Updated dependencies [88f65dd]
  - @powersync/service-rust-types@0.1.1
  - @powersync/service-sync-rules@0.45.3
  - @powersync/lib-services-framework@0.10.8
  - @powersync/service-rsocket-router@0.3.3

## 1.30.0

### Patch Changes

- c47945b: Run internal storage migrations in the order of their names, instead of the order `fs.readdir` returns them in.
- Updated dependencies [67767c0]
- Updated dependencies [bc89e42]
- Updated dependencies [cf6c97d]
- Updated dependencies [1100d35]
  - @powersync/service-sync-rules@0.45.2
  - @powersync/service-rust-types@0.1.0
  - @powersync/lib-services-framework@0.10.7
  - @powersync/service-rsocket-router@0.3.2

## 1.29.1

### Patch Changes

- 9b0fce0: [MongoDB Storage] Reduce write conflicts between replication and compaction.

## 1.29.0

### Minor Changes

- baea889: [MongoDB Storage] Increase replication performance by pipelining replication work.

### Patch Changes

- de9deec: Fix reprocess endpoints returning a 500 error when the sync config file in the service configuration cannot be read by the API process.
- Updated dependencies [9bebc41]
  - @powersync/service-jsonbig@0.18.0
  - @powersync/service-sync-rules@0.45.1
  - @powersync/lib-services-framework@0.10.6
  - @powersync/service-rsocket-router@0.3.1

## 1.28.3

### Patch Changes

- 05167d9: Bump Node.js to 24.22.3

## 1.28.2

## 1.28.1

### Patch Changes

- a564bf5: [MongoDB storage] Sequential/batched metric calculations to reduce connection pool usage. Tweak idle timeout and metric cache durations.

## 1.28.0

### Minor Changes

- ebba2a3: Restructure replication in MongoDB V4 storage to avoid orphaned objects on S3.
- 85c5e12: Add `powersync_sync_connections_total` to track sync stream close outcomes and setup rejections across HTTP and RSocket.

### Patch Changes

- 17a026d: Improve the error raised when loading an unrecognized connection or storage type: the message now lists the supported types, and is raised as a `ServiceError` with code `PSYNC_S3201` instead of a plain `Error`.
- 574ddbd: Change license from FSL to Apache-2.0
- 071507a: Reject sync configs with fatal parsing or source-capability errors before they enter replication. A context-owned `SyncConfigEngine` shares one source-aware parsed config and validation result between replication startup, diagnostics, and manual reprocess guards. The engine loads filesystem, Base64, or inline input on first use and caches the result.

  With `exit_on_error: false`, a rejected startup submission stops pending processing work while preserving active replication, including when active and processing configs share a replication stream. This also stops invalid pending configs persisted by older services. Rejected content is exposed through diagnostics `deploying_sync_rules`. With `exit_on_error: true`, validation failures stop startup before storage changes. Warnings are advisory.

  API-managed deployments share validation and reject fatal submissions before storage changes. Rejected API requests do not cancel accepted pending work or create a local diagnostic overlay.

- b64957d: Improve propagation of abort errors and fix some unhandled rejections.
- Updated dependencies [7cf585d]
- Updated dependencies [574ddbd]
- Updated dependencies [070ef34]
- Updated dependencies [85c5e12]
- Updated dependencies [d951049]
- Updated dependencies [a8d5c22]
  - @powersync/service-sync-rules@0.45.0
  - @powersync/service-rsocket-router@0.3.0
  - @powersync/lib-services-framework@0.10.5
  - @powersync/service-jsonbig@0.17.14
  - @powersync/service-types@0.21.0

## 1.27.2

## 1.27.1

### Patch Changes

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

- 51a1a89: Add `service.version` and `sync_config_source` to diagnostics endpoint.
- 286b0f8: Update WebSocket and HTTP dependencies to address reported security vulnerabilities. Update the OpenTelemetry metrics exporters to remove the protobufjs dependency and include metrics security fixes.
- 57ef2f4: Report a non-fatal deprecation warning when a sync config uses legacy Sync Rules (`bucket_definitions:`). It appears in the `/api/admin/v1/diagnostics` and `/api/admin/v1/validate` responses with `level: 'warning'`, and the service now logs sync config errors and warnings when it loads or deploys a sync config.
- Updated dependencies [44ce423]
- Updated dependencies [e703ca5]
- Updated dependencies [324093e]
- Updated dependencies [286b0f8]
- Updated dependencies [51a1a89]
- Updated dependencies [57ef2f4]
- Updated dependencies [6700c71]
  - @powersync/service-sync-rules@0.44.0
  - @powersync/service-types@0.20.0
  - @powersync/lib-services-framework@0.10.4
  - @powersync/service-rsocket-router@0.2.29

## 1.27.0

### Minor Changes

- 5078032: Change the default MongoDB storage version from 2 to 4.
- b70f467: Remove global replication lock for MongoDB storage.

### Patch Changes

- 0483d4e: Merge overlapping static and dynamic bucket selections in service-core, preserving subscription metadata and priority for all storage backends. This prevents duplicate bucket operations and client checksum failures with Postgres storage.
- 28f024b: Fix errors during websocket parameter logging.
- 424bbc0: Skip chunk-merge compact for small buckets after initial replication.
- c60db6e: Mark legacy Sync Rules and the alpha Sync Streams implementation as `@deprecated`, and update the sync-rules README, templates, and examples to document Sync Streams first. Capitalize "Sync Streams" in log and error messages.
- a8c3f15: Fix loading storage migrations on Windows: migration scripts are now imported via file URLs, since the Node.js ESM loader rejects absolute Windows paths such as `C:\...`.
- Updated dependencies [5078032]
- Updated dependencies [e87703a]
- Updated dependencies [18f0c95]
- Updated dependencies [c60db6e]
- Updated dependencies [0483d4e]
  - @powersync/service-types@0.19.0
  - @powersync/service-sync-rules@0.43.0
  - @powersync/lib-services-framework@0.10.3
  - @powersync/service-rsocket-router@0.2.28

## 1.26.1

### Patch Changes

- f842b4e: Concurrent storage version 4 chunk-merge compaction across buckets during. Configure the shared worker limit with `storage.chunk_compaction_concurrency` (default: 4 with object storage, otherwise 2). Full compactions remain sequential within each job.
- Updated dependencies [5ae6f75]
  - @powersync/service-sync-rules@0.42.0
  - @powersync/lib-services-framework@0.10.2
  - @powersync/service-rsocket-router@0.2.27

## 1.26.0

### Minor Changes

- 189bd9e: Add storage_version: 4 as a stable storage version.
- bb08068: Compile event payload queries into serialized sync plans and evaluate them through the shared row-projection implementation. Existing event deployments use one basic, direct-projection query per physical table; filters and other advanced SQL forms are not currently documented or recommended.

  Edition 3 now validates and applies event `WHERE` clauses. Existing persisted plans and editions 1 and 2 retain the legacy behavior of ignoring filters and emit a warning; deploy a new sync config to enable compiled filtering. Remove event `WHERE` clauses before rolling the service back to an older version.

  Event evaluation now follows sync stream semantics by returning all payloads from matching queries, including overlapping exact and wildcard sources, or no payloads when filters do not match. Payload query order does not affect persisted equality. Compiled `SELECT *` payloads also include underscore-prefixed columns, matching sync streams.

- 332d649: [MongoDB Storage] Support incremental parameter compacting jobs.
- 33a3c23: Add optional version_label for sync configs.
- fccdff2: Add object storage metrics, and storage metrics split by sync config.
- 989d9e1: Scope MongoDB v3 custom write checkpoint records and reads to the stream-assigned event definition that created them. Custom checkpoint mode names the event whose id is resolved through the active sync config's persisted mapping, while event handlers copy the assigned id from replication event payloads when writing checkpoints. This keeps active and incrementally processing checkpoint events separate when their definitions change.
- 646c0de: Track replication events as MongoDB storage v3 source-table memberships so unchanged event definitions retain their assigned ids while new or changed definitions are resnapshotted during incremental reprocessing.
- 2407f71: Apply timeouts and abortSignal handling to all S3 operations. The broad timeouts can be configured using the new `storage.object_storage.defaults_mode` option, or the `AWS_DEFAULTS_MODE` environment variable. Upgrade S3 SDK to fix further timeout issues.
- a997c88: Restructure MongoDB V3 bucket compacting.

### Patch Changes

- e11c54b: Add S3 timing info for sync checkpoints.
- 0077a8d: Fix connection stall after data fetch errors.
- cc121b3: [MongoDB Storage V3] Force create new replication stream when the old one is invalidated, and fix other consistency issues with V3 replication stream updates.
- 4e4063b: Optimize runtime type checks, closes https://github.com/powersync-ja/powersync-service/issues/771.
- 10131ca: Log checkpoint_interrupted when a stream errors while fetching data.
- 4037e8f: Add storage.default_storage_version config option.
- dd7a22f: Add the sync config version label to attributed storage metrics while excluding it from shared OTLP telemetry.
- Updated dependencies [4b6a23e]
- Updated dependencies [189bd9e]
- Updated dependencies [bb08068]
- Updated dependencies [33a3c23]
- Updated dependencies [fccdff2]
- Updated dependencies [646c0de]
- Updated dependencies [4e4063b]
- Updated dependencies [4037e8f]
- Updated dependencies [3972bac]
  - @powersync/service-sync-rules@0.41.0
  - @powersync/service-types@0.18.0
  - @powersync/lib-services-framework@0.10.1
  - @powersync/service-rsocket-router@0.2.26

## 1.25.0

### Minor Changes

- 798d739: Add source-owned `SourceTable` reconciliation.

  `resolveTables()` now queries all overlapping persisted candidates and passes them to a
  source-provided reconciler that returns compatible and incompatible tables, can return
  modified compatible copies, and supplies values used for potential new records. Storage persists allowlisted
  source metadata differences but never interprets them. MongoDB v1/v3 and PostgreSQL storage were
  refactored to this candidate-first model (PostgreSQL gains a nullable `source_metadata` JSONB column
  via migration).

### Patch Changes

- 27b56cb: Optimization for generating subkey UUIDs.

## 1.24.0

### Minor Changes

- 087b61e: Configurable heartbeat_interval_seconds for MongoDB, Postgres, SQL Server.
- 2189250: Add `/sync/checkpoint-request` for client-supplied checkpoint request ids, previously called write checkpoint ids. The route returns the stored `checkpoint_request_id`, storage now treats managed request ids as monotonic per user/client, custom checkpoint request ids continue to use the existing `checkpoint` field for backwards compatibility, and `checkpoint_requested_at` metadata lets compact jobs remove expired request-derived checkpoint records.

  This release includes storage migrations for the checkpoint request metadata. Self-hosters should run migrations as part of the upgrade.

- 922f974: Add experimental support for storing bucket data chunks on S3.

### Patch Changes

- c4860c9: Improve Postgres sync throughput by reading bucket data with ordered, per-bucket index range scans that stop once the requested batch is full.
- 483415d: Clarify whether too-many-buckets log breakdowns are grouped by sync stream or legacy bucket definition, and include up
  to 100 entries.
- aab068b: [MongoDB Storage V3] Add has_clear_op field and simplify checksum queries.
- 37591e9: Lock replication slots before clearing data, preventing concurrent clearing.
- Updated dependencies [2189250]
- Updated dependencies [8daa300]
- Updated dependencies [df5663b]
- Updated dependencies [be42e25]
- Updated dependencies [cb4c627]
  - @powersync/lib-services-framework@0.10.0
  - @powersync/service-types@0.17.0
  - @powersync/service-sync-rules@0.40.0
  - @powersync/service-rsocket-router@0.2.25

## 1.23.3

### Patch Changes

- ea31f64: Potential fix and improved stack trace for 'evicted' errors.
- Updated dependencies [ea71bf3]
- Updated dependencies [edc6ed4]
  - @powersync/service-sync-rules@0.39.0
  - @powersync/lib-services-framework@0.9.8
  - @powersync/service-rsocket-router@0.2.24

## 1.23.2

### Patch Changes

- 71d4a0a: Add logs for checkpoint_complete to assist with debugging. Remove "sync lock" logs.
- e4f683d: [MongoDB Storage] Add experimental option to allow reading data from secondaries.
- 71d4a0a: Fix edge case where the service can return incomplete data. This could happen when using bucket priorities, and a checkpoint is invalidated by the compact process while syncing.
- c2edf86: Add `api.parameters.bucket_count_cache_ttl_minutes` configuration option.
- df9ab1e: Batch concurrent write checkpoint requests and increase request limits to improve throughput.
- Updated dependencies [a6ae678]
- Updated dependencies [c2edf86]
  - @powersync/service-sync-rules@0.38.1
  - @powersync/service-types@0.16.1
  - @powersync/lib-services-framework@0.9.7
  - @powersync/service-rsocket-router@0.2.23

## 1.23.1

### Patch Changes

- 7e65360: Restructure replication locks for updated sync config.

## 1.23.0

### Minor Changes

- a91a08f: [Experimental] Enable incremental reprocessing for MongoDB source + MongoDB storage. This includes significant changes to the v3 storage format.

### Patch Changes

- Updated dependencies [a91a08f]
- Updated dependencies [184c39f]
- Updated dependencies [c3f75df]
- Updated dependencies [4bd35ea]
  - @powersync/service-types@0.16.0
  - @powersync/service-sync-rules@0.38.0
  - @powersync/lib-services-framework@0.9.6
  - @powersync/service-rsocket-router@0.2.22

## 1.22.0

### Minor Changes

- e2bf1ad: [Internal] rework resolveTables to handle multiple SourceTables.
- 92cc83b: Add the experimental `unstable_sqlite_expression_engine` sync config option to evaluate Sync Streams with SQLite.
- 15e2466: [MongoDB] Support snapshotting concurrently with streaming in storage v3+.
- ebeaa3b: [Postgres] Skip storing a redundant copy of replicated rows in `current_data` for tables with `REPLICA IDENTITY FULL`.

### Patch Changes

- 17fd96b: Fix duration logs for "Processing batch"
- 6e2a57e: Refactor HydratedSyncConfig to support multiple SyncConfigs.
- ec6df9f: Add a custom Fastify error handler so uncaught errors honour the negotiated `Content-Encoding` (gzip/zstd) instead of returning a header that doesn't match the body.
- 99d33d5: Normalize socket addresses to bare hostnames before IP-range validation, so direct-IP literals with any port form are recognized as IPs.
- b116857: Resolve `!env` tags when the test client parses `powersync.yaml`, and add an optional `--env <path>` flag to load a `.env` file first.
- Updated dependencies [6e2a57e]
- Updated dependencies [99d33d5]
- Updated dependencies [cae92ce]
- Updated dependencies [5ac5345]
- Updated dependencies [15cb880]
- Updated dependencies [f2f5086]
- Updated dependencies [5b1b215]
- Updated dependencies [e2bf1ad]
- Updated dependencies [92cc83b]
- Updated dependencies [0aab0f9]
- Updated dependencies [a94b6c3]
  - @powersync/service-sync-rules@0.37.0
  - @powersync/lib-services-framework@0.9.5
  - @powersync/service-rsocket-router@0.2.21

## 1.21.0

### Minor Changes

- 01c29c3: Avoid parameter results loaded from bucket storage exceeding the configured limit.
- 6304a21: Fail early if too many parameters are requested at once.

### Patch Changes

- f20f318: Upgrade dependencies.
- 9add445: Fix initSlot phase detection for snapshot failures requiring operator intervention and add WAL budget warnings to diagnostics API.
- ad9ea06: Fix typo to allow P-521 EC curves in JWKs.
- 8afe719: When querying parameter rows, track which lookups resulted in which rows.
- cdb8993: Add `config.storage_version` configuration option.
- 7c7b525: [MongoDB] Log replication timing info per batch
- 040fffd: Improve consistency of logs and error messages
- 2b19fc3: Update first-party uuid dependencies to v14.
- Updated dependencies [f20f318]
- Updated dependencies [17503d1]
- Updated dependencies [ad9ea06]
- Updated dependencies [01c29c3]
- Updated dependencies [8afe719]
- Updated dependencies [b8f0195]
- Updated dependencies [cdb8993]
- Updated dependencies [824e229]
- Updated dependencies [040fffd]
- Updated dependencies [9e474d3]
- Updated dependencies [423822c]
- Updated dependencies [2b19fc3]
  - @powersync/service-sync-rules@0.36.0
  - @powersync/lib-services-framework@0.9.4
  - @powersync/service-types@0.15.2
  - @powersync/service-jsonbig@0.17.13
  - @powersync/service-rsocket-router@0.2.20

## 1.20.5

### Patch Changes

- 41875f7: Detect WAL slot invalidation mid-snapshot, warn on WAL budget depletion, block futile retries, and surface WAL budget in the diagnostics API.
- b6a7896: Report errors from compiled sync plans.
- 2b72c2a: Prevent premature `partial_checkpoint_complete` lines for Sync Stream subscriptions with custom priorities. These would cause checksum errors before.
- 756746c: Fix PSYNC_S2305 logging when parameter limit is exceeded.
- Updated dependencies [41875f7]
- Updated dependencies [afc9890]
- Updated dependencies [2b72c2a]
- Updated dependencies [4611a49]
- Updated dependencies [756746c]
  - @powersync/service-types@0.15.1
  - @powersync/lib-services-framework@0.9.3
  - @powersync/service-sync-rules@0.35.0
  - @powersync/service-rsocket-router@0.2.19

## 1.20.4

### Patch Changes

- df451c6: Node 24.14.0 and other dependency upgrades.
- 11b4deb: Restructure `powersync_replication_lag_seconds` metric.
- Updated dependencies [dea1e00]
- Updated dependencies [ada86f2]
  - @powersync/service-sync-rules@0.34.1
  - @powersync/lib-services-framework@0.9.2
  - @powersync/service-rsocket-router@0.2.18

## 1.20.3

## 1.20.2

### Patch Changes

- 7ee87d4: [MongoDB Storage] Add option to explicitly enable/disable parameter compacting, and improve abort behavior when compacting.
- 4c92c24: [Internal] Add a createWriter() API to replace startBatch().
- 206633f: [MongoDB Storage] Fix compact failing for buckets over 2GB in size.
- 275fd5f: Tighten Supabase URI regular expression.
- Updated dependencies [224c35e]
- Updated dependencies [acf1486]
- Updated dependencies [391c5ef]
- Updated dependencies [99de8be]
- Updated dependencies [9daf965]
- Updated dependencies [3d230c2]
- Updated dependencies [3a0627e]
- Updated dependencies [7ce1b8e]
  - @powersync/service-sync-rules@0.34.0
  - @powersync/lib-services-framework@0.9.1
  - @powersync/service-rsocket-router@0.2.17

## 1.20.1

### Patch Changes

- 8c5bb3b: [Internal] Allow using multiple BucketStorageBatch instances concurrently.
- c15efc7: [Internal] Track and propagate source on buckets and parameter indexes to storage APIs.
- e150c5c: On the `/sync/stream` endpoint, set `X-Accel-Buffering: no` to prevent nginx from buffering the long-running response.
- Updated dependencies [8c5bb3b]
- Updated dependencies [dcddcf1]
- Updated dependencies [c15efc7]
- Updated dependencies [e7152ce]
- Updated dependencies [b410924]
  - @powersync/lib-services-framework@0.9.0
  - @powersync/service-sync-rules@0.33.0
  - @powersync/service-rsocket-router@0.2.16

## 1.20.0

### Minor Changes

- 0998251: For errors related to a sync configuration, report a source offset.
- 8a4c34e: Refactor `BucketStorageFactory` and `PersistedSyncRulesContent` to be abstract classes instead of interfaces.
- c683322: Renamed `sync_rules` to `sync_config` in the PowerSync service configuration. The old `sync_rules` field is deprecated but still supported for backwards compatibility.
- 8bd83e8: Introduce storage versions.
- 83989b2: Store compiled sync plans in bucket storage.

### Patch Changes

- 65f3c89: Improve Postgres compaction performance by replacing bucket range filtering with incremental discovery and per-bucket exact-match queries, eliminating `COLLATE "C"` and `U+FFFF` sentinel usage.

  - The compactor logic is an internal refactor that improves query performance (no API change)
  - The CLI change adds validation but is a correction (prefix matching was broken/unused anyway)
  - The `CompactOptions.compactBuckets` JSDoc is a documentation-only update

  Resolves #400.

- b440093: Add detailed logging for parameter query results to improve debugging when limits are exceeded. Checkpoint logs now include the total number of parameter query results (before deduplication), and error messages show a breakdown of the top 10 sync stream definitions contributing to the count.
- Updated dependencies [0998251]
- Updated dependencies [1c45667]
- Updated dependencies [8785a3f]
- Updated dependencies [d7ff4ad]
- Updated dependencies [c683322]
- Updated dependencies [8bd83e8]
- Updated dependencies [79a9729]
- Updated dependencies [5edd95f]
  - @powersync/service-types@0.15.0
  - @powersync/service-sync-rules@0.32.0
  - @powersync/lib-services-framework@0.8.3
  - @powersync/service-rsocket-router@0.2.15

## 1.19.2

### Patch Changes

- Updated dependencies [a04252d]
  - @powersync/service-sync-rules@0.31.1
  - @powersync/lib-services-framework@0.8.2
  - @powersync/service-rsocket-router@0.2.14

## 1.19.1

### Patch Changes

- 479997b: Introduce `BaseSyncConfig` to represent SQL-based sync rules and precompiled sync plans.
- d1c2228: [MongoDB Storage] Optimize the compact job, avoiding re-compacting buckets in the same job.
- 1a1a4cc: Handle non-string JWT sub values consistently
- Updated dependencies [0e99ce0]
- Updated dependencies [479997b]
  - @powersync/service-sync-rules@0.31.0
  - @powersync/lib-services-framework@0.8.1
  - @powersync/service-rsocket-router@0.2.13

## 1.19.0

### Minor Changes

- e578245: [Internal] Refactor sync rule representation to split out the parsed definitions from the hydrated state.
- a02cc58: Add config options to set logging level and log entry format

### Patch Changes

- 05b9661: Remove `parameterQueryLookups` from `BucketParameterQuerier`.
- 781d0e3: Fix swallowed YAML validation errors in config parsing. When both YAML and JSON parsing fail, the error message now includes the detailed YAML validation error (e.g., invalid !env substitutions) instead of only showing a generic JSON parsing error.
- 3040079: Added source db and storage info to metrics metadata
- 3b2c512: Reduced log output for waiting replication pod
- Updated dependencies [05b9661]
- Updated dependencies [eaa04cc]
- Updated dependencies [e578245]
- Updated dependencies [a02cc58]
  - @powersync/service-sync-rules@0.30.0
  - @powersync/lib-services-framework@0.8.0
  - @powersync/service-types@0.14.0
  - @powersync/service-rsocket-router@0.2.12

## 1.18.2

### Patch Changes

- 8fdbf8d: - Rework dynamic module loading, fixing startup issues for migration and compact jobs in 1.18.0 / 1.18.1
- Updated dependencies [bdfd287]
  - @powersync/service-sync-rules@0.29.10
  - @powersync/lib-services-framework@0.7.14
  - @powersync/service-rsocket-router@0.2.11

## 1.18.1

### Patch Changes

- Updated dependencies [21b3a41]
  - @powersync/service-sync-rules@0.29.9
  - @powersync/lib-services-framework@0.7.13
  - @powersync/service-rsocket-router@0.2.10

## 1.18.0

### Minor Changes

- b77bb2c: - First iteration of MSSQL replication using Change Data Capture (CDC).
  - Supports resumable snapshot replication
  - Uses CDC polling for replication

### Patch Changes

- dc696b1: Clear replication errors when any replication progress has been made.
- Updated dependencies [dc696b1]
  - @powersync/service-types@0.13.3
  - @powersync/lib-services-framework@0.7.12
  - @powersync/service-rsocket-router@0.2.9

## 1.17.0

### Minor Changes

- 6eee0b3: Added ability to specify app_metadata for sync/stream requests

### Patch Changes

- 57f7660: General client connections analytics added
- c050acd: [MongoDB] Optimize change stream filters to avoid PSYNC_S1345 timeouts
- Updated dependencies [57f7660]
- Updated dependencies [0156d10]
  - @powersync/service-types@0.13.2
  - @powersync/service-sync-rules@0.29.8
  - @powersync/lib-services-framework@0.7.11
  - @powersync/service-rsocket-router@0.2.8

## 1.16.3

### Patch Changes

- fff0024: [Postgres] Fix custom type parsing on initial replication
- Updated dependencies [fff0024]
  - @powersync/service-sync-rules@0.29.7
  - @powersync/lib-services-framework@0.7.10
  - @powersync/service-rsocket-router@0.2.7

## 1.16.2

### Patch Changes

- b364581: Avoid re-compacting recently compacted buckets.
- d889219: Fix memory leaks when retrying replication after errors.
- 0ace0d3: Fix liveness probe when no connections are defined.
- 7eb7957: [Postgres] Remove usage of pg_logical_slot_peek_binary_changes due to performance issues in some cases
- b364581: Reduce batch size for checksum pre-calculations to reduce timeouts.

## 1.16.1

### Patch Changes

- c6bdb4f: [MongoDB storage] Fix migration for indexes on connection_report_events.

## 1.16.0

### Minor Changes

- 80fd68b: Add SDK usage reporting support.

### Patch Changes

- 88982d9: Migrate to trusted publishing
- Updated dependencies [b4fa979]
- Updated dependencies [80fd68b]
- Updated dependencies [c2bd0b0]
- Updated dependencies [0268858]
- Updated dependencies [88982d9]
  - @powersync/service-sync-rules@0.29.6
  - @powersync/lib-services-framework@0.7.9
  - @powersync/service-types@0.13.1
  - @powersync/service-jsonbig@0.17.12
  - @powersync/service-rsocket-router@0.2.6

## 1.15.8

### Patch Changes

- da7ecc6: Upgrade mongodb driver to improve stability.
- 5328802: [MongoDB Storage] Only compact modified buckets. Add index on bucket_state to handle large numbers of buckets when pre-calculating checksums or compacting, and skip small buckets.
- Updated dependencies [a98cecb]
- Updated dependencies [da7ecc6]
- Updated dependencies [704553e]
  - @powersync/service-sync-rules@0.29.5
  - @powersync/service-rsocket-router@0.2.5
  - @powersync/lib-services-framework@0.7.8

## 1.15.7

### Patch Changes

- d976830: Fix SnapshotTooOld on parameter queries in some cases.

## 1.15.6

### Patch Changes

- 221289d: Correctly handle custom types in primary keys.
- Updated dependencies [221289d]
  - @powersync/service-sync-rules@0.29.4
  - @powersync/lib-services-framework@0.7.7
  - @powersync/service-rsocket-router@0.2.4

## 1.15.5

### Patch Changes

- Updated dependencies [f34da91]
  - @powersync/service-sync-rules@0.29.3
  - @powersync/lib-services-framework@0.7.6
  - @powersync/service-rsocket-router@0.2.3

## 1.15.4

### Patch Changes

- a2b8bb0: Avoid frequent write checkpoint lookups when the user does not have one.
- f400b0f: Protocol: Allow `null` as stream parameter.
- Updated dependencies [17aae6d]
  - @powersync/service-sync-rules@0.29.2
  - @powersync/lib-services-framework@0.7.5
  - @powersync/service-rsocket-router@0.2.2

## 1.15.3

### Patch Changes

- f1b4cef: Fix checksum calculation issues with large buckets.
- Updated dependencies [9681b4c]
  - @powersync/service-sync-rules@0.29.1
  - @powersync/lib-services-framework@0.7.4
  - @powersync/service-rsocket-router@0.2.1

## 1.15.2

### Patch Changes

- bec7496: Fix "E11000 duplicate key error collection: powersync_demo.bucket_state" in some cases on sync rules deploy

## 1.15.1

### Patch Changes

- 6352283: Fix pre-computing of checksums after intial replication causing replication timeouts
- 6352283: Improve performance of the compact job

## 1.15.0

### Minor Changes

- 6d4a4d1: Create a persisted checksum cache when compacting buckets.
- c27e1c8: Upgrade Node, Sentry, Fastify and OpenTelemetry dependencies.
- f56acce: Enable permessage-deflate for websockets.
- 86807d0: Support gzip and zstd compression in http streams.

### Patch Changes

- d2be184: Refactor interface between service and sync rule bindings in preparation for sync streams.
- 29a368e: Fix inconsistencies between binary data being requested and actually being sent.
- 6315334: [MongoDB Storage] Increase checksum timeouts
- 060b829: Update license abbreviation to FSL-1.1-ALv2.
- d49bebe: - Hooked up the MySQL binlog heartbeat events with the bucket batch keepalive mechanism.
  Heartbeat events will now update the latest keepalive timestamp in the sync rules.
- Updated dependencies [b0b8ae9]
- Updated dependencies [d2be184]
- Updated dependencies [5284fb5]
- Updated dependencies [18435a4]
- Updated dependencies [5284fb5]
- Updated dependencies [f56acce]
- Updated dependencies [6fd0242]
- Updated dependencies [86807d0]
- Updated dependencies [060b829]
  - @powersync/service-sync-rules@0.29.0
  - @powersync/service-rsocket-router@0.2.0
  - @powersync/service-types@0.13.0
  - @powersync/lib-services-framework@0.7.3
  - @powersync/service-jsonbig@0.17.11

## 1.14.0

### Minor Changes

- b1add5a: [MongoDB Storage] Compact action now also compacts parameter lookup storage.
- 2378e36: Drop support for legacy Supabase keys via app.settings.jwt_secret.
- 4ebc3bf: Report lack of commits or keepalives as issues in the diagnostics api.
- 2378e36: Add automatic support for Supabase JWT Signing Keys.
- d56eeb9: Delay switching over to new sync rules until we have a consistent checkpoint.
- d4db4e2: MySQL:
  - Added schema change handling
  - Except for some edge cases, the following schema changes are now handled automatically:
    - Creation, renaming, dropping and truncation of tables.
    - Creation and dropping of unique indexes and primary keys.
    - Adding, modifying, dropping and renaming of table columns.
  - If a schema change cannot handled automatically, a warning with details will be logged.
  - Mismatches in table schema from the Zongji binlog listener are now handled more gracefully.
  - Replication of wildcard tables is now supported.
  - Improved logging for binlog event processing.

### Patch Changes

- 4a34a51: Support BSON lines through the HTTP endpoint via the `application/vnd.powersync.bson-stream` content-type.
- 1aafdaf: Make 404 error body consistent with other error responses.
- Updated dependencies [d4db4e2]
  - @powersync/service-sync-rules@0.28.0
  - @powersync/lib-services-framework@0.7.2
  - @powersync/service-rsocket-router@0.1.3

## 1.13.4

### Patch Changes

- a60f2c7: [MongoDB Storage] Improve error messages for checksum query timeouts
- 71cf892: Add 'powersync' or 'powersync-storage' as the app name for database connections.
- ba1ceef: Remove unused dev config.
- 60bf5f9: [MongoDB Replication] Fix resumeTokens going back in time on busy change streams.
- f1431b6: Improve diagnostics in logs for JWKS timeouts.
- Updated dependencies [ba1ceef]
  - @powersync/service-types@0.12.1
  - @powersync/lib-services-framework@0.7.1
  - @powersync/service-rsocket-router@0.1.2

## 1.13.3

### Patch Changes

- 3e7d629: Fix MongoDB initial replication with mixed \_id types.
- e8cb8db: Fix websocket auth errors not correctly propagating the details, previously resulting in generic "[PSYNC_S2106] Authentication required" messages.

## 1.13.2

### Patch Changes

- c002948: Fix sync rule clearing process to not block sync rule processing.

## 1.13.1

### Patch Changes

- 1b326fb: [MongoDB Storage] Fix checksum calculations in buckets with more than 4 million operations

## 1.13.0

### Minor Changes

- 0ccd470: Add powersync_replication_lag_seconds metric
- 951b010: Implement resuming of initial replication snapshots.
- d235f7b: [MongoDB Storage] Remove change streams on bucket storage database due to performance overhead.

### Patch Changes

- 08b7aa9: Add checks for RLS affecting replication.
- 1907356: Cleanly interrupt clearing of storage when the process is stopped/restarted.
- f9e8673: [MongoDB Storage] Handle connection errors on startup
- Updated dependencies [0ccd470]
- Updated dependencies [951b010]
- Updated dependencies [f9e8673]
  - @powersync/service-types@0.12.0
  - @powersync/lib-services-framework@0.7.0
  - @powersync/service-rsocket-router@0.1.1

## 1.12.1

### Patch Changes

- 100ccec: Internal: Improve types for oplog data
- b57f938: [MongoDB] Fix replication batching
- 5b39039: Cleanup on internal sync rules implementation and APIs.
- Updated dependencies [5b39039]
  - @powersync/service-sync-rules@0.27.0

## 1.12.0

### Minor Changes

- ca0a566: - Added `ServiceContextMode` to `ServiceContext`. This conveys the mode in which the PowerSync service was started in.

  - `RouterEngine` is now always present on `ServiceContext`. The router will only configure actual servers, when started, if routes have been registered.
  - Added typecasting to `!env` YAML custom tag function. YAML config environment variable substitution now supports casting string environment variables to `number` and `boolean` types.

  ```yaml
  replication:
    connections: []

  storage:
    type: mongodb

  api:
    parameters:
      max_buckets_per_connection: !env PS_MAX_BUCKETS::number

  healthcheck:
    probes:
      use_http: !env PS_MONGO_HEALTHCHECK::boolean
  ```

- 9dc4e01: Improve authentication error messages and logs
- 94f657d: Add additional log metadata to sync requests.
- d154682: [MongoDB] Add support for plain "mongodb://" URIs for replica sets (multiple hostnames).
- c672380: Added JSON schema export for base PowerSyncConfig
- d869876: Allow RSocket request payload to be encoded as JSON

### Patch Changes

- 05c24d2: Restore support for interrupting low-priority syncs for new checkpoints.
- Updated dependencies [9dc4e01]
- Updated dependencies [94f657d]
- Updated dependencies [d154682]
- Updated dependencies [c672380]
- Updated dependencies [ca0a566]
- Updated dependencies [ca0a566]
- Updated dependencies [d869876]
  - @powersync/service-rsocket-router@0.1.0
  - @powersync/lib-services-framework@0.6.0
  - @powersync/service-sync-rules@0.26.1
  - @powersync/service-types@0.11.0

## 1.11.3

### Patch Changes

- 08f6ae8: [MongoDB] Fix resume token handling when no events are received
- 23ec406: Fix has_more and other data batch metadata
- 64e51d1: Fixed opentelemetry observable gauge value provider ignoring 0 values
  - @powersync/lib-services-framework@0.5.4
  - @powersync/service-rsocket-router@0.0.21

## 1.11.2

### Patch Changes

- Updated dependencies [ac6ae0d]
  - @powersync/service-sync-rules@0.26.0

## 1.11.1

### Patch Changes

- 08e6e92: Fix slow clearing of bucket_parameters collection.

## 1.11.0

### Minor Changes

- d1b83ce: Refactored Metrics to use a MetricsEngine which is telemetry framework agnostic.

### Patch Changes

- Updated dependencies [d1b83ce]
  - @powersync/service-types@0.10.0

## 1.10.2

### Patch Changes

- a9b79a5: Fix hanging sync connections due to checkpoint interruptions.

## 1.10.1

## 1.10.0

### Minor Changes

- 833e8f2: [MongoDB Storage] Stream write checkpoint changes instead of polling, reducing overhead for large numbers of concurrent connections
- bfece49: Cache parameter queries and buckets to reduce incremental sync overhead

### Patch Changes

- 833e8f2: [Postgres Storage] Fix issue when creating custom write checkpoints
- 2cb5252: Minor improvement to the HTTP liveness probe. The liveness probe will return an HTTP `200` response code when running in the `API` mode. Any HTTP response in the `API` mode indicates the service is running. When running in the `UNIFIED` mode the HTTP response code is `200` if the last `touched_at` timestamp value is less than 10 seconds ago - this indicates the replication worker is running.
- Updated dependencies [bfece49]
  - @powersync/service-sync-rules@0.25.0

## 1.9.0

### Minor Changes

- f049f68: [Postgres] Only flush once per replicated chunk, increasing transaction replication throughput.

### Patch Changes

- 8601d6c: [MySQL] Fix errors being hidden by ROLLBACK failure

## 1.8.1

### Patch Changes

- 7348ea0: Use slot_name_prefix from the replication connection again.

## 1.8.0

### Minor Changes

- 698467c: Use bigint everywhere internally for OpId.
- ba7baeb: Make some service limits configurable.

### Patch Changes

- Updated dependencies [0298720]
- Updated dependencies [ba7baeb]
  - @powersync/service-sync-rules@0.24.1
  - @powersync/service-types@0.9.0

## 1.7.2

## 1.7.1

### Patch Changes

- b4fe4ae: Upgrade mongodb and bson packages, removing the need for some workarounds.
- 88ab679: Keep serving current data when restarting replication due to errors.
- 2f75fd7: Improve handling of some edge cases which could trigger truncating of synced tables.
- 346382e: Unified compacting options between storage providers.
- 9b1868d: Fix missing checkpoint complete line for empty sync iterations.
- Updated dependencies [b4fe4ae]
  - @powersync/service-rsocket-router@0.0.20
  - @powersync/lib-services-framework@0.5.3

## 1.7.0

### Minor Changes

- 436eee6: Minor optimizations to new checkpoint calulations.

### Patch Changes

- 15283d4: Stream changes in priority order.
- 88d4cb3: Fix signed integer overflow issue for int64 values from MongoDB.
- Updated dependencies [436eee6]
- Updated dependencies [f55e36a]
  - @powersync/service-sync-rules@0.24.0
  - @powersync/lib-services-framework@0.5.2
  - @powersync/service-rsocket-router@0.0.19

## 0.18.1

### Patch Changes

- ffc8d98: Fix write checkpoint race condition

## 0.18.0

### Minor Changes

- 4b43cdb: Exit replication process when sync rules are not valid; configurable with a new `sync_rules.exit_on_error` option.
- 9a9e668: Target Node.JS version 22, ES2024

### Patch Changes

- Updated dependencies [e26e434]
- Updated dependencies [4b43cdb]
  - @powersync/service-sync-rules@0.23.4
  - @powersync/service-types@0.8.0
  - @powersync/lib-services-framework@0.5.1
  - @powersync/service-rsocket-router@0.0.18

## 0.17.0

### Minor Changes

- 23fb49f: Added the ability to skip creating empty sync checkpoints if no changes were present in a batch.

## 0.16.1

### Patch Changes

- Updated dependencies [5043a82]
  - @powersync/service-sync-rules@0.23.3

## 0.16.0

### Minor Changes

- 8675236: Support IPv6 for JWKS URI.
- 8675236: Allow limiting IP ranges of outgoing connections

### Patch Changes

- f049aa9: Add "test-connection" CLI command
- f049aa9: Introduce standard error codes
- Updated dependencies [f049aa9]
- Updated dependencies [8675236]
- Updated dependencies [8675236]
- Updated dependencies [f049aa9]
  - @powersync/service-sync-rules@0.23.2
  - @powersync/service-types@0.7.1
  - @powersync/lib-services-framework@0.5.0
  - @powersync/service-rsocket-router@0.0.17

## 0.15.0

### Minor Changes

- 9d9ff08: Updated BucketStorageFactory to use AsyncDisposable
- 9d9ff08: Initial release of Postgres bucket storage.

### Patch Changes

- Updated dependencies [9d9ff08]
  - @powersync/lib-services-framework@0.4.0
  - @powersync/service-rsocket-router@0.0.16

## 0.14.0

### Minor Changes

- fea550f: Moved MongoDB sync bucket storage implementation to the MongoDB module.

### Patch Changes

- fea550f: Updated ts-codec to 1.3.0 for better decode error responses
- 48320b5: MongoDB: Fix replication of undefined values causing missing documents
- Updated dependencies [fea550f]
- Updated dependencies [fea550f]
- Updated dependencies [fea550f]
  - @powersync/lib-services-framework@0.3.0
  - @powersync/service-sync-rules@0.23.1
  - @powersync/service-types@0.7.0
  - @powersync/service-rsocket-router@0.0.15

## 0.13.0

### Minor Changes

- 0bf1309: Add ECDSA support for JWTs

### Patch Changes

- 010f6e2: Fix reported metrics for storage size > 2GB.
- Updated dependencies [0bf1309]
- Updated dependencies [a66be3b]
  - @powersync/service-types@0.6.0
  - @powersync/service-sync-rules@0.23.0

## 0.12.2

### Patch Changes

- 320e646: Fix bucket parameters grouping.
- e3a9343: Reduce noise in log output

## 0.12.1

### Patch Changes

- 889ac46: Fix "BSONObj size is invalid" error during replication.

## 0.12.0

### Minor Changes

- ebc62ff: Add EdDSA support for JWTs.

### Patch Changes

- Updated dependencies [ebc62ff]
  - @powersync/service-types@0.5.0

## 0.11.0

### Minor Changes

- 62e97f3: Support resuming initial replication for Postgres.

### Patch Changes

- 8c6ce90: Workaround for Aurora Postgres write checkpoint bug
- Updated dependencies [a235c9f]
  - @powersync/service-sync-rules@0.22.0

## 0.10.1

### Patch Changes

- 2a4f020: Fix regression for missing HTTP probes. Reported in [issue](https://github.com/powersync-ja/powersync-service/issues/144).

## 0.10.0

### Minor Changes

- 35c267f: Add "supabase_jwt_secret" config option to simplify static Supabase auth.

### Patch Changes

- 2c18ad2: Fix compact action
- Updated dependencies [35c267f]
  - @powersync/service-types@0.4.0

## 0.9.0

### Minor Changes

- 57bd18b: Added ability to emit data replication events
- 57bd18b: Introduced alpha support for MySQL as a datasource for replication.
  Bunch of cleanup
- 57bd18b: Moved Write Checkpoint APIs to SyncBucketStorage
- 57bd18b: - Introduced modules to the powersync service architecture
  - Core functionality has been moved to "engine" classes. Modules can register additional functionality with these engines.
  - The sync API functionality used by the routes has been abstracted to an interface. API routes are now managed by the RouterEngine.
  - Replication is managed by the ReplicationEngine and new replication data sources can be registered to the engine by modules.
  - Refactored existing Postgres replication as a module.
  - Removed Postgres specific code from the core service packages.

### Patch Changes

- 57bd18b: Improved sync rules storage cached parsed sync rules, accommodating different parsing options where necessary.
- 57bd18b: Moved tag variable initialization in diagnostics route to ensure it is initialized before usage
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
  - @powersync/lib-services-framework@0.2.0
  - @powersync/service-sync-rules@0.21.0
  - @powersync/service-rsocket-router@0.0.14
  - @powersync/service-types@0.3.0

## 0.8.8

### Patch Changes

- 21de621: Add probe endpoints which can be used for system health checks.

## 0.8.7

### Patch Changes

- 6b72e6c: Improved Postgres connection port restrictions. Connections are now supported on ports >= 1024.

## 0.8.6

### Patch Changes

- 2d3bb6a: Fix "operation exceeded time limit" error
- 17a6db0: Fix storageStats error in metrics endpoint when collections don't exist.
- Updated dependencies [0f90b02]
  - @powersync/service-sync-rules@0.20.0

## 0.8.5

### Patch Changes

- 1fd50a5: Fix checksum cache edge case with compacting
- aa4eb0a: Fix "JavaScript heap out of memory" on startup (slot health check)
- Updated dependencies [9e78ff1]
- Updated dependencies [0e16938]
  - @powersync/service-sync-rules@0.19.0

## 0.8.4

### Patch Changes

- Updated dependencies [f6b678a]
  - @powersync/service-sync-rules@0.18.3

## 0.8.3

### Patch Changes

- 306b6d8: Fix hanging streams
- Updated dependencies [306b6d8]
  - @powersync/service-rsocket-router@0.0.13

## 0.8.2

### Patch Changes

- Updated dependencies [0d4432d]
  - @powersync/service-rsocket-router@0.0.12

## 0.8.1

### Patch Changes

- 8b3a9b9: Added `client_id` log to WebSocket `sync/stream` endpoint.

## 0.8.0

### Minor Changes

- da04865: Support client_id parameter and User-Agent headers.

### Patch Changes

- fcd54a9: Log stats on sync lock when reaching concurrency limit
- Updated dependencies [3291a2c]
  - @powersync/service-rsocket-router@0.0.11

## 0.7.1

### Patch Changes

- Updated dependencies [2ae8711]
  - @powersync/service-sync-rules@0.18.2

## 0.7.0

### Minor Changes

- c9ad713: Removed unused development routes

### Patch Changes

- Updated dependencies [c9ad713]
  - @powersync/service-types@0.2.0
  - @powersync/service-jpgwire@0.17.14

## 0.6.0

### Minor Changes

- 3f994ae: Added utility functions for registering routes

## 0.5.1

### Patch Changes

- bfe0e64: Fix compact command to use the correct database

## 0.5.0

### Minor Changes

- 1c1a3bf: Implement a compact command

## 0.4.2

### Patch Changes

- bdbf95c: Log user_id and sync stats for each connection
- Updated dependencies [876f4a0]
- Updated dependencies [9bff878]
  - @powersync/service-sync-rules@0.18.1
  - @powersync/service-rsocket-router@0.0.10

## 0.4.1

### Patch Changes

- 1066f86: Fixed missing route error logs
- Updated dependencies [909f71a]
  - @powersync/service-rsocket-router@0.0.9
  - @powersync/lib-services-framework@0.1.1

## 0.4.0

### Minor Changes

- 0a250e3: Support `request.parameters()`, `request.jwt()` and `request.user_id()`.
  Warn on potentially dangerous queries using request parameters.

### Patch Changes

- 299becf: Support expressions on request parameters in parameter queries.
- 2a0d2de: Add logging and hard exit to migration script
- 0c2e2f5: Fix schema validation for parameter queries.
- Updated dependencies [0a250e3]
- Updated dependencies [299becf]
- Updated dependencies [0c2e2f5]
- Updated dependencies [0a250e3]
  - @powersync/service-sync-rules@0.18.0

## 0.3.0

### Minor Changes

- cbf2683: Removed dependency for restricted packages

### Patch Changes

- 731c8bc: Fix replication issue with REPLICA IDENTITY FULL (#27).
- Updated dependencies [cbf2683]
  - @powersync/lib-services-framework@0.1.0
  - @powersync/service-rsocket-router@0.0.8

## 0.2.2

### Patch Changes

- 8245912: Fix teardown command not terminating after some errors.
- 7587a74: Fix date parsing in replication for dates further back than 100 AD.
- Updated dependencies [7587a74]
  - @powersync/service-jpgwire@0.17.13

## 0.2.1

### Patch Changes

- 4a57787:
  - Use a LRU cache for checksum computations, improving performance and reducing MongoDB database load.
  - Return zero checksums to the client instead of omitting, to help with debugging sync issues.

## 0.2.0

### Minor Changes

- 526a41a: Added support for user parameters when making a StreamingSyncRequest.

## 0.1.3

### Patch Changes

- 5f5163f: Fix performance issues and improve logging for initial snapshot replication.
- Updated dependencies [5f5163f]
  - @powersync/service-jpgwire@0.17.12

## 0.1.2

### Patch Changes

- b5f4ebf: Fix missing authentication errors for websocket sync stream requests
- Updated dependencies [b5f4ebf]
  - @powersync/service-rsocket-router@0.0.7

## 0.1.1

### Patch Changes

- 006fb8d: Updated `lru-cache` dependency minimum version to prevent downstream consumers of package using broken version.

## 0.1.0

### Minor Changes

- 3d9feb2: Added the ability to capture anonymous usage metrics

### Patch Changes

- Updated dependencies [3d9feb2]
  - @powersync/service-types@0.1.0
  - @powersync/service-jpgwire@0.17.11

## 0.0.2

### Patch Changes

- 285f368: Initial public release
- Updated dependencies [285f368]
  - @powersync/service-rsocket-router@0.0.6
  - @powersync/service-sync-rules@0.17.10
  - @powersync/service-jpgwire@0.17.10
  - @powersync/service-jsonbig@0.17.10
  - @powersync/service-types@0.0.2
