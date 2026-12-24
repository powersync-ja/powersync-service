# @powersync/service-module-mongodb-storage

## 0.28.4

### Patch Changes

- c0dfa65: Include compiled JavaScript and TypeScript declarations in published packages when packing with pnpm 12.
- Updated dependencies [c0dfa65]
  - @powersync/lib-service-mongodb@0.7.4
  - @powersync/service-core@1.32.4
  - @powersync/service-types@0.22.1

## 0.28.3

### Patch Changes

- Updated dependencies [3348425]
- Updated dependencies [b639ca8]
  - @powersync/service-sync-rules@0.45.6
  - @powersync/service-core@1.32.3
  - @powersync/lib-services-framework@0.10.12
  - @powersync/lib-service-mongodb@0.7.3

## 0.28.2

### Patch Changes

- f5ab397: Return the highest `client_id` when reading managed write checkpoints with duplicate `user_id` rows.
- 2c5a8a3: Fix overly-strict migration check that rejected state for instances that previously upgraded from v1.15.8.
- Updated dependencies [2c5a8a3]
  - @powersync/lib-services-framework@0.10.11
  - @powersync/service-core@1.32.2
  - @powersync/lib-service-mongodb@0.7.2

## 0.28.1

### Patch Changes

- Updated dependencies [9b9844f]
- Updated dependencies [c0b7e6a]
  - @powersync/service-core@1.32.1
  - @powersync/service-sync-rules@0.45.5
  - @powersync/lib-services-framework@0.10.10
  - @powersync/lib-service-mongodb@0.7.1

## 0.28.0

### Minor Changes

- e4f7204: Update mongodb driver to 7.10.0.

### Patch Changes

- e72e251: Restructure http response batching, which can reduce the number of individual HTTP 2 frames.
- adbe85a: Coordinate MongoDB snapshot and change stream fetch sizes with the storage replication batch profile, requesting twice the storage input row-count target per source fetch.
- 32e22cb: Check storage migrations before deploying a new sync config, reprocessing a sync config, or starting a replication job. Report pending, unreadable, and inconsistent migration history with distinct error codes. Existing replication jobs continue receiving heartbeats while new jobs wait.
- 32e22cb: Skip checkpoint notifications when replication recovery finds no stream to replace. After a MongoDB storage reset, this prevents stale recovery requests from creating an uncapped `checkpoint_events` collection.
- 2105d96: fix: running delayed migrations should not stop active sync configs.
- 5254ba1: Implement workaround for NODE-8026 MongoDB driver bug.
- Updated dependencies [4d8334d]
- Updated dependencies [e72e251]
- Updated dependencies [4fe0c64]
- Updated dependencies [adbe85a]
- Updated dependencies [32e22cb]
- Updated dependencies [e4f7204]
  - @powersync/service-core@1.32.0
  - @powersync/service-types@0.22.0
  - @powersync/lib-services-framework@0.10.9
  - @powersync/lib-service-mongodb@0.7.0
  - @powersync/service-sync-rules@0.45.4

## 0.27.1

### Patch Changes

- @powersync/service-core@1.31.1

## 0.27.0

### Minor Changes

- 88f65dd: Add `rust_evaluation` option to MongoDB storage configurations. When set to `force`, replicated rows are processed through an experimental Rust implementation of Sync Streams.

  Note that the option required incremental reprocessing and `edition: 3` Sync Streams, doesn't support most SQL functions and expressions yet and only works for MongoDB source databases.

### Patch Changes

- Updated dependencies [88f65dd]
  - @powersync/service-core@1.31.0
  - @powersync/service-sync-rules@0.45.3
  - @powersync/lib-services-framework@0.10.8
  - @powersync/lib-service-mongodb@0.6.39

## 0.26.2

### Patch Changes

- Updated dependencies [67767c0]
- Updated dependencies [cf6c97d]
- Updated dependencies [1100d35]
- Updated dependencies [c47945b]
  - @powersync/service-sync-rules@0.45.2
  - @powersync/service-core@1.30.0
  - @powersync/lib-services-framework@0.10.7
  - @powersync/lib-service-mongodb@0.6.38

## 0.26.1

### Patch Changes

- 9b0fce0: [MongoDB Storage] Reduce write conflicts between replication and compaction.
- Updated dependencies [9b0fce0]
  - @powersync/service-core@1.29.1

## 0.26.0

### Minor Changes

- baea889: [MongoDB Storage] Increase replication performance by pipelining replication work.

### Patch Changes

- f5feba2: Support configurable replication batch sizes.
- 1f2c010: Use dataSize command to query collection sizes.
- Updated dependencies [de9deec]
- Updated dependencies [baea889]
- Updated dependencies [9bebc41]
  - @powersync/service-core@1.29.0
  - @powersync/service-jsonbig@0.18.0
  - @powersync/service-sync-rules@0.45.1
  - @powersync/lib-services-framework@0.10.6
  - @powersync/lib-service-mongodb@0.6.37

## 0.25.0

### Minor Changes

- 58f3e22: Drop unused MongoDB storage v1/v2 collections during stopped-stream cleanup instead of deleting their records individually when no other streams need them. A migration similarly removes existing unused collections. Initialize these collections only when a v1/v2 stream starts, so new v4 instances do not create them.

### Patch Changes

- Updated dependencies [05167d9]
  - @powersync/service-core@1.28.3

## 0.24.2

### Patch Changes

- 2d50d1e: Fix cleanup of MongoDB replication streams when deploying a sync config that switches from storage version 4 to version 2.
- 1c953e3: Add `storage.stats_read_preference` for MongoDB collection discovery and collection stats used by storage metrics.
  - @powersync/service-core@1.28.2

## 0.24.1

### Patch Changes

- a564bf5: [MongoDB storage] Sequential/batched metric calculations to reduce connection pool usage. Tweak idle timeout and metric cache durations.
- Updated dependencies [a564bf5]
  - @powersync/lib-service-mongodb@0.6.36
  - @powersync/service-core@1.28.1

## 0.24.0

### Minor Changes

- ebba2a3: Restructure replication in MongoDB V4 storage to avoid orphaned objects on S3.

### Patch Changes

- 574ddbd: Change license from FSL to Apache-2.0
- 071507a: Reject sync configs with fatal parsing or source-capability errors before they enter replication. A context-owned `SyncConfigEngine` shares one source-aware parsed config and validation result between replication startup, diagnostics, and manual reprocess guards. The engine loads filesystem, Base64, or inline input on first use and caches the result.

  With `exit_on_error: false`, a rejected startup submission stops pending processing work while preserving active replication, including when active and processing configs share a replication stream. This also stops invalid pending configs persisted by older services. Rejected content is exposed through diagnostics `deploying_sync_rules`. With `exit_on_error: true`, validation failures stop startup before storage changes. Warnings are advisory.

  API-managed deployments share validation and reject fatal submissions before storage changes. Rejected API requests do not cancel accepted pending work or create a local diagnostic overlay.

- b64957d: Improve propagation of abort errors and fix some unhandled rejections.
- 0c0e688: [MongoDB storage] Move chunks to object storage during compacting, if relevant.
- 070ef34: Prevent unused publication tables from blocking initial replication after an interruption with Postgres storage or MongoDB storage versions 1 and 2. Tables unused by the sync config no longer create persisted source-table records. Existing affected deployments must explicitly redeploy the sync config after upgrading; restarting the service or reloading unchanged configuration does not clear the existing state.
- a418960: Evaluate parameter lookups in batches so requests with 996 or more lookups no longer exceed MongoDB's 1000-stage aggregation pipeline limit.
- Updated dependencies [17a026d]
- Updated dependencies [ebba2a3]
- Updated dependencies [7cf585d]
- Updated dependencies [574ddbd]
- Updated dependencies [071507a]
- Updated dependencies [b64957d]
- Updated dependencies [070ef34]
- Updated dependencies [85c5e12]
- Updated dependencies [d951049]
- Updated dependencies [a8d5c22]
  - @powersync/service-core@1.28.0
  - @powersync/service-sync-rules@0.45.0
  - @powersync/lib-services-framework@0.10.5
  - @powersync/lib-service-mongodb@0.6.35
  - @powersync/service-jsonbig@0.17.14
  - @powersync/service-types@0.21.0

## 0.23.2

### Patch Changes

- @powersync/service-core@1.27.2

## 0.23.1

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

- 4df5d45: Fix memory bloat with V4 storage compacting.
- Updated dependencies [44ce423]
- Updated dependencies [51a1a89]
- Updated dependencies [e703ca5]
- Updated dependencies [324093e]
- Updated dependencies [286b0f8]
- Updated dependencies [51a1a89]
- Updated dependencies [57ef2f4]
- Updated dependencies [6700c71]
  - @powersync/service-sync-rules@0.44.0
  - @powersync/service-core@1.27.1
  - @powersync/service-types@0.20.0
  - @powersync/lib-services-framework@0.10.4
  - @powersync/lib-service-mongodb@0.6.34

## 0.23.0

### Minor Changes

- 5078032: Change the default MongoDB storage version from 2 to 4.

### Patch Changes

- 424bbc0: Skip chunk-merge compact for small buckets after initial replication.
- b70f467: Remove global replication lock for MongoDB storage.
- Updated dependencies [0483d4e]
- Updated dependencies [28f024b]
- Updated dependencies [5078032]
- Updated dependencies [424bbc0]
- Updated dependencies [e87703a]
- Updated dependencies [b70f467]
- Updated dependencies [18f0c95]
- Updated dependencies [c60db6e]
- Updated dependencies [0483d4e]
- Updated dependencies [a8c3f15]
  - @powersync/service-core@1.27.0
  - @powersync/service-types@0.19.0
  - @powersync/service-sync-rules@0.43.0
  - @powersync/lib-services-framework@0.10.3
  - @powersync/lib-service-mongodb@0.6.33

## 0.22.0

### Minor Changes

- 8b711ea: Use MongoDB client-level bulkWrite where available.

### Patch Changes

- f842b4e: Concurrent storage version 4 chunk-merge compaction across buckets during. Configure the shared worker limit with `storage.chunk_compaction_concurrency` (default: 4 with object storage, otherwise 2). Full compactions remain sequential within each job.
- dfabd21: Increase default concurrent S3 uploads to 64 and tweak http connection pools.
- Updated dependencies [f842b4e]
- Updated dependencies [5ae6f75]
  - @powersync/service-core@1.26.1
  - @powersync/service-sync-rules@0.42.0
  - @powersync/lib-services-framework@0.10.2
  - @powersync/lib-service-mongodb@0.6.32

## 0.21.0

### Minor Changes

- 189bd9e: Add storage_version: 4 as a stable storage version.
- 332d649: [MongoDB Storage] Support incremental parameter compacting jobs.
- 33a3c23: Add optional version_label for sync configs.
- fccdff2: Add object storage metrics, and storage metrics split by sync config.
- 989d9e1: Scope MongoDB v3 custom write checkpoint records and reads to the stream-assigned event definition that created them. Custom checkpoint mode names the event whose id is resolved through the active sync config's persisted mapping, while event handlers copy the assigned id from replication event payloads when writing checkpoints. This keeps active and incrementally processing checkpoint events separate when their definitions change.
- 646c0de: Track replication events as MongoDB storage v3 source-table memberships so unchanged event definitions retain their assigned ids while new or changed definitions are resnapshotted during incremental reprocessing.
- 2407f71: Apply timeouts and abortSignal handling to all S3 operations. The broad timeouts can be configured using the new `storage.object_storage.defaults_mode` option, or the `AWS_DEFAULTS_MODE` environment variable. Upgrade S3 SDK to fix further timeout issues.
- a997c88: Restructure MongoDB V3 bucket compacting.

### Patch Changes

- e11c54b: Add S3 timing info for sync checkpoints.
- aecf844: Persist subkey instead of re-computing every time.
- cc121b3: [MongoDB Storage V3] Force create new replication stream when the old one is invalidated, and fix other consistency issues with V3 replication stream updates.
- 4e4063b: Optimize runtime type checks, closes https://github.com/powersync-ja/powersync-service/issues/771.
- 4037e8f: Add storage.default_storage_version config option.
- dd7a22f: Add the sync config version label to attributed storage metrics while excluding it from shared OTLP telemetry.
- Updated dependencies [e11c54b]
- Updated dependencies [4b6a23e]
- Updated dependencies [189bd9e]
- Updated dependencies [bb08068]
- Updated dependencies [0077a8d]
- Updated dependencies [332d649]
- Updated dependencies [33a3c23]
- Updated dependencies [fccdff2]
- Updated dependencies [989d9e1]
- Updated dependencies [646c0de]
- Updated dependencies [cc121b3]
- Updated dependencies [4e4063b]
- Updated dependencies [2407f71]
- Updated dependencies [10131ca]
- Updated dependencies [4037e8f]
- Updated dependencies [3972bac]
- Updated dependencies [dd7a22f]
- Updated dependencies [a997c88]
  - @powersync/service-core@1.26.0
  - @powersync/service-sync-rules@0.41.0
  - @powersync/service-types@0.18.0
  - @powersync/lib-services-framework@0.10.1
  - @powersync/lib-service-mongodb@0.6.31

## 0.20.0

### Minor Changes

- 798d739: Add source-owned `SourceTable` reconciliation.

  `resolveTables()` now queries all overlapping persisted candidates and passes them to a
  source-provided reconciler that returns compatible and incompatible tables, can return
  modified compatible copies, and supplies values used for potential new records. Storage persists allowlisted
  source metadata differences but never interprets them. MongoDB v1/v3 and PostgreSQL storage were
  refactored to this candidate-first model (PostgreSQL gains a nullable `source_metadata` JSONB column
  via migration).

### Patch Changes

- Updated dependencies [27b56cb]
- Updated dependencies [798d739]
  - @powersync/service-core@1.25.0

## 0.19.0

### Minor Changes

- 2189250: Add `/sync/checkpoint-request` for client-supplied checkpoint request ids, previously called write checkpoint ids. The route returns the stored `checkpoint_request_id`, storage now treats managed request ids as monotonic per user/client, custom checkpoint request ids continue to use the existing `checkpoint` field for backwards compatibility, and `checkpoint_requested_at` metadata lets compact jobs remove expired request-derived checkpoint records.

  This release includes storage migrations for the checkpoint request metadata. Self-hosters should run migrations as part of the upgrade.

- 922f974: Add experimental support for storing bucket data chunks on S3.

### Patch Changes

- 37591e9: [MongoDB Storage] Use batched deletes for clearing data.
- 63707af: Stability and performance fixes for MongoDB storage V3.
- be14bfe: [MongoDB Storage V3] Tweak size estimates and chunking to use actual BSON sizes.
- aab068b: [MongoDB Storage V3] Add has_clear_op field and simplify checksum queries.
- b3cbc25: Update "Flushed X + Y + Z updates" log to include more detail
- Updated dependencies [087b61e]
- Updated dependencies [2189250]
- Updated dependencies [922f974]
- Updated dependencies [c4860c9]
- Updated dependencies [37591e9]
- Updated dependencies [483415d]
- Updated dependencies [8daa300]
- Updated dependencies [aab068b]
- Updated dependencies [37591e9]
- Updated dependencies [be42e25]
- Updated dependencies [cb4c627]
  - @powersync/service-core@1.24.0
  - @powersync/lib-services-framework@0.10.0
  - @powersync/service-types@0.17.0
  - @powersync/lib-service-mongodb@0.6.30
  - @powersync/service-sync-rules@0.40.0

## 0.18.3

### Patch Changes

- ea31f64: Potential fix and improved stack trace for 'evicted' errors.
- 1f854d3: Fix for occasional readConcern errors when using bulk_read_preference.
- Updated dependencies [ea71bf3]
- Updated dependencies [ea31f64]
- Updated dependencies [edc6ed4]
  - @powersync/service-sync-rules@0.39.0
  - @powersync/service-core@1.23.3
  - @powersync/lib-services-framework@0.9.8
  - @powersync/lib-service-mongodb@0.6.29

## 0.18.2

### Patch Changes

- e4f683d: [MongoDB Storage] Add experimental option to allow reading data from secondaries.
- c2edf86: Add `api.parameters.bucket_count_cache_ttl_minutes` configuration option.
- df9ab1e: Batch concurrent write checkpoint requests and increase request limits to improve throughput.
- b9f6b6f: [MongoDB Storage] Optimize writes under high replication lag.
- Updated dependencies [71d4a0a]
- Updated dependencies [e4f683d]
- Updated dependencies [71d4a0a]
- Updated dependencies [a6ae678]
- Updated dependencies [c2edf86]
- Updated dependencies [df9ab1e]
  - @powersync/service-core@1.23.2
  - @powersync/lib-service-mongodb@0.6.28
  - @powersync/service-sync-rules@0.38.1
  - @powersync/service-types@0.16.1
  - @powersync/lib-services-framework@0.9.7

## 0.18.1

### Patch Changes

- 7e65360: Restructure replication locks for updated sync config.
- Updated dependencies [7e65360]
  - @powersync/service-core@1.23.1

## 0.18.0

### Minor Changes

- a91a08f: [Experimental] Enable incremental reprocessing for MongoDB source + MongoDB storage. This includes significant changes to the v3 storage format.

### Patch Changes

- 101ea67: Include table names in "Cannot mark snapshot done while source tables still require snapshotting" error.
- Updated dependencies [a91a08f]
- Updated dependencies [184c39f]
- Updated dependencies [c3f75df]
- Updated dependencies [4bd35ea]
  - @powersync/service-core@1.23.0
  - @powersync/service-types@0.16.0
  - @powersync/service-sync-rules@0.38.0
  - @powersync/lib-services-framework@0.9.6
  - @powersync/lib-service-mongodb@0.6.27

## 0.17.0

### Minor Changes

- e2bf1ad: [Internal] rework resolveTables to handle multiple SourceTables.
- cd5a222: [MongoDB V3 Storage] Split storage for "sync config definition" versus "replication stream status".
- 15e2466: [MongoDB] Support snapshotting concurrently with streaming in storage v3+.
- ebeaa3b: [Postgres] Skip storing a redundant copy of replicated rows in `current_data` for tables with `REPLICA IDENTITY FULL`.

### Patch Changes

- 6e2a57e: Refactor HydratedSyncConfig to support multiple SyncConfigs.
- 92cc83b: Add the experimental `unstable_sqlite_expression_engine` sync config option to evaluate Sync Streams with SQLite.
- Updated dependencies [17fd96b]
- Updated dependencies [6e2a57e]
- Updated dependencies [ec6df9f]
- Updated dependencies [99d33d5]
- Updated dependencies [cae92ce]
- Updated dependencies [5ac5345]
- Updated dependencies [15cb880]
- Updated dependencies [f2f5086]
- Updated dependencies [5b1b215]
- Updated dependencies [e2bf1ad]
- Updated dependencies [92cc83b]
- Updated dependencies [0aab0f9]
- Updated dependencies [15e2466]
- Updated dependencies [ebeaa3b]
- Updated dependencies [b116857]
- Updated dependencies [a94b6c3]
  - @powersync/service-core@1.22.0
  - @powersync/service-sync-rules@0.37.0
  - @powersync/lib-services-framework@0.9.5
  - @powersync/lib-service-mongodb@0.6.26

## 0.16.0

### Minor Changes

- 01c29c3: Avoid parameter results loaded from bucket storage exceeding the configured limit.
- 8afe719: When querying parameter rows, track which lookups resulted in which rows.

### Patch Changes

- cdb8993: Add `config.storage_version` configuration option.
- 7c7b525: [MongoDB] Log replication timing info per batch
- 040fffd: Improve consistency of logs and error messages
- 2b19fc3: Update first-party uuid dependencies to v14.
- Updated dependencies [f20f318]
- Updated dependencies [9add445]
- Updated dependencies [17503d1]
- Updated dependencies [ad9ea06]
- Updated dependencies [01c29c3]
- Updated dependencies [8afe719]
- Updated dependencies [b8f0195]
- Updated dependencies [cdb8993]
- Updated dependencies [7c7b525]
- Updated dependencies [824e229]
- Updated dependencies [6304a21]
- Updated dependencies [040fffd]
- Updated dependencies [9e474d3]
- Updated dependencies [423822c]
- Updated dependencies [2b19fc3]
  - @powersync/service-core@1.21.0
  - @powersync/service-sync-rules@0.36.0
  - @powersync/lib-services-framework@0.9.4
  - @powersync/service-types@0.15.2
  - @powersync/lib-service-mongodb@0.6.25
  - @powersync/service-jsonbig@0.17.13

## 0.15.4

### Patch Changes

- 756746c: Fix PSYNC_S2305 logging when parameter limit is exceeded.
- Updated dependencies [41875f7]
- Updated dependencies [85508d1]
- Updated dependencies [afc9890]
- Updated dependencies [2b72c2a]
- Updated dependencies [4611a49]
- Updated dependencies [b6a7896]
- Updated dependencies [2b72c2a]
- Updated dependencies [756746c]
  - @powersync/service-types@0.15.1
  - @powersync/service-core@1.20.5
  - @powersync/lib-service-mongodb@0.6.24
  - @powersync/lib-services-framework@0.9.3
  - @powersync/service-sync-rules@0.35.0

## 0.15.3

### Patch Changes

- Updated dependencies [df451c6]
- Updated dependencies [dea1e00]
- Updated dependencies [ada86f2]
- Updated dependencies [11b4deb]
  - @powersync/service-core@1.20.4
  - @powersync/service-sync-rules@0.34.1
  - @powersync/lib-services-framework@0.9.2
  - @powersync/lib-service-mongodb@0.6.23

## 0.15.2

### Patch Changes

- @powersync/service-core@1.20.3

## 0.15.1

### Patch Changes

- 7ee87d4: [MongoDB Storage] Add option to explicitly enable/disable parameter compacting, and improve abort behavior when compacting.
- 4c92c24: [Internal] Add a createWriter() API to replace startBatch().
- 206633f: [MongoDB Storage] Fix compact failing for buckets over 2GB in size.
- Updated dependencies [224c35e]
- Updated dependencies [acf1486]
- Updated dependencies [391c5ef]
- Updated dependencies [7ee87d4]
- Updated dependencies [99de8be]
- Updated dependencies [9daf965]
- Updated dependencies [4c92c24]
- Updated dependencies [3d230c2]
- Updated dependencies [206633f]
- Updated dependencies [3a0627e]
- Updated dependencies [275fd5f]
- Updated dependencies [7ce1b8e]
  - @powersync/service-sync-rules@0.34.0
  - @powersync/service-core@1.20.2
  - @powersync/lib-services-framework@0.9.1
  - @powersync/lib-service-mongodb@0.6.22

## 0.15.0

### Minor Changes

- 8c5bb3b: [Internal] Allow using multiple BucketStorageBatch instances concurrently.
- c15efc7: [Internal] Track and propagate source on buckets and parameter indexes to storage APIs.

### Patch Changes

- 642cb11: [Postgres Storage] Fix concurrency issue in compacting, leading to "[PSYNC_S1101] Unexpected PUT operation".
- Updated dependencies [8c5bb3b]
- Updated dependencies [dcddcf1]
- Updated dependencies [c15efc7]
- Updated dependencies [e7152ce]
- Updated dependencies [e150c5c]
- Updated dependencies [b410924]
  - @powersync/service-core@1.20.1
  - @powersync/lib-services-framework@0.9.0
  - @powersync/service-sync-rules@0.33.0
  - @powersync/lib-service-mongodb@0.6.21

## 0.14.0

### Minor Changes

- 8a4c34e: Refactor `BucketStorageFactory` and `PersistedSyncRulesContent` to be abstract classes instead of interfaces.
- 8bd83e8: Introduce storage versions.
- 83989b2: Store compiled sync plans in bucket storage.

### Patch Changes

- 354dac6: [MongoDB Storage] Fix query timeout on bucket_state during compact process in some extreme cases.
- Updated dependencies [15aea77]
- Updated dependencies [0998251]
- Updated dependencies [65f3c89]
- Updated dependencies [1c45667]
- Updated dependencies [8785a3f]
- Updated dependencies [8a4c34e]
- Updated dependencies [b440093]
- Updated dependencies [d7ff4ad]
- Updated dependencies [c683322]
- Updated dependencies [8bd83e8]
- Updated dependencies [83989b2]
- Updated dependencies [79a9729]
- Updated dependencies [5edd95f]
  - @powersync/lib-service-mongodb@0.6.20
  - @powersync/service-core@1.20.0
  - @powersync/service-types@0.15.0
  - @powersync/service-sync-rules@0.32.0
  - @powersync/lib-services-framework@0.8.3

## 0.13.2

### Patch Changes

- e21db9b: [MongoDB Storage] Revert logic for bucket checksum pre-calculations from 1.19.1
- Updated dependencies [a04252d]
  - @powersync/service-sync-rules@0.31.1
  - @powersync/lib-services-framework@0.8.2
  - @powersync/service-core@1.19.2
  - @powersync/lib-service-mongodb@0.6.19

## 0.13.1

### Patch Changes

- 2dc1cae: Fix listening of checkpoint watch events, causing sync delays for MySQL and SQL Server in some cases.
- 479997b: Introduce `BaseSyncConfig` to represent SQL-based sync rules and precompiled sync plans.
- d1c2228: [MongoDB Storage] Optimize the compact job, avoiding re-compacting buckets in the same job.
- Updated dependencies [0e99ce0]
- Updated dependencies [479997b]
- Updated dependencies [d1c2228]
- Updated dependencies [1a1a4cc]
  - @powersync/service-sync-rules@0.31.0
  - @powersync/service-core@1.19.1
  - @powersync/lib-services-framework@0.8.1
  - @powersync/lib-service-mongodb@0.6.18

## 0.13.0

### Minor Changes

- e578245: [Internal] Refactor sync rule representation to split out the parsed definitions from the hydrated state.

### Patch Changes

- 5d683cd: Add support for zstd and snappy compressors for MongoDB connections, in addition to zlib which was already supported.
- 3b2c512: Reduced log output for waiting replication pod
- Updated dependencies [5d683cd]
- Updated dependencies [05b9661]
- Updated dependencies [eaa04cc]
- Updated dependencies [781d0e3]
- Updated dependencies [e578245]
- Updated dependencies [3040079]
- Updated dependencies [3b2c512]
- Updated dependencies [a02cc58]
  - @powersync/lib-service-mongodb@0.6.17
  - @powersync/service-core@1.19.0
  - @powersync/service-sync-rules@0.30.0
  - @powersync/lib-services-framework@0.8.0
  - @powersync/service-types@0.14.0

## 0.12.16

### Patch Changes

- Updated dependencies [8fdbf8d]
- Updated dependencies [bdfd287]
  - @powersync/service-core@1.18.2
  - @powersync/service-sync-rules@0.29.10
  - @powersync/lib-services-framework@0.7.14
  - @powersync/lib-service-mongodb@0.6.16

## 0.12.15

### Patch Changes

- Updated dependencies [21b3a41]
  - @powersync/service-sync-rules@0.29.9
  - @powersync/lib-services-framework@0.7.13
  - @powersync/service-core@1.18.1
  - @powersync/lib-service-mongodb@0.6.15

## 0.12.14

### Patch Changes

- dc696b1: Clear replication errors when any replication progress has been made.
- b77bb2c: - First iteration of MSSQL replication using Change Data Capture (CDC).
  - Supports resumable snapshot replication
  - Uses CDC polling for replication
- Updated dependencies [dc696b1]
- Updated dependencies [b77bb2c]
  - @powersync/service-core@1.18.0
  - @powersync/service-types@0.13.3
  - @powersync/lib-services-framework@0.7.12
  - @powersync/lib-service-mongodb@0.6.14

## 0.12.13

### Patch Changes

- 57f7660: General client connections analytics added
- Updated dependencies [57f7660]
- Updated dependencies [c050acd]
- Updated dependencies [0156d10]
- Updated dependencies [6eee0b3]
  - @powersync/service-core@1.17.0
  - @powersync/service-types@0.13.2
  - @powersync/service-sync-rules@0.29.8
  - @powersync/lib-services-framework@0.7.11
  - @powersync/lib-service-mongodb@0.6.13

## 0.12.12

### Patch Changes

- Updated dependencies [fff0024]
  - @powersync/service-sync-rules@0.29.7
  - @powersync/service-core@1.16.3
  - @powersync/lib-services-framework@0.7.10
  - @powersync/lib-service-mongodb@0.6.12

## 0.12.11

### Patch Changes

- b364581: Avoid re-compacting recently compacted buckets.
- d889219: Fix memory leaks when retrying replication after errors.
- b364581: Reduce batch size for checksum pre-calculations to reduce timeouts.
- Updated dependencies [b364581]
- Updated dependencies [d889219]
- Updated dependencies [0ace0d3]
- Updated dependencies [7eb7957]
- Updated dependencies [b364581]
  - @powersync/service-core@1.16.2

## 0.12.10

### Patch Changes

- c6bdb4f: [MongoDB storage] Fix migration for indexes on connection_report_events.
- Updated dependencies [c6bdb4f]
  - @powersync/service-core@1.16.1

## 0.12.9

### Patch Changes

- 80fd68b: Add SDK usage reporting support.
- 88982d9: Migrate to trusted publishing
- Updated dependencies [b4fa979]
- Updated dependencies [80fd68b]
- Updated dependencies [c2bd0b0]
- Updated dependencies [0268858]
- Updated dependencies [88982d9]
  - @powersync/service-sync-rules@0.29.6
  - @powersync/service-core@1.16.0
  - @powersync/lib-services-framework@0.7.9
  - @powersync/service-types@0.13.1
  - @powersync/lib-service-mongodb@0.6.11
  - @powersync/service-jsonbig@0.17.12

## 0.12.8

### Patch Changes

- da7ecc6: Upgrade mongodb driver to improve stability.
- 5328802: [MongoDB Storage] Only compact modified buckets. Add index on bucket_state to handle large numbers of buckets when pre-calculating checksums or compacting, and skip small buckets.
- Updated dependencies [a98cecb]
- Updated dependencies [da7ecc6]
- Updated dependencies [5328802]
- Updated dependencies [704553e]
  - @powersync/service-sync-rules@0.29.5
  - @powersync/service-core@1.15.8
  - @powersync/lib-services-framework@0.7.8
  - @powersync/lib-service-mongodb@0.6.10

## 0.12.7

### Patch Changes

- d976830: Fix SnapshotTooOld on parameter queries in some cases.
- Updated dependencies [d976830]
  - @powersync/service-core@1.15.7

## 0.12.6

### Patch Changes

- Updated dependencies [221289d]
  - @powersync/service-core@1.15.6
  - @powersync/service-sync-rules@0.29.4
  - @powersync/lib-services-framework@0.7.7
  - @powersync/lib-service-mongodb@0.6.9

## 0.12.5

### Patch Changes

- Updated dependencies [f34da91]
  - @powersync/service-sync-rules@0.29.3
  - @powersync/lib-services-framework@0.7.6
  - @powersync/service-core@1.15.5
  - @powersync/lib-service-mongodb@0.6.8

## 0.12.4

### Patch Changes

- a2b8bb0: Avoid frequent write checkpoint lookups when the user does not have one.
- Updated dependencies [17aae6d]
- Updated dependencies [a2b8bb0]
- Updated dependencies [f400b0f]
  - @powersync/service-sync-rules@0.29.2
  - @powersync/service-core@1.15.4
  - @powersync/lib-services-framework@0.7.5
  - @powersync/lib-service-mongodb@0.6.7

## 0.12.3

### Patch Changes

- f1b4cef: Fix checksum calculation issues with large buckets.
- Updated dependencies [9681b4c]
- Updated dependencies [f1b4cef]
  - @powersync/service-sync-rules@0.29.1
  - @powersync/service-core@1.15.3
  - @powersync/lib-services-framework@0.7.4
  - @powersync/lib-service-mongodb@0.6.6

## 0.12.2

### Patch Changes

- bec7496: Fix "E11000 duplicate key error collection: powersync_demo.bucket_state" in some cases on sync rules deploy
- 725daa1: Fix rare issue of incorrect checksums on fallback after checksum query timed out.
- Updated dependencies [bec7496]
  - @powersync/service-core@1.15.2

## 0.12.1

### Patch Changes

- 6352283: Fix pre-computing of checksums after intial replication causing replication timeouts
- 6352283: Improve performance of the compact job
- Updated dependencies [6352283]
- Updated dependencies [6352283]
  - @powersync/service-core@1.15.1
  - @powersync/lib-service-mongodb@0.6.5

## 0.12.0

### Minor Changes

- 6d4a4d1: Create a persisted checksum cache when compacting buckets.

### Patch Changes

- 6315334: [MongoDB Storage] Increase checksum timeouts
- 060b829: Update license abbreviation to FSL-1.1-ALv2.
- d49bebe: - Hooked up the MySQL binlog heartbeat events with the bucket batch keepalive mechanism.
  Heartbeat events will now update the latest keepalive timestamp in the sync rules.
- Updated dependencies [6d4a4d1]
- Updated dependencies [b0b8ae9]
- Updated dependencies [d2be184]
- Updated dependencies [29a368e]
- Updated dependencies [c27e1c8]
- Updated dependencies [5284fb5]
- Updated dependencies [18435a4]
- Updated dependencies [5284fb5]
- Updated dependencies [f56acce]
- Updated dependencies [6fd0242]
- Updated dependencies [6315334]
- Updated dependencies [86807d0]
- Updated dependencies [060b829]
- Updated dependencies [d49bebe]
  - @powersync/service-core@1.15.0
  - @powersync/service-sync-rules@0.29.0
  - @powersync/service-types@0.13.0
  - @powersync/lib-service-mongodb@0.6.4
  - @powersync/lib-services-framework@0.7.3
  - @powersync/service-jsonbig@0.17.11

## 0.11.0

### Minor Changes

- b1add5a: [MongoDB Storage] Compact action now also compacts parameter lookup storage.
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

- Updated dependencies [b1add5a]
- Updated dependencies [2378e36]
- Updated dependencies [4a34a51]
- Updated dependencies [4ebc3bf]
- Updated dependencies [2378e36]
- Updated dependencies [1aafdaf]
- Updated dependencies [d56eeb9]
- Updated dependencies [d4db4e2]
  - @powersync/service-core@1.14.0
  - @powersync/service-sync-rules@0.28.0
  - @powersync/lib-services-framework@0.7.2
  - @powersync/lib-service-mongodb@0.6.3

## 0.10.4

### Patch Changes

- a60f2c7: [MongoDB Storage] Improve error messages for checksum query timeouts
- 71cf892: Add 'powersync' or 'powersync-storage' as the app name for database connections.
- Updated dependencies [a60f2c7]
- Updated dependencies [71cf892]
- Updated dependencies [ba1ceef]
- Updated dependencies [60bf5f9]
- Updated dependencies [f1431b6]
  - @powersync/lib-service-mongodb@0.6.2
  - @powersync/service-core@1.13.4
  - @powersync/service-types@0.12.1
  - @powersync/lib-services-framework@0.7.1

## 0.10.3

### Patch Changes

- Updated dependencies [3e7d629]
- Updated dependencies [e8cb8db]
  - @powersync/service-core@1.13.3

## 0.10.2

### Patch Changes

- Updated dependencies [c002948]
  - @powersync/service-core@1.13.2

## 0.10.1

### Patch Changes

- 1b326fb: [MongoDB Storage] Fix checksum calculations in buckets with more than 4 million operations
- Updated dependencies [1b326fb]
  - @powersync/service-core@1.13.1

## 0.10.0

### Minor Changes

- 0ccd470: Add powersync_replication_lag_seconds metric
- 951b010: Implement resuming of initial replication snapshots.
- d235f7b: [MongoDB Storage] Remove change streams on bucket storage database due to performance overhead.

### Patch Changes

- 1907356: Cleanly interrupt clearing of storage when the process is stopped/restarted.
- f9e8673: [MongoDB Storage] Handle connection errors on startup
- Updated dependencies [08b7aa9]
- Updated dependencies [0ccd470]
- Updated dependencies [1907356]
- Updated dependencies [951b010]
- Updated dependencies [d235f7b]
- Updated dependencies [f9e8673]
  - @powersync/service-core@1.13.0
  - @powersync/service-types@0.12.0
  - @powersync/lib-services-framework@0.7.0
  - @powersync/lib-service-mongodb@0.6.1

## 0.9.5

### Patch Changes

- 5b39039: Cleanup on internal sync rules implementation and APIs.
- Updated dependencies [100ccec]
- Updated dependencies [b57f938]
- Updated dependencies [5b39039]
  - @powersync/service-core@1.12.1
  - @powersync/service-sync-rules@0.27.0

## 0.9.4

### Patch Changes

- 94f657d: Add additional log metadata to sync requests.
- Updated dependencies [ca0a566]
- Updated dependencies [9dc4e01]
- Updated dependencies [94f657d]
- Updated dependencies [05c24d2]
- Updated dependencies [d154682]
- Updated dependencies [c672380]
- Updated dependencies [ca0a566]
- Updated dependencies [ca0a566]
- Updated dependencies [d869876]
  - @powersync/service-core@1.12.0
  - @powersync/lib-services-framework@0.6.0
  - @powersync/service-sync-rules@0.26.1
  - @powersync/lib-service-mongodb@0.6.0
  - @powersync/service-types@0.11.0

## 0.9.3

### Patch Changes

- 23ec406: Fix has_more and other data batch metadata
- 64e51d1: Fixed opentelemetry observable gauge value provider ignoring 0 values
- Updated dependencies [08f6ae8]
- Updated dependencies [23ec406]
- Updated dependencies [64e51d1]
  - @powersync/lib-service-mongodb@0.5.2
  - @powersync/service-core@1.11.3
  - @powersync/lib-services-framework@0.5.4

## 0.9.2

### Patch Changes

- Updated dependencies [ac6ae0d]
  - @powersync/service-sync-rules@0.26.0
  - @powersync/service-core@1.11.2

## 0.9.1

### Patch Changes

- 08e6e92: Fix slow clearing of bucket_parameters collection.
- Updated dependencies [08e6e92]
  - @powersync/service-core@1.11.1

## 0.9.0

### Minor Changes

- d1b83ce: Refactored Metrics to use a MetricsEngine which is telemetry framework agnostic.

### Patch Changes

- Updated dependencies [d1b83ce]
  - @powersync/service-core@1.11.0
  - @powersync/service-types@0.10.0

## 0.8.2

### Patch Changes

- Updated dependencies [a9b79a5]
  - @powersync/service-core@1.10.2

## 0.8.1

### Patch Changes

- @powersync/service-core@1.10.1

## 0.8.0

### Minor Changes

- 833e8f2: [MongoDB Storage] Stream write checkpoint changes instead of polling, reducing overhead for large numbers of concurrent connections
- bfece49: Cache parameter queries and buckets to reduce incremental sync overhead

### Patch Changes

- Updated dependencies [833e8f2]
- Updated dependencies [833e8f2]
- Updated dependencies [bfece49]
- Updated dependencies [2cb5252]
  - @powersync/service-core@1.10.0
  - @powersync/service-sync-rules@0.25.0

## 0.7.2

### Patch Changes

- Updated dependencies [f049f68]
- Updated dependencies [8601d6c]
  - @powersync/service-core@1.9.0

## 0.7.1

### Patch Changes

- 7d1cd98: Skip large rows, rather than causing hard replication errors
- Updated dependencies [7348ea0]
- Updated dependencies [7d1cd98]
  - @powersync/service-core@1.8.1
  - @powersync/lib-service-mongodb@0.5.1

## 0.7.0

### Minor Changes

- 698467c: Use bigint everywhere internally for OpId.
- ba7baeb: Make some service limits configurable.

### Patch Changes

- Updated dependencies [0298720]
- Updated dependencies [698467c]
- Updated dependencies [ba7baeb]
  - @powersync/service-sync-rules@0.24.1
  - @powersync/service-core@1.8.0
  - @powersync/lib-service-mongodb@0.5.0
  - @powersync/service-types@0.9.0

## 0.6.2

### Patch Changes

- 0dd746a: Improve intial replication performance for MongoDB by avoiding sessions.
  - @powersync/service-core@1.7.2

## 0.6.1

### Patch Changes

- b4fe4ae: Upgrade mongodb and bson packages, removing the need for some workarounds.
- 88ab679: Keep serving current data when restarting replication due to errors.
- 2f75fd7: Improve handling of some edge cases which could trigger truncating of synced tables.
- 346382e: Unified compacting options between storage providers.
- Updated dependencies [b4fe4ae]
- Updated dependencies [88ab679]
- Updated dependencies [2f75fd7]
- Updated dependencies [346382e]
- Updated dependencies [9b1868d]
  - @powersync/service-core@1.7.1
  - @powersync/lib-services-framework@0.5.3
  - @powersync/lib-service-mongodb@0.4.3

## 0.6.0

### Minor Changes

- 436eee6: Minor optimizations to new checkpoint calulations.

### Patch Changes

- 88d4cb3: Fix signed integer overflow issue for int64 values from MongoDB.
- Updated dependencies [436eee6]
- Updated dependencies [15283d4]
- Updated dependencies [88d4cb3]
- Updated dependencies [f55e36a]
  - @powersync/service-core@1.7.0
  - @powersync/service-sync-rules@0.24.0
  - @powersync/lib-services-framework@0.5.2
  - @powersync/lib-service-mongodb@0.4.2

## 0.5.1

### Patch Changes

- Updated dependencies [ffc8d98]
  - @powersync/service-core@0.18.1

## 0.5.0

### Minor Changes

- 4b43cdb: Exit replication process when sync rules are not valid; configurable with a new `sync_rules.exit_on_error` option.

### Patch Changes

- Updated dependencies [e26e434]
- Updated dependencies [4b43cdb]
- Updated dependencies [9a9e668]
  - @powersync/service-sync-rules@0.23.4
  - @powersync/service-core@0.18.0
  - @powersync/service-types@0.8.0
  - @powersync/lib-services-framework@0.5.1
  - @powersync/lib-service-mongodb@0.4.1

## 0.4.0

### Minor Changes

- 23fb49f: Added the ability to skip creating empty sync checkpoints if no changes were present in a batch.

### Patch Changes

- Updated dependencies [23fb49f]
  - @powersync/service-core@0.17.0

## 0.3.2

### Patch Changes

- Updated dependencies [5043a82]
  - @powersync/service-sync-rules@0.23.3
  - @powersync/service-core@0.16.1

## 0.3.1

### Patch Changes

- f049aa9: Introduce standard error codes
- Updated dependencies [f049aa9]
- Updated dependencies [8675236]
- Updated dependencies [f049aa9]
- Updated dependencies [8675236]
- Updated dependencies [8675236]
- Updated dependencies [f049aa9]
  - @powersync/service-core@0.16.0
  - @powersync/service-sync-rules@0.23.2
  - @powersync/service-types@0.7.1
  - @powersync/lib-services-framework@0.5.0
  - @powersync/lib-service-mongodb@0.4.0

## 0.3.0

### Minor Changes

- 9d9ff08: Updated BucketStorageFactory to use AsyncDisposable

### Patch Changes

- Updated dependencies [9d9ff08]
- Updated dependencies [9d9ff08]
- Updated dependencies [9d9ff08]
  - @powersync/service-core@0.15.0
  - @powersync/lib-services-framework@0.4.0
  - @powersync/lib-service-mongodb@0.3.1

## 0.2.0

### Minor Changes

- 9709b2d: Shared MongoDB dependency between modules. This should help avoid potential multiple versions of MongoDB being present in a project.

### Patch Changes

- Updated dependencies [9709b2d]
  - @powersync/lib-service-mongodb@0.3.0

## 0.1.0

### Minor Changes

- fea550f: Moved MongoDB sync bucket storage implementation to the MongoDB module.

### Patch Changes

- Updated dependencies [fea550f]
- Updated dependencies [fea550f]
- Updated dependencies [48320b5]
- Updated dependencies [fea550f]
  - @powersync/service-core@0.14.0
  - @powersync/lib-services-framework@0.3.0
  - @powersync/service-sync-rules@0.23.1
  - @powersync/service-types@0.7.0
  - @powersync/lib-service-mongodb@0.2.0
