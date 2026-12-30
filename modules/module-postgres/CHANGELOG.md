# @powersync/service-module-postgres

## 0.23.18

### Patch Changes

- Updated dependencies [c0dfa65]
  - @powersync/lib-service-postgres@0.5.16
  - @powersync/service-core@1.32.4
  - @powersync/service-types@0.22.1

## 0.23.17

### Patch Changes

- c7915d8: Update dependencies to avoid audit warnings
- Updated dependencies [3348425]
- Updated dependencies [b639ca8]
- Updated dependencies [063c528]
  - @powersync/service-sync-rules@0.45.6
  - @powersync/service-core@1.32.3
  - @powersync/service-jpgwire@0.21.29
  - @powersync/lib-services-framework@0.10.12
  - @powersync/lib-service-postgres@0.5.15

## 0.23.16

### Patch Changes

- Updated dependencies [2c5a8a3]
  - @powersync/lib-services-framework@0.10.11
  - @powersync/service-core@1.32.2
  - @powersync/lib-service-postgres@0.5.14

## 0.23.15

### Patch Changes

- Updated dependencies [9b9844f]
- Updated dependencies [c0b7e6a]
  - @powersync/service-core@1.32.1
  - @powersync/service-sync-rules@0.45.5
  - @powersync/lib-services-framework@0.10.10
  - @powersync/lib-service-postgres@0.5.13

## 0.23.14

### Patch Changes

- Updated dependencies [4d8334d]
- Updated dependencies [e72e251]
- Updated dependencies [4fe0c64]
- Updated dependencies [adbe85a]
- Updated dependencies [32e22cb]
- Updated dependencies [e4f7204]
  - @powersync/service-core@1.32.0
  - @powersync/service-types@0.22.0
  - @powersync/lib-services-framework@0.10.9
  - @powersync/service-sync-rules@0.45.4
  - @powersync/lib-service-postgres@0.5.12

## 0.23.13

### Patch Changes

- @powersync/service-core@1.31.1

## 0.23.12

### Patch Changes

- Updated dependencies [88f65dd]
  - @powersync/service-core@1.31.0
  - @powersync/service-sync-rules@0.45.3
  - @powersync/lib-services-framework@0.10.8
  - @powersync/lib-service-postgres@0.5.11

## 0.23.11

### Patch Changes

- Updated dependencies [67767c0]
- Updated dependencies [cf6c97d]
- Updated dependencies [1100d35]
- Updated dependencies [c47945b]
  - @powersync/service-sync-rules@0.45.2
  - @powersync/service-core@1.30.0
  - @powersync/lib-services-framework@0.10.7
  - @powersync/lib-service-postgres@0.5.10

## 0.23.10

### Patch Changes

- Updated dependencies [9b0fce0]
  - @powersync/service-core@1.29.1

## 0.23.9

### Patch Changes

- baea889: [MongoDB Storage] Increase replication performance by pipelining replication work.
- 136f733: Add the `slot_failover` boolean option for PostgreSQL sources, allowing replication slots to sync to physical standbys during switchovers.
- Updated dependencies [de9deec]
- Updated dependencies [baea889]
- Updated dependencies [9bebc41]
- Updated dependencies [41eef38]
  - @powersync/service-core@1.29.0
  - @powersync/service-jsonbig@0.18.0
  - @powersync/service-jpgwire@0.21.28
  - @powersync/service-sync-rules@0.45.1
  - @powersync/lib-services-framework@0.10.6
  - @powersync/lib-service-postgres@0.5.9

## 0.23.8

### Patch Changes

- Updated dependencies [05167d9]
  - @powersync/service-core@1.28.3

## 0.23.7

### Patch Changes

- @powersync/service-core@1.28.2

## 0.23.6

### Patch Changes

- Updated dependencies [a564bf5]
  - @powersync/service-core@1.28.1

## 0.23.5

### Patch Changes

- ebba2a3: Tweak replication job abort handling.
- 574ddbd: Change license from FSL to Apache-2.0
- 071507a: Use the context-owned `SyncConfigEngine` for configured sync config loading and validation, sharing source-specific parsing defaults and capability checks with diagnostics. Reject new sync configs with fatal errors before storing them for replication, while retaining diagnostics when `exit_on_error` is disabled.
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
  - @powersync/lib-service-postgres@0.5.8
  - @powersync/lib-services-framework@0.10.5
  - @powersync/service-jpgwire@0.21.27
  - @powersync/service-jsonbig@0.17.14
  - @powersync/service-types@0.21.0

## 0.23.4

### Patch Changes

- @powersync/service-core@1.27.2

## 0.23.3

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
  - @powersync/service-jpgwire@0.21.26
  - @powersync/lib-service-postgres@0.5.7

## 0.23.2

### Patch Changes

- ae69813: Fix test-connection command for Postgres.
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
  - @powersync/lib-service-postgres@0.5.6
  - @powersync/lib-services-framework@0.10.3
  - @powersync/service-jpgwire@0.21.25

## 0.23.1

### Patch Changes

- Updated dependencies [f842b4e]
- Updated dependencies [5ae6f75]
  - @powersync/service-core@1.26.1
  - @powersync/service-sync-rules@0.42.0
  - @powersync/lib-services-framework@0.10.2
  - @powersync/service-jpgwire@0.21.24
  - @powersync/lib-service-postgres@0.5.5

## 0.23.0

### Minor Changes

- 189bd9e: Add storage_version: 4 as a stable storage version.
- 2725f87: Add a `snapshot_socket_timeout` connection option for the idle timeout of snapshot connection sockets. Defaults to the previous fixed 30 seconds. When storage flushes stall the snapshot loop for longer than the timeout (for example when replicating while an active sync rules instance is streaming on the same storage), the source connection is killed mid-snapshot; raising the timeout avoids the reconnect cycle.

### Patch Changes

- 4e4063b: Optimize runtime type checks, closes https://github.com/powersync-ja/powersync-service/issues/771.
- 2407f71: Apply timeouts and abortSignal handling to all S3 operations. The broad timeouts can be configured using the new `storage.object_storage.defaults_mode` option, or the `AWS_DEFAULTS_MODE` environment variable. Upgrade S3 SDK to fix further timeout issues.
- a997c88: Restructure MongoDB V3 bucket compacting.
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
  - @powersync/lib-service-postgres@0.5.4
  - @powersync/lib-services-framework@0.10.1
  - @powersync/service-jpgwire@0.21.23

## 0.22.1

### Patch Changes

- Updated dependencies [27b56cb]
- Updated dependencies [798d739]
  - @powersync/service-core@1.25.0

## 0.22.0

### Minor Changes

- 087b61e: Configurable heartbeat_interval_seconds for MongoDB, Postgres, SQL Server.
- 2189250: Add `/sync/checkpoint-request` for client-supplied checkpoint request ids, previously called write checkpoint ids. The route returns the stored `checkpoint_request_id`, storage now treats managed request ids as monotonic per user/client, custom checkpoint request ids continue to use the existing `checkpoint` field for backwards compatibility, and `checkpoint_requested_at` metadata lets compact jobs remove expired request-derived checkpoint records.

  This release includes storage migrations for the checkpoint request metadata. Self-hosters should run migrations as part of the upgrade.

- be42e25: Support wildcard schemas in Sync Streams (e.g. `SELECT * FROM "%".assets`), with the matched schema available as `assets.schema()`, the table name as `assets.table_name()` and the matched wildcard table suffix as `assets.table_suffix()` for use in filters and bucket parameters.

### Patch Changes

- Updated dependencies [087b61e]
- Updated dependencies [2189250]
- Updated dependencies [922f974]
- Updated dependencies [c4860c9]
- Updated dependencies [483415d]
- Updated dependencies [8daa300]
- Updated dependencies [aab068b]
- Updated dependencies [123c801]
- Updated dependencies [37591e9]
- Updated dependencies [be42e25]
- Updated dependencies [cb4c627]
  - @powersync/service-core@1.24.0
  - @powersync/lib-services-framework@0.10.0
  - @powersync/service-types@0.17.0
  - @powersync/service-sync-rules@0.40.0
  - @powersync/lib-service-postgres@0.5.3
  - @powersync/service-jpgwire@0.21.22

## 0.21.3

### Patch Changes

- Updated dependencies [ea71bf3]
- Updated dependencies [ea31f64]
- Updated dependencies [edc6ed4]
  - @powersync/service-sync-rules@0.39.0
  - @powersync/service-core@1.23.3
  - @powersync/lib-services-framework@0.9.8
  - @powersync/service-jpgwire@0.21.21
  - @powersync/lib-service-postgres@0.5.2

## 0.21.2

### Patch Changes

- e4f683d: [MongoDB Storage] Add experimental option to allow reading data from secondaries.
- df9ab1e: Batch concurrent write checkpoint requests and increase request limits to improve throughput.
- Updated dependencies [71d4a0a]
- Updated dependencies [e4f683d]
- Updated dependencies [71d4a0a]
- Updated dependencies [a6ae678]
- Updated dependencies [c2edf86]
- Updated dependencies [df9ab1e]
  - @powersync/service-core@1.23.2
  - @powersync/service-sync-rules@0.38.1
  - @powersync/service-types@0.16.1
  - @powersync/lib-services-framework@0.9.7
  - @powersync/lib-service-postgres@0.5.1

## 0.21.1

### Patch Changes

- Updated dependencies [7e65360]
  - @powersync/service-core@1.23.1

## 0.21.0

### Minor Changes

- a91a08f: [Experimental] Enable incremental reprocessing for MongoDB source + MongoDB storage. This includes significant changes to the v3 storage format.

### Patch Changes

- Updated dependencies [a91a08f]
- Updated dependencies [184c39f]
- Updated dependencies [c3f75df]
- Updated dependencies [4bd35ea]
  - @powersync/service-core@1.23.0
  - @powersync/lib-service-postgres@0.5.0
  - @powersync/service-types@0.16.0
  - @powersync/service-sync-rules@0.38.0
  - @powersync/lib-services-framework@0.9.6
  - @powersync/service-jpgwire@0.21.20

## 0.20.0

### Minor Changes

- e2bf1ad: [Internal] rework resolveTables to handle multiple SourceTables.
- 15e2466: [MongoDB] Support snapshotting concurrently with streaming in storage v3+.
- ebeaa3b: [Postgres] Skip storing a redundant copy of replicated rows in `current_data` for tables with `REPLICA IDENTITY FULL`.

### Patch Changes

- 6e2a57e: Refactor HydratedSyncConfig to support multiple SyncConfigs.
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
  - @powersync/service-jpgwire@0.21.19
  - @powersync/lib-service-postgres@0.4.28

## 0.19.5

### Patch Changes

- 9add445: Fix initSlot phase detection for snapshot failures requiring operator intervention and add WAL budget warnings to diagnostics API.
- cdb8993: Add `config.storage_version` configuration option.
- 040fffd: Improve consistency of logs and error messages
- 75174c4: Improve Postgres query errors.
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
- Updated dependencies [75174c4]
- Updated dependencies [423822c]
- Updated dependencies [2b19fc3]
  - @powersync/service-core@1.21.0
  - @powersync/service-sync-rules@0.36.0
  - @powersync/lib-services-framework@0.9.4
  - @powersync/service-types@0.15.2
  - @powersync/service-jsonbig@0.17.13
  - @powersync/service-jpgwire@0.21.18
  - @powersync/lib-service-postgres@0.4.27

## 0.19.4

### Patch Changes

- 41875f7: Detect WAL slot invalidation mid-snapshot, warn on WAL budget depletion, block futile retries, and surface WAL budget in the diagnostics API.
- 89020fe: Optimize Postgres validation checks to use fewer round-trips.
- Updated dependencies [41875f7]
- Updated dependencies [afc9890]
- Updated dependencies [2b72c2a]
- Updated dependencies [4611a49]
- Updated dependencies [b6a7896]
- Updated dependencies [2b72c2a]
- Updated dependencies [756746c]
  - @powersync/service-types@0.15.1
  - @powersync/service-core@1.20.5
  - @powersync/lib-services-framework@0.9.3
  - @powersync/service-sync-rules@0.35.0
  - @powersync/lib-service-postgres@0.4.26
  - @powersync/service-jpgwire@0.21.17

## 0.19.3

### Patch Changes

- 11b4deb: Restructure `powersync_replication_lag_seconds` metric.
- Updated dependencies [df451c6]
- Updated dependencies [dea1e00]
- Updated dependencies [ada86f2]
- Updated dependencies [11b4deb]
  - @powersync/service-core@1.20.4
  - @powersync/lib-service-postgres@0.4.25
  - @powersync/service-sync-rules@0.34.1
  - @powersync/lib-services-framework@0.9.2
  - @powersync/service-jpgwire@0.21.16

## 0.19.2

### Patch Changes

- @powersync/service-core@1.20.3

## 0.19.1

### Patch Changes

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
  - @powersync/service-jpgwire@0.21.15
  - @powersync/lib-service-postgres@0.4.24

## 0.19.0

### Minor Changes

- 8c5bb3b: [Internal] Allow using multiple BucketStorageBatch instances concurrently.
- c15efc7: [Internal] Track and propagate source on buckets and parameter indexes to storage APIs.

### Patch Changes

- Updated dependencies [8c5bb3b]
- Updated dependencies [dcddcf1]
- Updated dependencies [c15efc7]
- Updated dependencies [e7152ce]
- Updated dependencies [e150c5c]
- Updated dependencies [b410924]
  - @powersync/service-core@1.20.1
  - @powersync/lib-services-framework@0.9.0
  - @powersync/service-sync-rules@0.33.0
  - @powersync/lib-service-postgres@0.4.23
  - @powersync/service-jpgwire@0.21.14

## 0.18.0

### Minor Changes

- 8bd83e8: Introduce storage versions.

### Patch Changes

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
  - @powersync/lib-service-postgres@0.4.22
  - @powersync/service-jpgwire@0.21.13
  - @powersync/service-core@1.20.0
  - @powersync/service-types@0.15.0
  - @powersync/service-sync-rules@0.32.0
  - @powersync/lib-services-framework@0.8.3

## 0.17.2

### Patch Changes

- Updated dependencies [a04252d]
  - @powersync/service-sync-rules@0.31.1
  - @powersync/lib-services-framework@0.8.2
  - @powersync/service-jpgwire@0.21.12
  - @powersync/service-core@1.19.2
  - @powersync/lib-service-postgres@0.4.21

## 0.17.1

### Patch Changes

- 479997b: Introduce `BaseSyncConfig` to represent SQL-based sync rules and precompiled sync plans.
- Updated dependencies [0e99ce0]
- Updated dependencies [479997b]
- Updated dependencies [d1c2228]
- Updated dependencies [1a1a4cc]
  - @powersync/service-sync-rules@0.31.0
  - @powersync/service-core@1.19.1
  - @powersync/lib-services-framework@0.8.1
  - @powersync/service-jpgwire@0.21.11
  - @powersync/lib-service-postgres@0.4.20

## 0.17.0

### Minor Changes

- e578245: [Internal] Refactor sync rule representation to split out the parsed definitions from the hydrated state.

### Patch Changes

- e6921dd: Remove unused dependencies.
- Updated dependencies [05b9661]
- Updated dependencies [eaa04cc]
- Updated dependencies [781d0e3]
- Updated dependencies [e578245]
- Updated dependencies [3040079]
- Updated dependencies [3b2c512]
- Updated dependencies [a02cc58]
- Updated dependencies [e108ffd]
  - @powersync/service-core@1.19.0
  - @powersync/service-sync-rules@0.30.0
  - @powersync/lib-services-framework@0.8.0
  - @powersync/service-types@0.14.0
  - @powersync/service-jpgwire@0.21.10
  - @powersync/lib-service-postgres@0.4.19

## 0.16.16

### Patch Changes

- a4ead94: Fix decoding arrays of enums, fix decoding `box[]` columns during initial replication.
- bdfd287: Add the `timestamp_max_precision` option for sync rules. It can be set to `seconds`, `milliseconds` or `microseconds` to restrict the precision of synced datetime values.
- c2da2be: Update `pgwire` to version `0.8.1`.
- Updated dependencies [8fdbf8d]
- Updated dependencies [bdfd287]
- Updated dependencies [c2da2be]
  - @powersync/service-core@1.18.2
  - @powersync/service-sync-rules@0.29.10
  - @powersync/service-jpgwire@0.21.9
  - @powersync/lib-services-framework@0.7.14
  - @powersync/lib-service-postgres@0.4.18

## 0.16.15

### Patch Changes

- Updated dependencies [21b3a41]
  - @powersync/service-sync-rules@0.29.9
  - @powersync/lib-services-framework@0.7.13
  - @powersync/service-jpgwire@0.21.8
  - @powersync/service-core@1.18.1
  - @powersync/lib-service-postgres@0.4.17

## 0.16.14

### Patch Changes

- b77bb2c: - First iteration of MSSQL replication using Change Data Capture (CDC).
  - Supports resumable snapshot replication
  - Uses CDC polling for replication
- Updated dependencies [dc696b1]
- Updated dependencies [b77bb2c]
  - @powersync/service-core@1.18.0
  - @powersync/service-types@0.13.3
  - @powersync/lib-service-postgres@0.4.16
  - @powersync/lib-services-framework@0.7.12

## 0.16.13

### Patch Changes

- Updated dependencies [57f7660]
- Updated dependencies [c050acd]
- Updated dependencies [0156d10]
- Updated dependencies [6eee0b3]
- Updated dependencies [82c490e]
  - @powersync/service-core@1.17.0
  - @powersync/service-types@0.13.2
  - @powersync/service-sync-rules@0.29.8
  - @powersync/service-jpgwire@0.21.7
  - @powersync/lib-service-postgres@0.4.15
  - @powersync/lib-services-framework@0.7.11

## 0.16.12

### Patch Changes

- fff0024: [Postgres] Fix custom type parsing on initial replication
- Updated dependencies [fff0024]
  - @powersync/service-sync-rules@0.29.7
  - @powersync/service-core@1.16.3
  - @powersync/lib-services-framework@0.7.10
  - @powersync/service-jpgwire@0.21.6
  - @powersync/lib-service-postgres@0.4.14

## 0.16.11

### Patch Changes

- d889219: Fix memory leaks when retrying replication after errors.
- 7eb7957: [Postgres] Remove usage of pg_logical_slot_peek_binary_changes due to performance issues in some cases
- Updated dependencies [b364581]
- Updated dependencies [d889219]
- Updated dependencies [0ace0d3]
- Updated dependencies [7eb7957]
- Updated dependencies [b364581]
  - @powersync/service-core@1.16.2

## 0.16.10

### Patch Changes

- Updated dependencies [c6bdb4f]
  - @powersync/service-core@1.16.1

## 0.16.9

### Patch Changes

- 0e9aa94: Improve replication slot health detection, automatically re-creating "lost" slots.
- 80fd68b: Add SDK usage reporting support.
- 88982d9: Migrate to trusted publishing
- Updated dependencies [b4fa979]
- Updated dependencies [0e9aa94]
- Updated dependencies [80fd68b]
- Updated dependencies [c2bd0b0]
- Updated dependencies [0268858]
- Updated dependencies [88982d9]
  - @powersync/service-sync-rules@0.29.6
  - @powersync/lib-service-postgres@0.4.13
  - @powersync/service-core@1.16.0
  - @powersync/lib-services-framework@0.7.9
  - @powersync/service-types@0.13.1
  - @powersync/service-jpgwire@0.21.5
  - @powersync/service-jsonbig@0.17.12

## 0.16.8

### Patch Changes

- Updated dependencies [a98cecb]
- Updated dependencies [da7ecc6]
- Updated dependencies [5328802]
- Updated dependencies [704553e]
  - @powersync/service-sync-rules@0.29.5
  - @powersync/service-core@1.15.8
  - @powersync/lib-services-framework@0.7.8
  - @powersync/service-jpgwire@0.21.4
  - @powersync/lib-service-postgres@0.4.12

## 0.16.7

### Patch Changes

- Updated dependencies [d976830]
  - @powersync/service-core@1.15.7

## 0.16.6

### Patch Changes

- 221289d: Correctly handle custom types in primary keys.
- Updated dependencies [221289d]
  - @powersync/service-core@1.15.6
  - @powersync/service-sync-rules@0.29.4
  - @powersync/lib-services-framework@0.7.7
  - @powersync/service-jpgwire@0.21.3
  - @powersync/lib-service-postgres@0.4.11

## 0.16.5

### Patch Changes

- Updated dependencies [f34da91]
  - @powersync/service-sync-rules@0.29.3
  - @powersync/lib-services-framework@0.7.6
  - @powersync/service-jpgwire@0.21.2
  - @powersync/service-core@1.15.5
  - @powersync/lib-service-postgres@0.4.10

## 0.16.4

### Patch Changes

- Updated dependencies [17aae6d]
- Updated dependencies [a2b8bb0]
- Updated dependencies [f400b0f]
  - @powersync/service-sync-rules@0.29.2
  - @powersync/service-core@1.15.4
  - @powersync/lib-services-framework@0.7.5
  - @powersync/service-jpgwire@0.21.1
  - @powersync/lib-service-postgres@0.4.9

## 0.16.3

### Patch Changes

- 9681b4c: Add the `custom_postgres_types` compatibility option. When enabled, domain, composite, enum, range, multirange and custom array types will get synced in a JSON representation instead of the raw postgres wire format.
- Updated dependencies [9681b4c]
- Updated dependencies [9681b4c]
- Updated dependencies [f1b4cef]
  - @powersync/service-sync-rules@0.29.1
  - @powersync/service-jpgwire@0.21.0
  - @powersync/service-core@1.15.3
  - @powersync/lib-services-framework@0.7.4
  - @powersync/lib-service-postgres@0.4.8

## 0.16.2

### Patch Changes

- Updated dependencies [bec7496]
  - @powersync/service-core@1.15.2

## 0.16.1

### Patch Changes

- 6352283: Fix pre-computing of checksums after intial replication causing replication timeouts
- Updated dependencies [6352283]
- Updated dependencies [6352283]
  - @powersync/service-core@1.15.1

## 0.16.0

### Minor Changes

- 6d4a4d1: Create a persisted checksum cache when compacting buckets.

### Patch Changes

- 060b829: Update license abbreviation to FSL-1.1-ALv2.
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
  - @powersync/lib-service-postgres@0.4.7
  - @powersync/lib-services-framework@0.7.3
  - @powersync/service-jpgwire@0.20.2
  - @powersync/service-jsonbig@0.17.11

## 0.15.0

### Minor Changes

- 2378e36: Drop support for legacy Supabase keys via app.settings.jwt_secret.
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

- Updated dependencies [b1add5a]
- Updated dependencies [2378e36]
- Updated dependencies [4a34a51]
- Updated dependencies [4ebc3bf]
- Updated dependencies [2378e36]
- Updated dependencies [a882b94]
- Updated dependencies [1aafdaf]
- Updated dependencies [d56eeb9]
- Updated dependencies [d4db4e2]
  - @powersync/service-core@1.14.0
  - @powersync/service-jpgwire@0.20.1
  - @powersync/service-sync-rules@0.28.0
  - @powersync/lib-services-framework@0.7.2
  - @powersync/lib-service-postgres@0.4.6

## 0.14.4

### Patch Changes

- 71cf892: Add 'powersync' or 'powersync-storage' as the app name for database connections.
- Updated dependencies [a60f2c7]
- Updated dependencies [71cf892]
- Updated dependencies [ba1ceef]
- Updated dependencies [60bf5f9]
- Updated dependencies [f1431b6]
  - @powersync/service-core@1.13.4
  - @powersync/service-types@0.12.1
  - @powersync/lib-services-framework@0.7.1
  - @powersync/lib-service-postgres@0.4.5

## 0.14.3

### Patch Changes

- Updated dependencies [3e7d629]
- Updated dependencies [e8cb8db]
  - @powersync/service-core@1.13.3

## 0.14.2

### Patch Changes

- Updated dependencies [c002948]
  - @powersync/service-core@1.13.2

## 0.14.1

### Patch Changes

- Updated dependencies [1b326fb]
  - @powersync/service-core@1.13.1

## 0.14.0

### Minor Changes

- 0ccd470: Add powersync_replication_lag_seconds metric
- 951b010: Implement resuming of initial replication snapshots.
- d235f7b: [MongoDB Storage] Remove change streams on bucket storage database due to performance overhead.
- 08b7aa9: Add checks for RLS affecting replication.

### Patch Changes

- 1907356: Cleanly interrupt clearing of storage when the process is stopped/restarted.
- Updated dependencies [08b7aa9]
- Updated dependencies [0ccd470]
- Updated dependencies [1907356]
- Updated dependencies [08b7aa9]
- Updated dependencies [951b010]
- Updated dependencies [d235f7b]
- Updated dependencies [f9e8673]
  - @powersync/service-core@1.13.0
  - @powersync/service-types@0.12.0
  - @powersync/service-jpgwire@0.20.0
  - @powersync/lib-services-framework@0.7.0
  - @powersync/lib-service-postgres@0.4.4

## 0.13.1

### Patch Changes

- Updated dependencies [100ccec]
- Updated dependencies [b57f938]
- Updated dependencies [5b39039]
  - @powersync/service-core@1.12.1
  - @powersync/service-sync-rules@0.27.0

## 0.13.0

### Minor Changes

- 9dc4e01: Improve authentication error messages and logs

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
  - @powersync/lib-service-postgres@0.4.3
  - @powersync/service-types@0.11.0

## 0.12.3

### Patch Changes

- Updated dependencies [08f6ae8]
- Updated dependencies [23ec406]
- Updated dependencies [64e51d1]
  - @powersync/service-core@1.11.3
  - @powersync/lib-services-framework@0.5.4
  - @powersync/lib-service-postgres@0.4.2

## 0.12.2

### Patch Changes

- Updated dependencies [ac6ae0d]
  - @powersync/service-sync-rules@0.26.0
  - @powersync/service-core@1.11.2

## 0.12.1

### Patch Changes

- Updated dependencies [08e6e92]
  - @powersync/service-core@1.11.1

## 0.12.0

### Minor Changes

- d1b83ce: Refactored Metrics to use a MetricsEngine which is telemetry framework agnostic.

### Patch Changes

- Updated dependencies [d1b83ce]
  - @powersync/service-core@1.11.0
  - @powersync/service-types@0.10.0
  - @powersync/lib-service-postgres@0.4.1

## 0.11.2

### Patch Changes

- Updated dependencies [a9b79a5]
  - @powersync/service-core@1.10.2

## 0.11.1

### Patch Changes

- @powersync/service-core@1.10.1

## 0.11.0

### Minor Changes

- 833e8f2: [MongoDB Storage] Stream write checkpoint changes instead of polling, reducing overhead for large numbers of concurrent connections

### Patch Changes

- Updated dependencies [833e8f2]
- Updated dependencies [833e8f2]
- Updated dependencies [bfece49]
- Updated dependencies [2cb5252]
  - @powersync/service-core@1.10.0
  - @powersync/service-sync-rules@0.25.0

## 0.10.0

### Minor Changes

- f049f68: [Postgres] Only flush once per replicated chunk, increasing transaction replication throughput.

### Patch Changes

- Updated dependencies [f049f68]
- Updated dependencies [8601d6c]
  - @powersync/service-core@1.9.0

## 0.9.1

### Patch Changes

- Updated dependencies [7348ea0]
  - @powersync/service-core@1.8.1

## 0.9.0

### Minor Changes

- 698467c: Use bigint everywhere internally for OpId.

### Patch Changes

- Updated dependencies [0298720]
- Updated dependencies [698467c]
- Updated dependencies [ba7baeb]
  - @powersync/service-sync-rules@0.24.1
  - @powersync/service-core@1.8.0
  - @powersync/lib-service-postgres@0.4.0
  - @powersync/service-types@0.9.0

## 0.8.2

### Patch Changes

- @powersync/service-core@1.7.2

## 0.8.1

### Patch Changes

- 88ab679: Keep serving current data when restarting replication due to errors.
- Updated dependencies [b4fe4ae]
- Updated dependencies [88ab679]
- Updated dependencies [2f75fd7]
- Updated dependencies [346382e]
- Updated dependencies [9b1868d]
  - @powersync/service-core@1.7.1
  - @powersync/lib-services-framework@0.5.3
  - @powersync/lib-service-postgres@0.3.3

## 0.8.0

### Minor Changes

- 436eee6: Minor optimizations to new checkpoint calulations.

### Patch Changes

- Updated dependencies [436eee6]
- Updated dependencies [15283d4]
- Updated dependencies [88d4cb3]
- Updated dependencies [f55e36a]
  - @powersync/service-core@1.7.0
  - @powersync/service-sync-rules@0.24.0
  - @powersync/lib-services-framework@0.5.2
  - @powersync/lib-service-postgres@0.3.2

## 0.7.1

### Patch Changes

- ffc8d98: Fix write checkpoint race condition
- Updated dependencies [ffc8d98]
  - @powersync/service-core@0.18.1

## 0.7.0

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
  - @powersync/lib-service-postgres@0.3.1

## 0.6.1

### Patch Changes

- Updated dependencies [223f701]
  - @powersync/lib-service-postgres@0.3.0

## 0.6.0

### Minor Changes

- 23fb49f: Allowed using the same Postgres server for the replication source and sync bucket storage. This is only supported on Postgres versions newer than 14.0.

### Patch Changes

- Updated dependencies [23fb49f]
  - @powersync/service-core@0.17.0

## 0.5.1

### Patch Changes

- Updated dependencies [5043a82]
  - @powersync/service-sync-rules@0.23.3
  - @powersync/service-core@0.16.1

## 0.5.0

### Minor Changes

- 8675236: Allow limiting IP ranges of outgoing connections

### Patch Changes

- f049aa9: Introduce standard error codes
- Updated dependencies [f049aa9]
- Updated dependencies [8675236]
- Updated dependencies [f049aa9]
- Updated dependencies [8675236]
- Updated dependencies [8675236]
- Updated dependencies [8675236]
- Updated dependencies [f049aa9]
  - @powersync/service-core@0.16.0
  - @powersync/service-sync-rules@0.23.2
  - @powersync/service-types@0.7.1
  - @powersync/lib-service-postgres@0.2.0
  - @powersync/lib-services-framework@0.5.0
  - @powersync/service-jpgwire@0.19.0

## 0.4.0

### Minor Changes

- 9d9ff08: Initial release of Postgres bucket storage.

### Patch Changes

- Updated dependencies [9d9ff08]
- Updated dependencies [9d9ff08]
- Updated dependencies [9d9ff08]
  - @powersync/service-core@0.15.0
  - @powersync/lib-service-postgres@0.1.0
  - @powersync/lib-services-framework@0.4.0

## 0.3.0

### Minor Changes

- fea550f: Added minor typing utilities

### Patch Changes

- Updated dependencies [fea550f]
- Updated dependencies [fea550f]
- Updated dependencies [48320b5]
- Updated dependencies [fea550f]
  - @powersync/service-core@0.14.0
  - @powersync/lib-services-framework@0.3.0
  - @powersync/service-sync-rules@0.23.1
  - @powersync/service-types@0.7.0
  - @powersync/service-jpgwire@0.18.5

## 0.2.4

### Patch Changes

- Updated dependencies [0bf1309]
- Updated dependencies [a66be3b]
- Updated dependencies [010f6e2]
  - @powersync/service-core@0.13.0
  - @powersync/service-types@0.6.0
  - @powersync/service-sync-rules@0.23.0
  - @powersync/service-jpgwire@0.18.4

## 0.2.3

### Patch Changes

- e3a9343: Fix replication slot recovery
- Updated dependencies [320e646]
- Updated dependencies [e3a9343]
  - @powersync/service-core@0.12.2

## 0.2.2

### Patch Changes

- 2a0eb11: Revert Postgres snapshot strategy.

## 0.2.1

### Patch Changes

- 889ac46: Fix "BSONObj size is invalid" error during replication.
- Updated dependencies [889ac46]
  - @powersync/service-core@0.12.1

## 0.2.0

### Minor Changes

- f1e9ef3: Improve timeouts and table snapshots for Postgres initial replication.

### Patch Changes

- Updated dependencies [ebc62ff]
- Updated dependencies [f1e9ef3]
  - @powersync/service-core@0.12.0
  - @powersync/service-types@0.5.0
  - @powersync/service-jpgwire@0.18.3

## 0.1.0

### Minor Changes

- 62e97f3: Support resuming initial replication for Postgres.

### Patch Changes

- 15b2d8e: Disable SupabaseKeyCollector when a specific secret is configured.
- 0fa01ee: Fix replication lag diagnostics for Postgres.
- Updated dependencies [62e97f3]
- Updated dependencies [a235c9f]
- Updated dependencies [8c6ce90]
  - @powersync/service-core@0.11.0
  - @powersync/service-sync-rules@0.22.0
  - @powersync/service-jpgwire@0.18.2

## 0.0.4

### Patch Changes

- Updated dependencies [2a4f020]
  - @powersync/service-core@0.10.1

## 0.0.3

### Patch Changes

- Updated dependencies [2c18ad2]
- Updated dependencies [35c267f]
  - @powersync/service-core@0.10.0
  - @powersync/service-types@0.4.0
  - @powersync/service-jpgwire@0.18.1

## 0.0.2

### Patch Changes

- 57bd18b: Updates from Replication events changes
- 57bd18b: - Introduced modules to the powersync service architecture
  - Core functionality has been moved to "engine" classes. Modules can register additional functionality with these engines.
  - The sync API functionality used by the routes has been abstracted to an interface. API routes are now managed by the RouterEngine.
  - Replication is managed by the ReplicationEngine and new replication data sources can be registered to the engine by modules.
  - Refactored existing Postgres replication as a module.
  - Removed Postgres specific code from the core service packages.
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
  - @powersync/service-core@0.9.0
  - @powersync/lib-services-framework@0.2.0
  - @powersync/service-sync-rules@0.21.0
  - @powersync/service-types@0.3.0
  - @powersync/service-jpgwire@0.18.0
