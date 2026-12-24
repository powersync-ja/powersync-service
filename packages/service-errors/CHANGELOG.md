# @powersync/service-errors

## 0.6.4

### Patch Changes

- 32e22cb: Check storage migrations before deploying a new sync config, reprocessing a sync config, or starting a replication job. Report pending, unreadable, and inconsistent migration history with distinct error codes. Existing replication jobs continue receiving heartbeats while new jobs wait.

## 0.6.3

### Patch Changes

- 88f65dd: Add `rust_evaluation` option to MongoDB storage configurations. When set to `force`, replicated rows are processed through an experimental Rust implementation of Sync Streams.

  Note that the option required incremental reprocessing and `edition: 3` Sync Streams, doesn't support most SQL functions and expressions yet and only works for MongoDB source databases.

## 0.6.2

### Patch Changes

- 136f733: Add the `slot_failover` boolean option for PostgreSQL sources, allowing replication slots to sync to physical standbys during switchovers.

## 0.6.1

### Patch Changes

- 574ddbd: Change license from FSL to Apache-2.0

## 0.6.0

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

- fff5024: Add a replication adapter interface for snapshot predicates and ChangeStream event batches. Both default and filtering providers parse events incrementally with shared split-event assembly. Persist safe resume positions after preceding writes have flushed, including when an adapter excludes all data events. Preserve exact-token resumes within transactions and export a pluggable, disposable ChangeStreamTestContext for module integration tests.

  Expose a shared filtering helper with typed options and keep/exclude/delete decisions. The helper preserves checkpoint and DDL events, source batch boundaries and safe resume progress while counting exclusions. Export the shared stream and filter types from the replication module.

  Report a replication error if a saved sync config requires MongoDB pre-filtering but no query provider factory is registered. Restore the required module, or remove the filters and deploy a new sync config to restart replication.

## 0.5.0

### Minor Changes

- be42e25: Throw a clear error (`PSYNC_R2201`) when a schema wildcard is used in a table pattern with MongoDB, MySQL, SQL Server or Convex connections, instead of silently discovering no tables.

## 0.4.4

### Patch Changes

- a91a08f: [Experimental] Enable incremental reprocessing for MongoDB source + MongoDB storage. This includes significant changes to the v3 storage format.

## 0.4.3

### Patch Changes

- 040fffd: Improve consistency of logs and error messages
- 75174c4: Improve Postgres query errors.

## 0.4.2

### Patch Changes

- 41875f7: Detect WAL slot invalidation mid-snapshot, warn on WAL budget depletion, block futile retries, and surface WAL budget in the diagnostics API.

## 0.4.1

### Patch Changes

- 8d5d7ee: Added schema change detection and handling for the SQL Server adapter

## 0.4.0

### Minor Changes

- 8c5bb3b: [Internal] Allow using multiple BucketStorageBatch instances concurrently.

## 0.3.7

### Patch Changes

- 8bd83e8: Introduce storage versions.

## 0.3.6

### Patch Changes

- b77bb2c: - First iteration of MSSQL replication using Change Data Capture (CDC).
  - Supports resumable snapshot replication
  - Uses CDC polling for replication

## 0.3.5

### Patch Changes

- 88982d9: Migrate to trusted publishing

## 0.3.4

### Patch Changes

- 060b829: Update license abbreviation to FSL-1.1-ALv2.

## 0.3.3

### Patch Changes

- 1aafdaf: Report HTTP method in `RouteNotFound` error

## 0.3.2

### Patch Changes

- a60f2c7: [MongoDB Storage] Improve error messages for checksum query timeouts

## 0.3.1

### Patch Changes

- 951b010: Implement resuming of initial replication snapshots.
- f9e8673: [MongoDB Storage] Handle connection errors on startup

## 0.3.0

### Minor Changes

- 9dc4e01: Improve authentication error messages and logs

### Patch Changes

- d869876: Allow RSocket request payload to be encoded as JSON

## 0.2.2

### Patch Changes

- 08f6ae8: [MongoDB] Fix resume token handling when no events are received

## 0.2.1

### Patch Changes

- 436eee6: Minor optimizations to new checkpoint calulations.

## 0.2.0

### Minor Changes

- d053e84: Added support for MongoDB resume tokens. This should help detect Change Stream error edge cases such as changing the replication connection details after replication has begun.

## 0.1.1

### Patch Changes

- f049aa9: Introduce standard error codes
