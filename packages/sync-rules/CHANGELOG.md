# @powersync/service-sync-rules

## 0.45.6

### Patch Changes

- 3348425: Fix a bug where Sync Streams filtering a source table column with two columns from a join and a value extracted from request data can sync buckets a user should not have access to ([GHSA-p587-8wpc-h8pp](https://github.com/powersync-ja/powersync-service/security/advisories/GHSA-p587-8wpc-h8pp)).

## 0.45.5

### Patch Changes

- c0b7e6a: Fix `%`, `|`, `&`, `<<` and `>>` operators in Sync Streams crashing.

## 0.45.4

### Patch Changes

- e4f7204: Update mongodb driver to 7.10.0.

## 0.45.3

### Patch Changes

- 88f65dd: Add `rust_evaluation` option to MongoDB storage configurations. When set to `force`, replicated rows are processed through an experimental Rust implementation of Sync Streams.

  Note that the option required incremental reprocessing and `edition: 3` Sync Streams, doesn't support most SQL functions and expressions yet and only works for MongoDB source databases.

- Updated dependencies [88f65dd]
  - @powersync/service-rust-types@0.1.1

## 0.45.2

### Patch Changes

- 67767c0: Interpret numeric literals in Sync Streams as doubles when they're out-of-range for 64-bit signed integer values.
- cf6c97d: Fix client-side schema generation failing for Sync Streams that select a column using `->`, `->>` or `SUBSTRING(x FROM a FOR b)`, and support `SUBSTRING(x FROM a FOR b)` in the JavaScript expression engine.
- 1100d35: Warn when a Sync Stream defines two columns with the same name.
- Updated dependencies [bc89e42]
  - @powersync/service-rust-types@0.1.0

## 0.45.1

### Patch Changes

- Updated dependencies [9bebc41]
  - @powersync/service-jsonbig@0.18.0

## 0.45.0

### Minor Changes

- a8d5c22: Rename sync config error and schema exports. The previous names are removed, so update any direct imports:

  - `SyncRulesErrors` → `SyncConfigErrors`
  - `SyncRuleProcessingError` → `SyncConfigProcessingError`
  - `SyncRulesErrorCode` → `SyncConfigErrorCode`
  - `syncRulesSchema` → `syncConfigSchema`
  - `validateSyncRulesSchema` → `validateSyncConfigSchema`
  - `createSyncRulesSchema` → `createSyncConfigSchema`
  - `compileSyncRulesSchemaValidator` → `compileSyncConfigSchemaValidator`
  - `SyncRulesSchemaValidator` → `SyncConfigSchemaValidator`

  Parsing and validation behavior is unchanged. The published `schema/sync_config.json` and `schema/sync_rules.json` files are unchanged.

### Patch Changes

- 7cf585d: Fix invalid Dart syntax in generated Sync Stream helpers for streams with more than one subscription parameter.
- 574ddbd: Change license from FSL to Apache-2.0
- 070ef34: Prevent unused publication tables from blocking initial replication after an interruption with Postgres storage or MongoDB storage versions 1 and 2. Tables unused by the sync config no longer create persisted source-table records. Existing affected deployments must explicitly redeploy the sync config after upgrading; restarting the service or reloading unchanged configuration does not clear the existing state.
- d951049: Add `parseSyncConfig()` and `validateSyncConfig()` to parse and validate a sync config for either engine. `SqlSyncRules.fromYaml()` and `SqlSyncRules.validate()` remain as deprecated wrappers, and `SqlSyncRules` itself is now marked deprecated as the legacy Sync Rules implementation. When the YAML can't be parsed, `parseSyncConfig()` returns an empty `InvalidSyncConfig` instead of an empty `SqlSyncRules`.

  Rename `SyncRulesOptions` to `SyncConfigParseOptions`, and `toSyncRulesValue`, `toSyncRulesRow` and `toSyncRulesParameters` to `toSyncConfigValue`, `toSyncConfigRow` and `toSyncConfigParameters`. The previous names remain as deprecated aliases.

- Updated dependencies [574ddbd]
  - @powersync/service-jsonbig@0.17.14

## 0.44.0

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

### Patch Changes

- e703ca5: Restore `schema/sync_rules.json` file removed in version `0.43.0`.
- 324093e: Internal refactor to make it clearer how legacy `token_parameters` values are derived.
- 57ef2f4: Report a non-fatal deprecation warning when a sync config uses legacy Sync Rules (`bucket_definitions:`). It appears in the `/api/admin/v1/diagnostics` and `/api/admin/v1/validate` responses with `level: 'warning'`, and the service now logs sync config errors and warnings when it loads or deploys a sync config.
- 6700c71: Emit type-only imports for `PowerSyncDatabase` and `SyncStream` in generated TypeScript schemas.

## 0.43.0

### Minor Changes

- 18f0c95: Add `fixed_booleans_in_json` to sync booleans in JSON columns as booleans instead of as 0/1 integer.

### Patch Changes

- 5078032: Change the default MongoDB storage version from 2 to 4.
- e87703a: Export generated `schema/sync_config.json` file.
- c60db6e: Mark legacy Sync Rules and the alpha Sync Streams implementation as `@deprecated`, and update the sync-rules README, templates, and examples to document Sync Streams first. Capitalize "Sync Streams" in log and error messages.
- 0483d4e: Deduplicate inclusion reasons when merging buckets reached through more than one branch (e.g. overlapping subscriptions, or both a static and a dynamic parameter query), avoiding duplicate `subscriptions` entries on the wire.

## 0.42.0

### Minor Changes

- 5ae6f75: Add a schema generator for the Rust SDK.

## 0.41.0

### Minor Changes

- 189bd9e: Add storage_version: 4 as a stable storage version.
- bb08068: Compile event payload queries into serialized sync plans and evaluate them through the shared row-projection implementation. Existing event deployments use one basic, direct-projection query per physical table; filters and other advanced SQL forms are not currently documented or recommended.

  Edition 3 now validates and applies event `WHERE` clauses. Existing persisted plans and editions 1 and 2 retain the legacy behavior of ignoring filters and emit a warning; deploy a new sync config to enable compiled filtering. Remove event `WHERE` clauses before rolling the service back to an older version.

  Event evaluation now follows sync stream semantics by returning all payloads from matching queries, including overlapping exact and wildcard sources, or no payloads when filters do not match. Payload query order does not affect persisted equality. Compiled `SELECT *` payloads also include underscore-prefixed columns, matching sync streams.

- 646c0de: Track replication events as MongoDB storage v3 source-table memberships so unchanged event definitions retain their assigned ids while new or changed definitions are resnapshotted during incremental reprocessing.

### Patch Changes

- 4b6a23e: Preserve multi-column parameter correlation when a deduplicated lookup is reached through multiple provenance paths.
- 3972bac: Correctly reuse equivalent Sync Streams query components when independent filters or attached table-valued functions appear in a different order.

## 0.40.0

### Minor Changes

- be42e25: Support wildcard schemas in Sync Streams (e.g. `SELECT * FROM "%".assets`), with the matched schema available as `assets.schema()`, the table name as `assets.table_name()` and the matched wildcard table suffix as `assets.table_suffix()` for use in filters and bucket parameters.

### Patch Changes

- 8daa300: Provide a span for more types of yaml errors when reading Sync Streams.
- cb4c627: Improve error message when trying to load Sync Streams deployed with a more recent service version on older services.

## 0.39.0

### Minor Changes

- ea71bf3: Stop exporting legacy Sync Rules and alpha Sync Streams implementations

### Patch Changes

- edc6ed4: Emit a warning for Sync Streams with joins where the primary table has an alias. Adding an alias syncs the table under the changed name, which may be unintentional for joins if aliases are only added to simplify filters.

  Closes #565.

## 0.38.1

### Patch Changes

- a6ae678: Warn when using a `*` column in Sync Streams might overwrite an earlier alias.

## 0.38.0

### Minor Changes

- c3f75df: [Internal] Add comparison methods for serialized sync plans.

### Patch Changes

- 184c39f: Make `lower()` and `upper()` Unicode aware even when `unstable_sqlite_expression_engine: true` is enabled.
- 4bd35ea: Fix error responses when a Sync Stream parameter selects from a table with a wildcard pattern.

## 0.37.0

### Minor Changes

- 6e2a57e: Refactor HydratedSyncConfig to support multiple SyncConfigs.
- e2bf1ad: [Internal] rework resolveTables to handle multiple SourceTables.
- 92cc83b: Add the experimental `unstable_sqlite_expression_engine` sync config option to evaluate Sync Streams with SQLite.

### Patch Changes

- cae92ce: Fix the `&&` (overlap) operator on JSON arrays so it correctly tests intersection. Also compares array elements with SQLite affinity so `&&` handles bigint/number mixes consistently.
- 5ac5345: Validate `iif()` calls with the same three-argument arity used by the sync stream evaluator.
- 15cb880: Fix SQLite-compatible casts from signed numeric strings in Sync Streams expressions.
- f2f5086: Fix Sync Streams json_each object and scalar evaluation.
- 5b1b215: Fix IN / NOT IN against a scalar JSON array so it applies SQLite type for booleans and integers above 2^53
- 0aab0f9: Fix Sync Streams division by zero semantics

## 0.36.0

### Minor Changes

- 01c29c3: Avoid parameter results loaded from bucket storage exceeding the configured limit.
- 8afe719: When querying parameter rows, track which lookups resulted in which rows.

### Patch Changes

- f20f318: Upgrade dependencies.
- 17503d1: Fix miscompilations and compiler crashes when CTEs are referenced multiple times.
- b8f0195: Emit a warning for unused common table expressions.
- cdb8993: Add `config.storage_version` configuration option.
- 824e229: Support multiple references between the same tables as join conditions for Sync Streams (the compiler would previously crash due to an "internal circular reference error").
- 040fffd: Improve consistency of logs and error messages
- 9e474d3: Improve error messages when invalid YAML nodes are used where a scalar value is expected.
- 423822c: Fix incorrect replication of parameter rows contributing multiple parameter instantiations for Sync Streams.
- 2b19fc3: Update first-party uuid dependencies to v14.
- Updated dependencies [040fffd]
  - @powersync/service-jsonbig@0.17.13

## 0.35.0

### Minor Changes

- 2b72c2a: Require `priorityOverride` when requesting streams, return priority in queried buckets.

### Patch Changes

- 4611a49: Sync streams: Fix allowed function mismatch between compiler and evaluator. This turns crashes on unsupported functions into warnings.

## 0.34.1

### Patch Changes

- dea1e00: Fix SQL-in-YAML error reporting edge cases
- ada86f2: Report an error when defining a Sync Stream which would require more than 100 equivalent bucket_definitions to represent it.

## 0.34.0

### Minor Changes

- 7ce1b8e: add instr function to sync streams operators

### Patch Changes

- 224c35e: Support a global `with` block defining common table expressions usable in all Sync Streams.
- acf1486: Fix a compiler crash when using a column of a CTE in another subquery.
- 391c5ef: Improve error messages when a query attempts to partition a table-valued function depending on request data.
- 99de8be: Fix output names of columns in sync streams for quoted identifiers.
- 9daf965: Added support for generating .NET class-based schemas.
- 3d230c2: Fix SQL errors being reported in incorrect locations in YAML source
- 3a0627e: Fix sync streams ignoring parts of `OR` conditions for subqueries not contributing bucket parameters.

## 0.33.0

### Minor Changes

- c15efc7: [Internal] Track and propagate source on buckets and parameter indexes to storage APIs.

### Patch Changes

- dcddcf1: When generating schema code, also generate helpers to subscribe to Sync Streams.
- e7152ce: Sync Streams beta: Fix compiling filters of the form `$staticExpression IN $requestData`.
- b410924: Sync Streams: Fix compiler errors when an output value of a table-valued function is used multiple times.

## 0.32.0

### Minor Changes

- 8bd83e8: Introduce storage versions.
- 5edd95f: Remnoved Flutterflow schema generator.

### Patch Changes

- 1c45667: New compiler: Fix some crashes compiling `NOT IN`, `NOT LIKE` and `NOT BETWEEN` operators.
- 8785a3f: Warn for dangerous queries in `config.edition: 3`.
- d7ff4ad: Add `config.edition` version `3` to adopt the new Sync Streams compiler.
- 79a9729: Updated Dotnet schema generator to support new syntax.

## 0.31.1

### Patch Changes

- a04252d: Support joining table-valued functions in sync streams.

## 0.31.0

### Minor Changes

- 0e99ce0: Add `sync_config_compiler` option to sync configurations, enabling the new compiler with support for JOINs and common table expressions.
- 479997b: Introduce `BaseSyncConfig` to represent SQL-based sync rules and precompiled sync plans.

## 0.30.0

### Minor Changes

- e578245: [Internal] Refactor sync rule representation to split out the parsed definitions from the hydrated state.

### Patch Changes

- 05b9661: Remove `parameterQueryLookups` from `BucketParameterQuerier`.
- eaa04cc: Prepare new sync streams compiler.

## 0.29.10

### Patch Changes

- bdfd287: Add the `timestamp_max_precision` option for sync rules. It can be set to `seconds`, `milliseconds` or `microseconds` to restrict the precision of synced datetime values.

## 0.29.9

### Patch Changes

- 21b3a41: Exported sql lite helper values

## 0.29.8

### Patch Changes

- 0156d10: Fix compiling streams with multiple parameter matchers in a subquery.

## 0.29.7

### Patch Changes

- fff0024: [Postgres] Fix custom type parsing on initial replication

## 0.29.6

### Patch Changes

- b4fa979: Remove `usesAuthenticatedRequestParameters` and `usesUnauthenticatedRequestParameters` in favor of `DetectRequestParameters` computing them on-demand.
- c2bd0b0: Add schema generator for Drift, SQLDelight and Room.
- 0268858: Warn when a sync stream with auto-subscribe uses stream parameters.
- 88982d9: Migrate to trusted publishing
- Updated dependencies [88982d9]
  - @powersync/service-jsonbig@0.17.12

## 0.29.5

### Patch Changes

- a98cecb: Sync streams: Support table aliases in subqueries.
- 704553e: Sync streams: Fix `auth.parameter()` to use top-level parameters instead of the nested `parameters` object that the legacy `token_parameters` table uses.

## 0.29.4

### Patch Changes

- 221289d: Correctly handle custom types in primary keys.

## 0.29.3

### Patch Changes

- f34da91: Node 22.19.0 other minor dependency updates

## 0.29.2

### Patch Changes

- 17aae6d: Export SQL functions for sync streams.

## 0.29.1

### Patch Changes

- 9681b4c: Add the `custom_postgres_types` compatibility option. When enabled, domain, composite, enum, range, multirange and custom array types will get synced in a JSON representation instead of the raw postgres wire format.

## 0.29.0

### Minor Changes

- b0b8ae9: Add support for streams, a new and simpler way to define what data gets synced to clients.
- d2be184: Refactor interface between service and sync rule bindings in preparation for sync streams.
- 5284fb5: Introduce the `config` option on sync rules which can be used to opt-in to new features and backwards-incompatible fixes of historical issues with the PowerSync service.
- 18435a4: Add the `fixed_json_extract` compatibility option. When enabled, JSON-extracting operators are updated to match SQLite more closely.
- 5284fb5: Add the `timestamps_iso8601` option in the `config:` block for sync rules. When enabled, timestamps are consistently formatted using ISO 8601 format.
- 6fd0242: Add the `versioned_bucket_ids` option in the `config:` block for sync rules. When enabled, generated bucket ids include the version of sync rules. This allows clients to sync more efficiently after updating sync rules.

### Patch Changes

- 060b829: Update license abbreviation to FSL-1.1-ALv2.
- Updated dependencies [060b829]
  - @powersync/service-jsonbig@0.17.11

## 0.28.0

### Minor Changes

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

## 0.27.0

### Minor Changes

- 5b39039: Cleanup on internal sync rules implementation and APIs.

## 0.26.1

### Patch Changes

- 94f657d: Add additional log metadata to sync requests.

## 0.26.0

### Minor Changes

- ac6ae0d: Added Schema generators for Kotlin, Swift and DotNet

## 0.25.0

### Minor Changes

- bfece49: Cache parameter queries and buckets to reduce incremental sync overhead

## 0.24.1

### Patch Changes

- 0298720: Include local `attachments_queue` table when exporting schema for FlutterFlow.

## 0.24.0

### Minor Changes

- 436eee6: Minor optimizations to new checkpoint calulations.
- f55e36a: Replace bucket ids from queries with a description also containing a priority.

## 0.23.4

### Patch Changes

- e26e434: Fix -> operator on missing values to return null.

## 0.23.3

### Patch Changes

- 5043a82: Add schema generator for FlutterFlow library

## 0.23.2

### Patch Changes

- f049aa9: Improved error message for "null" bucket definitions.
- f049aa9: Introduce standard error codes

## 0.23.1

### Patch Changes

- fea550f: Updated ts-codec to 1.3.0 for better decode error responses

## 0.23.0

### Minor Changes

- a66be3b: add iif function to the sync rules

## 0.22.0

### Minor Changes

- a235c9f: Sync rules function to convert uuid to base64

## 0.21.0

### Minor Changes

- 57bd18b: Added ability to emit data replication events
- 57bd18b: Introduced alpha support for MySQL as a datasource for replication.
  Bunch of cleanup
- 57bd18b: - Introduced modules to the powersync service architecture
  - Core functionality has been moved to "engine" classes. Modules can register additional functionality with these engines.
  - The sync API functionality used by the routes has been abstracted to an interface. API routes are now managed by the RouterEngine.
  - Replication is managed by the ReplicationEngine and new replication data sources can be registered to the engine by modules.
  - Refactored existing Postgres replication as a module.
  - Removed Postgres specific code from the core service packages.
- 57bd18b: Support json_each as a table-valued function.
- 57bd18b: Optionally include original types in generated schemas as a comment.

## 0.20.0

### Minor Changes

- 0f90b02: Support substring and json_keys functions in sync rules

## 0.19.0

### Minor Changes

- 9e78ff1: Warn when identifiers are automatically convererted to lower case.
- 0e16938: Expand supported combinations of the IN operator

## 0.18.3

### Patch Changes

- f6b678a: Change TableV2 to Table in schema generator

## 0.18.2

### Patch Changes

- 2ae8711: Add TypeScript/TableV2 schema generator

## 0.18.1

### Patch Changes

- 876f4a0: Warn when id column is not present in "select \* from ..."

## 0.18.0

### Minor Changes

- 0a250e3: Expose basic documentation for functions
- 299becf: Support expressions on request parameters in parameter queries.
- 0a250e3: Support `request.parameters()`, `request.jwt()` and `request.user_id()`.
  Warn on potentially dangerous queries using request parameters.

### Patch Changes

- 0c2e2f5: Fix schema validation for parameter queries.

## 0.17.10

### Patch Changes

- 285f368: Initial public release
- Updated dependencies [285f368]
  - @powersync/service-jsonbig@0.17.10
