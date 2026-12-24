# @powersync/lib-services-framework

## 0.10.12

### Patch Changes

- Updated dependencies [3348425]
  - @powersync/service-sync-rules@0.45.6

## 0.10.11

### Patch Changes

- 2c5a8a3: Fix overly-strict migration check that rejected state for instances that previously upgraded from v1.15.8.

## 0.10.10

### Patch Changes

- Updated dependencies [c0b7e6a]
  - @powersync/service-sync-rules@0.45.5

## 0.10.9

### Patch Changes

- 32e22cb: Check storage migrations before deploying a new sync config, reprocessing a sync config, or starting a replication job. Report pending, unreadable, and inconsistent migration history with distinct error codes. Existing replication jobs continue receiving heartbeats while new jobs wait.
- e4f7204: Update mongodb driver to 7.10.0.
- Updated dependencies [32e22cb]
- Updated dependencies [e4f7204]
  - @powersync/service-errors@0.6.4
  - @powersync/service-sync-rules@0.45.4

## 0.10.8

### Patch Changes

- Updated dependencies [88f65dd]
  - @powersync/service-errors@0.6.3
  - @powersync/service-sync-rules@0.45.3

## 0.10.7

### Patch Changes

- Updated dependencies [67767c0]
- Updated dependencies [cf6c97d]
- Updated dependencies [1100d35]
  - @powersync/service-sync-rules@0.45.2

## 0.10.6

### Patch Changes

- Updated dependencies [136f733]
  - @powersync/service-errors@0.6.2
  - @powersync/service-sync-rules@0.45.1

## 0.10.5

### Patch Changes

- 574ddbd: Change license from FSL to Apache-2.0
- Updated dependencies [7cf585d]
- Updated dependencies [574ddbd]
- Updated dependencies [070ef34]
- Updated dependencies [d951049]
- Updated dependencies [a8d5c22]
  - @powersync/service-sync-rules@0.45.0
  - @powersync/service-errors@0.6.1

## 0.10.4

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
- Updated dependencies [e703ca5]
- Updated dependencies [fff5024]
- Updated dependencies [324093e]
- Updated dependencies [57ef2f4]
- Updated dependencies [6700c71]
  - @powersync/service-sync-rules@0.44.0
  - @powersync/service-errors@0.6.0

## 0.10.3

### Patch Changes

- Updated dependencies [5078032]
- Updated dependencies [e87703a]
- Updated dependencies [18f0c95]
- Updated dependencies [c60db6e]
- Updated dependencies [0483d4e]
  - @powersync/service-sync-rules@0.43.0

## 0.10.2

### Patch Changes

- Updated dependencies [5ae6f75]
  - @powersync/service-sync-rules@0.42.0

## 0.10.1

### Patch Changes

- Updated dependencies [4b6a23e]
- Updated dependencies [189bd9e]
- Updated dependencies [bb08068]
- Updated dependencies [646c0de]
- Updated dependencies [3972bac]
  - @powersync/service-sync-rules@0.41.0

## 0.10.0

### Minor Changes

- 2189250: Add `/sync/checkpoint-request` for client-supplied checkpoint request ids, previously called write checkpoint ids. The route returns the stored `checkpoint_request_id`, storage now treats managed request ids as monotonic per user/client, custom checkpoint request ids continue to use the existing `checkpoint` field for backwards compatibility, and `checkpoint_requested_at` metadata lets compact jobs remove expired request-derived checkpoint records.

  This release includes storage migrations for the checkpoint request metadata. Self-hosters should run migrations as part of the upgrade.

### Patch Changes

- Updated dependencies [8daa300]
- Updated dependencies [be42e25]
- Updated dependencies [be42e25]
- Updated dependencies [cb4c627]
  - @powersync/service-sync-rules@0.40.0
  - @powersync/service-errors@0.5.0

## 0.9.8

### Patch Changes

- Updated dependencies [ea71bf3]
- Updated dependencies [edc6ed4]
  - @powersync/service-sync-rules@0.39.0

## 0.9.7

### Patch Changes

- Updated dependencies [a6ae678]
  - @powersync/service-sync-rules@0.38.1

## 0.9.6

### Patch Changes

- Updated dependencies [a91a08f]
- Updated dependencies [184c39f]
- Updated dependencies [c3f75df]
- Updated dependencies [4bd35ea]
  - @powersync/service-errors@0.4.4
  - @powersync/service-sync-rules@0.38.0

## 0.9.5

### Patch Changes

- 99d33d5: Normalize socket addresses to bare hostnames before IP-range validation, so direct-IP literals with any port form are recognized as IPs.
- a94b6c3: Add bigint support for codec validations
- Updated dependencies [6e2a57e]
- Updated dependencies [cae92ce]
- Updated dependencies [5ac5345]
- Updated dependencies [15cb880]
- Updated dependencies [f2f5086]
- Updated dependencies [5b1b215]
- Updated dependencies [e2bf1ad]
- Updated dependencies [92cc83b]
- Updated dependencies [0aab0f9]
  - @powersync/service-sync-rules@0.37.0

## 0.9.4

### Patch Changes

- f20f318: Upgrade dependencies.
- 2b19fc3: Update first-party uuid dependencies to v14.
- Updated dependencies [f20f318]
- Updated dependencies [17503d1]
- Updated dependencies [01c29c3]
- Updated dependencies [8afe719]
- Updated dependencies [b8f0195]
- Updated dependencies [cdb8993]
- Updated dependencies [824e229]
- Updated dependencies [040fffd]
- Updated dependencies [9e474d3]
- Updated dependencies [75174c4]
- Updated dependencies [423822c]
- Updated dependencies [2b19fc3]
  - @powersync/service-sync-rules@0.36.0
  - @powersync/service-errors@0.4.3

## 0.9.3

### Patch Changes

- afc9890: Update better-ajv-errors dependency.
- 756746c: Fix PSYNC_S2305 logging when parameter limit is exceeded.
- Updated dependencies [41875f7]
- Updated dependencies [2b72c2a]
- Updated dependencies [4611a49]
  - @powersync/service-errors@0.4.2
  - @powersync/service-sync-rules@0.35.0

## 0.9.2

### Patch Changes

- Updated dependencies [dea1e00]
- Updated dependencies [ada86f2]
  - @powersync/service-sync-rules@0.34.1

## 0.9.1

### Patch Changes

- Updated dependencies [224c35e]
- Updated dependencies [acf1486]
- Updated dependencies [391c5ef]
- Updated dependencies [99de8be]
- Updated dependencies [8d5d7ee]
- Updated dependencies [9daf965]
- Updated dependencies [3d230c2]
- Updated dependencies [3a0627e]
- Updated dependencies [7ce1b8e]
  - @powersync/service-sync-rules@0.34.0
  - @powersync/service-errors@0.4.1

## 0.9.0

### Minor Changes

- 8c5bb3b: [Internal] Allow using multiple BucketStorageBatch instances concurrently.

### Patch Changes

- Updated dependencies [8c5bb3b]
- Updated dependencies [dcddcf1]
- Updated dependencies [c15efc7]
- Updated dependencies [e7152ce]
- Updated dependencies [b410924]
  - @powersync/service-errors@0.4.0
  - @powersync/service-sync-rules@0.33.0

## 0.8.3

### Patch Changes

- Updated dependencies [1c45667]
- Updated dependencies [8785a3f]
- Updated dependencies [d7ff4ad]
- Updated dependencies [8bd83e8]
- Updated dependencies [79a9729]
- Updated dependencies [5edd95f]
  - @powersync/service-sync-rules@0.32.0
  - @powersync/service-errors@0.3.7

## 0.8.2

### Patch Changes

- Updated dependencies [a04252d]
  - @powersync/service-sync-rules@0.31.1

## 0.8.1

### Patch Changes

- Updated dependencies [0e99ce0]
- Updated dependencies [479997b]
  - @powersync/service-sync-rules@0.31.0

## 0.8.0

### Minor Changes

- a02cc58: Add config options to set logging level and log entry format

### Patch Changes

- Updated dependencies [05b9661]
- Updated dependencies [eaa04cc]
- Updated dependencies [e578245]
  - @powersync/service-sync-rules@0.30.0

## 0.7.14

### Patch Changes

- Updated dependencies [bdfd287]
  - @powersync/service-sync-rules@0.29.10

## 0.7.13

### Patch Changes

- Updated dependencies [21b3a41]
  - @powersync/service-sync-rules@0.29.9

## 0.7.12

### Patch Changes

- Updated dependencies [b77bb2c]
  - @powersync/service-errors@0.3.6

## 0.7.11

### Patch Changes

- Updated dependencies [0156d10]
  - @powersync/service-sync-rules@0.29.8

## 0.7.10

### Patch Changes

- Updated dependencies [fff0024]
  - @powersync/service-sync-rules@0.29.7

## 0.7.9

### Patch Changes

- 80fd68b: Add SDK usage reporting support.
- 88982d9: Migrate to trusted publishing
- Updated dependencies [b4fa979]
- Updated dependencies [c2bd0b0]
- Updated dependencies [0268858]
- Updated dependencies [88982d9]
  - @powersync/service-sync-rules@0.29.6
  - @powersync/service-errors@0.3.5

## 0.7.8

### Patch Changes

- da7ecc6: Upgrade mongodb driver to improve stability.
- Updated dependencies [a98cecb]
- Updated dependencies [704553e]
  - @powersync/service-sync-rules@0.29.5

## 0.7.7

### Patch Changes

- Updated dependencies [221289d]
  - @powersync/service-sync-rules@0.29.4

## 0.7.6

### Patch Changes

- f34da91: Node 22.19.0 other minor dependency updates
- Updated dependencies [f34da91]
  - @powersync/service-sync-rules@0.29.3

## 0.7.5

### Patch Changes

- Updated dependencies [17aae6d]
  - @powersync/service-sync-rules@0.29.2

## 0.7.4

### Patch Changes

- Updated dependencies [9681b4c]
  - @powersync/service-sync-rules@0.29.1

## 0.7.3

### Patch Changes

- 060b829: Update license abbreviation to FSL-1.1-ALv2.
- Updated dependencies [b0b8ae9]
- Updated dependencies [d2be184]
- Updated dependencies [5284fb5]
- Updated dependencies [18435a4]
- Updated dependencies [5284fb5]
- Updated dependencies [6fd0242]
- Updated dependencies [060b829]
  - @powersync/service-sync-rules@0.29.0
  - @powersync/service-errors@0.3.4

## 0.7.2

### Patch Changes

- Updated dependencies [1aafdaf]
  - @powersync/service-errors@0.3.3

## 0.7.1

### Patch Changes

- Updated dependencies [a60f2c7]
  - @powersync/service-errors@0.3.2

## 0.7.0

### Minor Changes

- 951b010: Implement resuming of initial replication snapshots.

### Patch Changes

- f9e8673: [MongoDB Storage] Handle connection errors on startup
- Updated dependencies [951b010]
- Updated dependencies [f9e8673]
  - @powersync/service-errors@0.3.1

## 0.6.0

### Minor Changes

- 9dc4e01: Improve authentication error messages and logs
- 94f657d: Add additional log metadata to sync requests.
- ca0a566: Switched default health check probe mechanism from filesystem to in-memory implementation. Consumers now need to manually opt-in to filesystem probes.

### Patch Changes

- d154682: [MongoDB] Add support for plain "mongodb://" URIs for replica sets (multiple hostnames).
- Updated dependencies [9dc4e01]
- Updated dependencies [d869876]
  - @powersync/service-errors@0.3.0

## 0.5.4

### Patch Changes

- Updated dependencies [08f6ae8]
  - @powersync/service-errors@0.2.2

## 0.5.3

### Patch Changes

- b4fe4ae: Upgrade mongodb and bson packages, removing the need for some workarounds.

## 0.5.2

### Patch Changes

- Updated dependencies [436eee6]
  - @powersync/service-errors@0.2.1

## 0.5.1

### Patch Changes

- Updated dependencies [d053e84]
  - @powersync/service-errors@0.2.0

## 0.5.0

### Minor Changes

- 8675236: Allow limiting IP ranges of outgoing connections

### Patch Changes

- f049aa9: Introduce standard error codes
- Updated dependencies [f049aa9]
  - @powersync/service-errors@0.1.1

## 0.4.0

### Minor Changes

- 9d9ff08: Improved migrations logic. Up migrations can be executed correctly after down migrations.

## 0.3.0

### Minor Changes

- fea550f: Made migrations more pluggable

### Patch Changes

- fea550f: Updated ts-codec to 1.3.0 for better decode error responses

## 0.2.0

### Minor Changes

- 57bd18b: Added disposable listeners and observers
- 57bd18b: - Introduced modules to the powersync service architecture
  - Core functionality has been moved to "engine" classes. Modules can register additional functionality with these engines.
  - The sync API functionality used by the routes has been abstracted to an interface. API routes are now managed by the RouterEngine.
  - Replication is managed by the ReplicationEngine and new replication data sources can be registered to the engine by modules.
  - Refactored existing Postgres replication as a module.
  - Removed Postgres specific code from the core service packages.

## 0.1.1

### Patch Changes

- 909f71a: Fix concurrent connection limiting for websockets

## 0.1.0

### Minor Changes

- cbf2683: Initial release for service utillities
