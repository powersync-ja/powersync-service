# @powersync/service-core-tests

## 0.18.8

### Patch Changes

- c0dfa65: Include compiled JavaScript and TypeScript declarations in published packages when packing with pnpm 12.
- Updated dependencies [c0dfa65]
  - @powersync/service-core@1.32.4

## 0.18.7

### Patch Changes

- e72e251: Restructure http response batching, which can reduce the number of individual HTTP 2 frames.
- Updated dependencies [4d8334d]
- Updated dependencies [e72e251]
- Updated dependencies [4fe0c64]
- Updated dependencies [adbe85a]
- Updated dependencies [32e22cb]
- Updated dependencies [e4f7204]
  - @powersync/service-core@1.32.0
  - @powersync/lib-services-framework@0.10.9
  - @powersync/service-sync-rules@0.45.4

## 0.18.6

### Patch Changes

- Updated dependencies [de9deec]
- Updated dependencies [baea889]
- Updated dependencies [9bebc41]
  - @powersync/service-core@1.29.0
  - @powersync/service-jsonbig@0.18.0
  - @powersync/service-sync-rules@0.45.1
  - @powersync/lib-services-framework@0.10.6

## 0.18.5

### Patch Changes

- 574ddbd: Change license from FSL to Apache-2.0
- 071507a: Add shared storage regression tests for rejected configured sync configs, including pending deployment cancellation, active config recovery, and diagnostics preservation.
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
  - @powersync/service-jsonbig@0.17.14

## 0.18.4

### Patch Changes

- Updated dependencies [44ce423]
- Updated dependencies [51a1a89]
- Updated dependencies [e703ca5]
- Updated dependencies [324093e]
- Updated dependencies [286b0f8]
- Updated dependencies [57ef2f4]
- Updated dependencies [6700c71]
  - @powersync/service-sync-rules@0.44.0
  - @powersync/service-core@1.27.1
  - @powersync/lib-services-framework@0.10.4

## 0.18.3

### Patch Changes

- 5078032: Change the default MongoDB storage version from 2 to 4.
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
  - @powersync/service-sync-rules@0.43.0
  - @powersync/lib-services-framework@0.10.3

## 0.18.2

### Patch Changes

- Updated dependencies [f842b4e]
- Updated dependencies [5ae6f75]
  - @powersync/service-core@1.26.1
  - @powersync/service-sync-rules@0.42.0
  - @powersync/lib-services-framework@0.10.2

## 0.18.1

### Patch Changes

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
  - @powersync/lib-services-framework@0.10.1

## 0.18.0

### Minor Changes

- 2189250: Add `/sync/checkpoint-request` for client-supplied checkpoint request ids, previously called write checkpoint ids. The route returns the stored `checkpoint_request_id`, storage now treats managed request ids as monotonic per user/client, custom checkpoint request ids continue to use the existing `checkpoint` field for backwards compatibility, and `checkpoint_requested_at` metadata lets compact jobs remove expired request-derived checkpoint records.

  This release includes storage migrations for the checkpoint request metadata. Self-hosters should run migrations as part of the upgrade.

### Patch Changes

- 63707af: Stability and performance fixes for MongoDB storage V3.
- Updated dependencies [087b61e]
- Updated dependencies [2189250]
- Updated dependencies [922f974]
- Updated dependencies [c4860c9]
- Updated dependencies [483415d]
- Updated dependencies [8daa300]
- Updated dependencies [aab068b]
- Updated dependencies [37591e9]
- Updated dependencies [be42e25]
- Updated dependencies [cb4c627]
  - @powersync/service-core@1.24.0
  - @powersync/lib-services-framework@0.10.0
  - @powersync/service-sync-rules@0.40.0

## 0.17.2

### Patch Changes

- Updated dependencies [ea71bf3]
- Updated dependencies [ea31f64]
- Updated dependencies [edc6ed4]
  - @powersync/service-sync-rules@0.39.0
  - @powersync/service-core@1.23.3
  - @powersync/lib-services-framework@0.9.8

## 0.17.1

### Patch Changes

- 71d4a0a: Add logs for checkpoint_complete to assist with debugging. Remove "sync lock" logs.
- e4f683d: [MongoDB Storage] Add experimental option to allow reading data from secondaries.
- 71d4a0a: Fix edge case where the service can return incomplete data. This could happen when using bucket priorities, and a checkpoint is invalidated by the compact process while syncing.
- df9ab1e: Batch concurrent write checkpoint requests and increase request limits to improve throughput.
- Updated dependencies [71d4a0a]
- Updated dependencies [e4f683d]
- Updated dependencies [71d4a0a]
- Updated dependencies [a6ae678]
- Updated dependencies [c2edf86]
- Updated dependencies [df9ab1e]
  - @powersync/service-core@1.23.2
  - @powersync/service-sync-rules@0.38.1
  - @powersync/lib-services-framework@0.9.7

## 0.17.0

### Minor Changes

- a91a08f: [Experimental] Enable incremental reprocessing for MongoDB source + MongoDB storage. This includes significant changes to the v3 storage format.

### Patch Changes

- Updated dependencies [a91a08f]
- Updated dependencies [184c39f]
- Updated dependencies [c3f75df]
- Updated dependencies [4bd35ea]
  - @powersync/service-core@1.23.0
  - @powersync/service-sync-rules@0.38.0
  - @powersync/lib-services-framework@0.9.6

## 0.16.0

### Minor Changes

- e2bf1ad: [Internal] rework resolveTables to handle multiple SourceTables.

### Patch Changes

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

## 0.15.5

### Patch Changes

- cdb8993: Add `config.storage_version` configuration option.
- 040fffd: Improve consistency of logs and error messages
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
  - @powersync/service-jsonbig@0.17.13

## 0.15.4

### Patch Changes

- Updated dependencies [41875f7]
- Updated dependencies [2b72c2a]
- Updated dependencies [4611a49]
- Updated dependencies [b6a7896]
- Updated dependencies [2b72c2a]
- Updated dependencies [756746c]
  - @powersync/service-core@1.20.5
  - @powersync/service-sync-rules@0.35.0

## 0.15.3

### Patch Changes

- df451c6: Node 24.14.0 and other dependency upgrades.
- Updated dependencies [df451c6]
- Updated dependencies [dea1e00]
- Updated dependencies [ada86f2]
- Updated dependencies [11b4deb]
  - @powersync/service-core@1.20.4
  - @powersync/service-sync-rules@0.34.1

## 0.15.2

### Patch Changes

- @powersync/service-core@1.20.3

## 0.15.1

### Patch Changes

- 8d5d7ee: Added schema change detection and handling for the SQL Server adapter
- 4c92c24: [Internal] Add a createWriter() API to replace startBatch().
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
  - @powersync/service-sync-rules@0.33.0

## 0.14.0

### Minor Changes

- 8a4c34e: Refactor `BucketStorageFactory` and `PersistedSyncRulesContent` to be abstract classes instead of interfaces.
- 8bd83e8: Introduce storage versions.

### Patch Changes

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
  - @powersync/service-core@1.20.0
  - @powersync/service-sync-rules@0.32.0

## 0.13.2

### Patch Changes

- Updated dependencies [a04252d]
  - @powersync/service-sync-rules@0.31.1
  - @powersync/service-core@1.19.2

## 0.13.1

### Patch Changes

- 479997b: Introduce `BaseSyncConfig` to represent SQL-based sync rules and precompiled sync plans.
- d1c2228: [MongoDB Storage] Optimize the compact job, avoiding re-compacting buckets in the same job.
- Updated dependencies [0e99ce0]
- Updated dependencies [479997b]
- Updated dependencies [d1c2228]
- Updated dependencies [1a1a4cc]
  - @powersync/service-sync-rules@0.31.0
  - @powersync/service-core@1.19.1

## 0.13.0

### Minor Changes

- e578245: [Internal] Refactor sync rule representation to split out the parsed definitions from the hydrated state.

### Patch Changes

- 05b9661: Remove `parameterQueryLookups` from `BucketParameterQuerier`.
- Updated dependencies [05b9661]
- Updated dependencies [eaa04cc]
- Updated dependencies [781d0e3]
- Updated dependencies [e578245]
- Updated dependencies [3040079]
- Updated dependencies [3b2c512]
- Updated dependencies [a02cc58]
  - @powersync/service-core@1.19.0
  - @powersync/service-sync-rules@0.30.0

## 0.12.16

### Patch Changes

- Updated dependencies [8fdbf8d]
- Updated dependencies [bdfd287]
  - @powersync/service-core@1.18.2
  - @powersync/service-sync-rules@0.29.10

## 0.12.15

### Patch Changes

- Updated dependencies [21b3a41]
  - @powersync/service-sync-rules@0.29.9
  - @powersync/service-core@1.18.1

## 0.12.14

### Patch Changes

- Updated dependencies [dc696b1]
- Updated dependencies [b77bb2c]
  - @powersync/service-core@1.18.0

## 0.12.13

### Patch Changes

- 57f7660: General client connections analytics added
- Updated dependencies [57f7660]
- Updated dependencies [c050acd]
- Updated dependencies [0156d10]
- Updated dependencies [6eee0b3]
  - @powersync/service-core@1.17.0
  - @powersync/service-sync-rules@0.29.8

## 0.12.12

### Patch Changes

- Updated dependencies [fff0024]
  - @powersync/service-sync-rules@0.29.7
  - @powersync/service-core@1.16.3

## 0.12.11

### Patch Changes

- b364581: Avoid re-compacting recently compacted buckets.
- b364581: Reduce batch size for checksum pre-calculations to reduce timeouts.
- Updated dependencies [b364581]
- Updated dependencies [d889219]
- Updated dependencies [0ace0d3]
- Updated dependencies [7eb7957]
- Updated dependencies [b364581]
  - @powersync/service-core@1.16.2

## 0.12.10

### Patch Changes

- Updated dependencies [c6bdb4f]
  - @powersync/service-core@1.16.1

## 0.12.9

### Patch Changes

- 88982d9: Migrate to trusted publishing
- Updated dependencies [b4fa979]
- Updated dependencies [80fd68b]
- Updated dependencies [c2bd0b0]
- Updated dependencies [0268858]
- Updated dependencies [88982d9]
  - @powersync/service-sync-rules@0.29.6
  - @powersync/service-core@1.16.0
  - @powersync/service-jsonbig@0.17.12

## 0.12.8

### Patch Changes

- Updated dependencies [a98cecb]
- Updated dependencies [da7ecc6]
- Updated dependencies [5328802]
- Updated dependencies [704553e]
  - @powersync/service-sync-rules@0.29.5
  - @powersync/service-core@1.15.8

## 0.12.7

### Patch Changes

- Updated dependencies [d976830]
  - @powersync/service-core@1.15.7

## 0.12.6

### Patch Changes

- Updated dependencies [221289d]
  - @powersync/service-core@1.15.6
  - @powersync/service-sync-rules@0.29.4

## 0.12.5

### Patch Changes

- f34da91: Node 22.19.0 other minor dependency updates
- Updated dependencies [f34da91]
  - @powersync/service-sync-rules@0.29.3
  - @powersync/service-core@1.15.5

## 0.12.4

### Patch Changes

- Updated dependencies [17aae6d]
- Updated dependencies [a2b8bb0]
- Updated dependencies [f400b0f]
  - @powersync/service-sync-rules@0.29.2
  - @powersync/service-core@1.15.4

## 0.12.3

### Patch Changes

- f1b4cef: Fix checksum calculation issues with large buckets.
- Updated dependencies [9681b4c]
- Updated dependencies [f1b4cef]
  - @powersync/service-sync-rules@0.29.1
  - @powersync/service-core@1.15.3

## 0.12.2

### Patch Changes

- 725daa1: Fix rare issue of incorrect checksums on fallback after checksum query timed out.
- Updated dependencies [bec7496]
  - @powersync/service-core@1.15.2

## 0.12.1

### Patch Changes

- Updated dependencies [6352283]
- Updated dependencies [6352283]
  - @powersync/service-core@1.15.1

## 0.12.0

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

## 0.10.4

### Patch Changes

- Updated dependencies [a60f2c7]
- Updated dependencies [71cf892]
- Updated dependencies [ba1ceef]
- Updated dependencies [60bf5f9]
- Updated dependencies [f1431b6]
  - @powersync/service-core@1.13.4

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

- Updated dependencies [1b326fb]
  - @powersync/service-core@1.13.1

## 0.10.0

### Minor Changes

- 0ccd470: Add powersync_replication_lag_seconds metric
- d235f7b: [MongoDB Storage] Remove change streams on bucket storage database due to performance overhead.

### Patch Changes

- Updated dependencies [08b7aa9]
- Updated dependencies [0ccd470]
- Updated dependencies [1907356]
- Updated dependencies [951b010]
- Updated dependencies [d235f7b]
- Updated dependencies [f9e8673]
  - @powersync/service-core@1.13.0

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

- 05b9593: [Postgres Storage] Fix op_id_sequence initialization edge case
- Updated dependencies [ca0a566]
- Updated dependencies [9dc4e01]
- Updated dependencies [94f657d]
- Updated dependencies [05c24d2]
- Updated dependencies [d154682]
- Updated dependencies [c672380]
- Updated dependencies [d869876]
  - @powersync/service-core@1.12.0
  - @powersync/service-sync-rules@0.26.1

## 0.9.3

### Patch Changes

- 23ec406: Fix has_more and other data batch metadata
- Updated dependencies [08f6ae8]
- Updated dependencies [23ec406]
- Updated dependencies [64e51d1]
  - @powersync/service-core@1.11.3

## 0.9.2

### Patch Changes

- Updated dependencies [ac6ae0d]
  - @powersync/service-sync-rules@0.26.0
  - @powersync/service-core@1.11.2

## 0.9.1

### Patch Changes

- Updated dependencies [08e6e92]
  - @powersync/service-core@1.11.1

## 0.9.0

### Minor Changes

- d1b83ce: Refactored Metrics to use a MetricsEngine which is telemetry framework agnostic.

### Patch Changes

- Updated dependencies [d1b83ce]
  - @powersync/service-core@1.11.0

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

- Updated dependencies [7348ea0]
  - @powersync/service-core@1.8.1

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

## 0.6.1

### Patch Changes

- @powersync/service-core@1.7.2

## 0.6.0

### Minor Changes

- 346382e: Added compacting test for interleaved bucket operations.

### Patch Changes

- 346382e: Unified compacting options between storage providers.
- Updated dependencies [b4fe4ae]
- Updated dependencies [88ab679]
- Updated dependencies [2f75fd7]
- Updated dependencies [346382e]
- Updated dependencies [9b1868d]
  - @powersync/service-core@1.7.1

## 0.5.0

### Minor Changes

- 436eee6: Minor optimizations to new checkpoint calulations.

### Patch Changes

- Updated dependencies [436eee6]
- Updated dependencies [15283d4]
- Updated dependencies [88d4cb3]
- Updated dependencies [f55e36a]
  - @powersync/service-core@1.7.0
  - @powersync/service-sync-rules@0.24.0

## 0.4.1

### Patch Changes

- Updated dependencies [ffc8d98]
  - @powersync/service-core@0.18.1

## 0.4.0

### Minor Changes

- 4b43cdb: Exit replication process when sync rules are not valid; configurable with a new `sync_rules.exit_on_error` option.

### Patch Changes

- Updated dependencies [e26e434]
- Updated dependencies [4b43cdb]
- Updated dependencies [9a9e668]
  - @powersync/service-sync-rules@0.23.4
  - @powersync/service-core@0.18.0

## 0.3.3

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

- Updated dependencies [f049aa9]
- Updated dependencies [8675236]
- Updated dependencies [f049aa9]
- Updated dependencies [8675236]
- Updated dependencies [f049aa9]
  - @powersync/service-core@0.16.0
  - @powersync/service-sync-rules@0.23.2

## 0.3.0

### Minor Changes

- 9d9ff08: Updated BucketStorageFactory to use AsyncDisposable
- 9d9ff08: Improved migrations logic. Up migrations can be executed correctly after down migrations.

### Patch Changes

- Updated dependencies [9d9ff08]
- Updated dependencies [9d9ff08]
  - @powersync/service-core@0.15.0

## 0.2.0

### Minor Changes

- fea550f: Initial release of shared tests for different sync bucket storage providers

### Patch Changes

- Updated dependencies [fea550f]
- Updated dependencies [fea550f]
- Updated dependencies [48320b5]
  - @powersync/service-core@0.14.0
  - @powersync/service-sync-rules@0.23.1
