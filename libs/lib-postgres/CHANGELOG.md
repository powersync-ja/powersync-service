# @powersync/lib-service-postgres

## 0.5.16

### Patch Changes

- c0dfa65: Include compiled JavaScript and TypeScript declarations in published packages when packing with pnpm 12.
- Updated dependencies [c0dfa65]
  - @powersync/service-types@0.22.1

## 0.5.15

### Patch Changes

- Updated dependencies [063c528]
  - @powersync/service-jpgwire@0.21.29
  - @powersync/lib-services-framework@0.10.12

## 0.5.14

### Patch Changes

- Updated dependencies [2c5a8a3]
  - @powersync/lib-services-framework@0.10.11

## 0.5.13

### Patch Changes

- @powersync/lib-services-framework@0.10.10

## 0.5.12

### Patch Changes

- Updated dependencies [4d8334d]
- Updated dependencies [32e22cb]
- Updated dependencies [e4f7204]
  - @powersync/service-types@0.22.0
  - @powersync/lib-services-framework@0.10.9

## 0.5.11

### Patch Changes

- @powersync/lib-services-framework@0.10.8

## 0.5.10

### Patch Changes

- @powersync/lib-services-framework@0.10.7

## 0.5.9

### Patch Changes

- Updated dependencies [41eef38]
  - @powersync/service-jpgwire@0.21.28
  - @powersync/lib-services-framework@0.10.6

## 0.5.8

### Patch Changes

- 574ddbd: Change license from FSL to Apache-2.0
- Updated dependencies [574ddbd]
- Updated dependencies [85c5e12]
  - @powersync/lib-services-framework@0.10.5
  - @powersync/service-jpgwire@0.21.27
  - @powersync/service-types@0.21.0

## 0.5.7

### Patch Changes

- Updated dependencies [44ce423]
- Updated dependencies [51a1a89]
  - @powersync/service-types@0.20.0
  - @powersync/lib-services-framework@0.10.4
  - @powersync/service-jpgwire@0.21.26

## 0.5.6

### Patch Changes

- Updated dependencies [5078032]
  - @powersync/service-types@0.19.0
  - @powersync/lib-services-framework@0.10.3
  - @powersync/service-jpgwire@0.21.25

## 0.5.5

### Patch Changes

- @powersync/lib-services-framework@0.10.2
- @powersync/service-jpgwire@0.21.24

## 0.5.4

### Patch Changes

- 4e4063b: Optimize runtime type checks, closes https://github.com/powersync-ja/powersync-service/issues/771.
- Updated dependencies [33a3c23]
- Updated dependencies [fccdff2]
- Updated dependencies [4e4063b]
- Updated dependencies [4037e8f]
  - @powersync/service-types@0.18.0
  - @powersync/lib-services-framework@0.10.1
  - @powersync/service-jpgwire@0.21.23

## 0.5.3

### Patch Changes

- 123c801: Reconnect PostgreSQL notification connections and restore `LISTEN` subscriptions when the underlying connection is terminated. Harden connection-slot retries and lease handling, and publish checkpoint notifications atomically with checkpoint updates.
- Updated dependencies [2189250]
- Updated dependencies [123c801]
  - @powersync/lib-services-framework@0.10.0
  - @powersync/service-types@0.17.0
  - @powersync/service-jpgwire@0.21.22

## 0.5.2

### Patch Changes

- @powersync/lib-services-framework@0.9.8
- @powersync/service-jpgwire@0.21.21

## 0.5.1

### Patch Changes

- Updated dependencies [c2edf86]
  - @powersync/service-types@0.16.1
  - @powersync/lib-services-framework@0.9.7

## 0.5.0

### Minor Changes

- a91a08f: [Experimental] Enable incremental reprocessing for MongoDB source + MongoDB storage. This includes significant changes to the v3 storage format.

### Patch Changes

- Updated dependencies [a91a08f]
  - @powersync/service-types@0.16.0
  - @powersync/lib-services-framework@0.9.6
  - @powersync/service-jpgwire@0.21.20

## 0.4.28

### Patch Changes

- Updated dependencies [99d33d5]
- Updated dependencies [a94b6c3]
  - @powersync/lib-services-framework@0.9.5
  - @powersync/service-jpgwire@0.21.19

## 0.4.27

### Patch Changes

- 2b19fc3: Update first-party uuid dependencies to v14.
- Updated dependencies [f20f318]
- Updated dependencies [ad9ea06]
- Updated dependencies [040fffd]
- Updated dependencies [75174c4]
- Updated dependencies [2b19fc3]
  - @powersync/lib-services-framework@0.9.4
  - @powersync/service-types@0.15.2
  - @powersync/service-jpgwire@0.21.18

## 0.4.26

### Patch Changes

- 756746c: Fix PSYNC_S2305 logging when parameter limit is exceeded.
- Updated dependencies [41875f7]
- Updated dependencies [afc9890]
- Updated dependencies [756746c]
  - @powersync/service-types@0.15.1
  - @powersync/lib-services-framework@0.9.3
  - @powersync/service-jpgwire@0.21.17

## 0.4.25

### Patch Changes

- df451c6: Node 24.14.0 and other dependency upgrades.
  - @powersync/lib-services-framework@0.9.2
  - @powersync/service-jpgwire@0.21.16

## 0.4.24

### Patch Changes

- @powersync/lib-services-framework@0.9.1
- @powersync/service-jpgwire@0.21.15

## 0.4.23

### Patch Changes

- Updated dependencies [8c5bb3b]
  - @powersync/lib-services-framework@0.9.0
  - @powersync/service-jpgwire@0.21.14

## 0.4.22

### Patch Changes

- 15aea77: Support connection parameters via database URL query string. PostgreSQL supports `connect_timeout`. MongoDB supports `connectTimeoutMS`, `socketTimeoutMS`, `serverSelectionTimeoutMS`, `maxPoolSize`, `maxIdleTimeMS`. MySQL supports `connectTimeout`, `connectionLimit`, `queueLimit`.
- Updated dependencies [15aea77]
- Updated dependencies [0998251]
- Updated dependencies [c683322]
  - @powersync/service-jpgwire@0.21.13
  - @powersync/service-types@0.15.0
  - @powersync/lib-services-framework@0.8.3

## 0.4.21

### Patch Changes

- @powersync/lib-services-framework@0.8.2
- @powersync/service-jpgwire@0.21.12

## 0.4.20

### Patch Changes

- @powersync/lib-services-framework@0.8.1
- @powersync/service-jpgwire@0.21.11

## 0.4.19

### Patch Changes

- Updated dependencies [a02cc58]
- Updated dependencies [e108ffd]
  - @powersync/lib-services-framework@0.8.0
  - @powersync/service-types@0.14.0
  - @powersync/service-jpgwire@0.21.10

## 0.4.18

### Patch Changes

- Updated dependencies [bdfd287]
- Updated dependencies [c2da2be]
  - @powersync/service-jpgwire@0.21.9
  - @powersync/lib-services-framework@0.7.14

## 0.4.17

### Patch Changes

- @powersync/lib-services-framework@0.7.13
- @powersync/service-jpgwire@0.21.8

## 0.4.16

### Patch Changes

- Updated dependencies [dc696b1]
  - @powersync/service-types@0.13.3
  - @powersync/lib-services-framework@0.7.12

## 0.4.15

### Patch Changes

- Updated dependencies [57f7660]
- Updated dependencies [82c490e]
  - @powersync/service-types@0.13.2
  - @powersync/service-jpgwire@0.21.7
  - @powersync/lib-services-framework@0.7.11

## 0.4.14

### Patch Changes

- @powersync/lib-services-framework@0.7.10
- @powersync/service-jpgwire@0.21.6

## 0.4.13

### Patch Changes

- 0e9aa94: Improve replication slot health detection, automatically re-creating "lost" slots.
- 88982d9: Migrate to trusted publishing
- Updated dependencies [80fd68b]
- Updated dependencies [88982d9]
  - @powersync/lib-services-framework@0.7.9
  - @powersync/service-types@0.13.1
  - @powersync/service-jpgwire@0.21.5

## 0.4.12

### Patch Changes

- Updated dependencies [da7ecc6]
  - @powersync/lib-services-framework@0.7.8
  - @powersync/service-jpgwire@0.21.4

## 0.4.11

### Patch Changes

- @powersync/lib-services-framework@0.7.7
- @powersync/service-jpgwire@0.21.3

## 0.4.10

### Patch Changes

- Updated dependencies [f34da91]
  - @powersync/lib-services-framework@0.7.6
  - @powersync/service-jpgwire@0.21.2

## 0.4.9

### Patch Changes

- @powersync/lib-services-framework@0.7.5
- @powersync/service-jpgwire@0.21.1

## 0.4.8

### Patch Changes

- Updated dependencies [9681b4c]
  - @powersync/service-jpgwire@0.21.0
  - @powersync/lib-services-framework@0.7.4

## 0.4.7

### Patch Changes

- 060b829: Update license abbreviation to FSL-1.1-ALv2.
- Updated dependencies [f56acce]
- Updated dependencies [86807d0]
- Updated dependencies [060b829]
  - @powersync/service-types@0.13.0
  - @powersync/lib-services-framework@0.7.3
  - @powersync/service-jpgwire@0.20.2

## 0.4.6

### Patch Changes

- Updated dependencies [a882b94]
  - @powersync/service-jpgwire@0.20.1
  - @powersync/lib-services-framework@0.7.2

## 0.4.5

### Patch Changes

- Updated dependencies [ba1ceef]
  - @powersync/service-types@0.12.1
  - @powersync/lib-services-framework@0.7.1

## 0.4.4

### Patch Changes

- Updated dependencies [0ccd470]
- Updated dependencies [08b7aa9]
- Updated dependencies [951b010]
- Updated dependencies [f9e8673]
  - @powersync/service-types@0.12.0
  - @powersync/service-jpgwire@0.20.0
  - @powersync/lib-services-framework@0.7.0

## 0.4.3

### Patch Changes

- 94f657d: Add additional log metadata to sync requests.
- Updated dependencies [9dc4e01]
- Updated dependencies [94f657d]
- Updated dependencies [d154682]
- Updated dependencies [c672380]
- Updated dependencies [ca0a566]
- Updated dependencies [ca0a566]
  - @powersync/lib-services-framework@0.6.0
  - @powersync/service-types@0.11.0

## 0.4.2

### Patch Changes

- @powersync/lib-services-framework@0.5.4

## 0.4.1

### Patch Changes

- Updated dependencies [d1b83ce]
  - @powersync/service-types@0.10.0

## 0.4.0

### Minor Changes

- 698467c: Use bigint everywhere internally for OpId.
- ba7baeb: Make some service limits configurable.

### Patch Changes

- Updated dependencies [ba7baeb]
  - @powersync/service-types@0.9.0

## 0.3.3

### Patch Changes

- Updated dependencies [b4fe4ae]
  - @powersync/lib-services-framework@0.5.3

## 0.3.2

### Patch Changes

- @powersync/lib-services-framework@0.5.2

## 0.3.1

### Patch Changes

- Updated dependencies [4b43cdb]
  - @powersync/service-types@0.8.0
  - @powersync/lib-services-framework@0.5.1

## 0.3.0

### Minor Changes

- 223f701: Added utilities for Postgres server and database identification.

## 0.2.0

### Minor Changes

- 8675236: Allow limiting IP ranges of outgoing connections

### Patch Changes

- f049aa9: Introduce standard error codes
- Updated dependencies [8675236]
- Updated dependencies [8675236]
- Updated dependencies [8675236]
- Updated dependencies [f049aa9]
  - @powersync/service-types@0.7.1
  - @powersync/lib-services-framework@0.5.0
  - @powersync/service-jpgwire@0.19.0

## 0.1.0

### Minor Changes

- 9d9ff08: Initial release of Postgres bucket storage.

### Patch Changes

- Updated dependencies [9d9ff08]
  - @powersync/lib-services-framework@0.4.0
