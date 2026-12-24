# @powersync/lib-service-mongodb

## 0.7.4

### Patch Changes

- c0dfa65: Include compiled JavaScript and TypeScript declarations in published packages when packing with pnpm 12.

## 0.7.3

### Patch Changes

- @powersync/lib-services-framework@0.10.12

## 0.7.2

### Patch Changes

- Updated dependencies [2c5a8a3]
  - @powersync/lib-services-framework@0.10.11

## 0.7.1

### Patch Changes

- @powersync/lib-services-framework@0.10.10

## 0.7.0

### Minor Changes

- e4f7204: Update mongodb driver to 7.10.0.

### Patch Changes

- Updated dependencies [32e22cb]
- Updated dependencies [e4f7204]
  - @powersync/lib-services-framework@0.10.9

## 0.6.39

### Patch Changes

- @powersync/lib-services-framework@0.10.8

## 0.6.38

### Patch Changes

- @powersync/lib-services-framework@0.10.7

## 0.6.37

### Patch Changes

- @powersync/lib-services-framework@0.10.6

## 0.6.36

### Patch Changes

- a564bf5: [MongoDB storage] Sequential/batched metric calculations to reduce connection pool usage. Tweak idle timeout and metric cache durations.

## 0.6.35

### Patch Changes

- 574ddbd: Change license from FSL to Apache-2.0
- Updated dependencies [574ddbd]
  - @powersync/lib-services-framework@0.10.5

## 0.6.34

### Patch Changes

- Updated dependencies [44ce423]
  - @powersync/lib-services-framework@0.10.4

## 0.6.33

### Patch Changes

- @powersync/lib-services-framework@0.10.3

## 0.6.32

### Patch Changes

- @powersync/lib-services-framework@0.10.2

## 0.6.31

### Patch Changes

- @powersync/lib-services-framework@0.10.1

## 0.6.30

### Patch Changes

- 37591e9: [MongoDB Storage] Use batched deletes for clearing data.
- Updated dependencies [2189250]
  - @powersync/lib-services-framework@0.10.0

## 0.6.29

### Patch Changes

- @powersync/lib-services-framework@0.9.8

## 0.6.28

### Patch Changes

- e4f683d: [MongoDB Storage] Add experimental option to allow reading data from secondaries.
  - @powersync/lib-services-framework@0.9.7

## 0.6.27

### Patch Changes

- @powersync/lib-services-framework@0.9.6

## 0.6.26

### Patch Changes

- 99d33d5: Normalize socket addresses to bare hostnames before IP-range validation, so direct-IP literals with any port form are recognized as IPs.
- Updated dependencies [99d33d5]
- Updated dependencies [a94b6c3]
  - @powersync/lib-services-framework@0.9.5

## 0.6.25

### Patch Changes

- cdb8993: Add `config.storage_version` configuration option.
- Updated dependencies [f20f318]
- Updated dependencies [2b19fc3]
  - @powersync/lib-services-framework@0.9.4

## 0.6.24

### Patch Changes

- 85508d1: Fix authentication failure when MongoDB password contains URL-encoded characters.
- Updated dependencies [afc9890]
- Updated dependencies [756746c]
  - @powersync/lib-services-framework@0.9.3

## 0.6.23

### Patch Changes

- @powersync/lib-services-framework@0.9.2

## 0.6.22

### Patch Changes

- @powersync/lib-services-framework@0.9.1

## 0.6.21

### Patch Changes

- Updated dependencies [8c5bb3b]
  - @powersync/lib-services-framework@0.9.0

## 0.6.20

### Patch Changes

- 15aea77: Support connection parameters via database URL query string. PostgreSQL supports `connect_timeout`. MongoDB supports `connectTimeoutMS`, `socketTimeoutMS`, `serverSelectionTimeoutMS`, `maxPoolSize`, `maxIdleTimeMS`. MySQL supports `connectTimeout`, `connectionLimit`, `queueLimit`.
  - @powersync/lib-services-framework@0.8.3

## 0.6.19

### Patch Changes

- @powersync/lib-services-framework@0.8.2

## 0.6.18

### Patch Changes

- @powersync/lib-services-framework@0.8.1

## 0.6.17

### Patch Changes

- 5d683cd: Add support for zstd and snappy compressors for MongoDB connections, in addition to zlib which was already supported.
- Updated dependencies [a02cc58]
  - @powersync/lib-services-framework@0.8.0

## 0.6.16

### Patch Changes

- @powersync/lib-services-framework@0.7.14

## 0.6.15

### Patch Changes

- @powersync/lib-services-framework@0.7.13

## 0.6.14

### Patch Changes

- @powersync/lib-services-framework@0.7.12

## 0.6.13

### Patch Changes

- @powersync/lib-services-framework@0.7.11

## 0.6.12

### Patch Changes

- @powersync/lib-services-framework@0.7.10

## 0.6.11

### Patch Changes

- 88982d9: Migrate to trusted publishing
- Updated dependencies [80fd68b]
- Updated dependencies [88982d9]
  - @powersync/lib-services-framework@0.7.9

## 0.6.10

### Patch Changes

- da7ecc6: Upgrade mongodb driver to improve stability.
- Updated dependencies [da7ecc6]
  - @powersync/lib-services-framework@0.7.8

## 0.6.9

### Patch Changes

- @powersync/lib-services-framework@0.7.7

## 0.6.8

### Patch Changes

- Updated dependencies [f34da91]
  - @powersync/lib-services-framework@0.7.6

## 0.6.7

### Patch Changes

- @powersync/lib-services-framework@0.7.5

## 0.6.6

### Patch Changes

- @powersync/lib-services-framework@0.7.4

## 0.6.5

### Patch Changes

- 6352283: Fix pre-computing of checksums after intial replication causing replication timeouts

## 0.6.4

### Patch Changes

- 6315334: [MongoDB Storage] Increase checksum timeouts
- 060b829: Update license abbreviation to FSL-1.1-ALv2.
- Updated dependencies [060b829]
  - @powersync/lib-services-framework@0.7.3

## 0.6.3

### Patch Changes

- @powersync/lib-services-framework@0.7.2

## 0.6.2

### Patch Changes

- a60f2c7: [MongoDB Storage] Improve error messages for checksum query timeouts
- 71cf892: Add 'powersync' or 'powersync-storage' as the app name for database connections.
- 60bf5f9: [MongoDB Replication] Fix resumeTokens going back in time on busy change streams.
  - @powersync/lib-services-framework@0.7.1

## 0.6.1

### Patch Changes

- f9e8673: [MongoDB Storage] Handle connection errors on startup
- Updated dependencies [951b010]
- Updated dependencies [f9e8673]
  - @powersync/lib-services-framework@0.7.0

## 0.6.0

### Minor Changes

- d154682: [MongoDB] Add support for plain "mongodb://" URIs for replica sets (multiple hostnames).

### Patch Changes

- Updated dependencies [9dc4e01]
- Updated dependencies [94f657d]
- Updated dependencies [d154682]
- Updated dependencies [ca0a566]
  - @powersync/lib-services-framework@0.6.0

## 0.5.2

### Patch Changes

- 08f6ae8: [MongoDB] Fix resume token handling when no events are received
  - @powersync/lib-services-framework@0.5.4

## 0.5.1

### Patch Changes

- 7d1cd98: Skip large rows, rather than causing hard replication errors

## 0.5.0

### Minor Changes

- ba7baeb: Make some service limits configurable.

## 0.4.3

### Patch Changes

- b4fe4ae: Upgrade mongodb and bson packages, removing the need for some workarounds.
- Updated dependencies [b4fe4ae]
  - @powersync/lib-services-framework@0.5.3

## 0.4.2

### Patch Changes

- @powersync/lib-services-framework@0.5.2

## 0.4.1

### Patch Changes

- @powersync/lib-services-framework@0.5.1

## 0.4.0

### Minor Changes

- 8675236: Allow limiting IP ranges of outgoing connections

### Patch Changes

- f049aa9: Introduce standard error codes
- Updated dependencies [8675236]
- Updated dependencies [f049aa9]
  - @powersync/lib-services-framework@0.5.0

## 0.3.1

### Patch Changes

- Updated dependencies [9d9ff08]
  - @powersync/lib-services-framework@0.4.0

## 0.3.0

### Minor Changes

- 9709b2d: Shared MongoDB dependency between modules. This should help avoid potential multiple versions of MongoDB being present in a project.

## 0.2.0

### Minor Changes

- fea550f: Moved MongoDB sync bucket storage implementation to the MongoDB module.

### Patch Changes

- Updated dependencies [fea550f]
- Updated dependencies [fea550f]
  - @powersync/lib-services-framework@0.3.0
