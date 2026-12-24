# @powersync/service-jpgwire

## 0.21.29

### Patch Changes

- 063c528: Omit TLS SNI for PostgreSQL IP literals in `verify-ca` mode while preserving CA verification and DNS server names.
- Updated dependencies [3348425]
  - @powersync/service-sync-rules@0.45.6

## 0.21.28

### Patch Changes

- 41eef38: Bring pgwire within jpgwire and fix CancelRequest bug
- Updated dependencies [9bebc41]
  - @powersync/service-jsonbig@0.18.0
  - @powersync/service-sync-rules@0.45.1

## 0.21.27

### Patch Changes

- 574ddbd: Change license from FSL to Apache-2.0
- Updated dependencies [7cf585d]
- Updated dependencies [574ddbd]
- Updated dependencies [070ef34]
- Updated dependencies [d951049]
- Updated dependencies [a8d5c22]
  - @powersync/service-sync-rules@0.45.0
  - @powersync/service-jsonbig@0.17.14

## 0.21.26

### Patch Changes

- Updated dependencies [44ce423]
- Updated dependencies [e703ca5]
- Updated dependencies [324093e]
- Updated dependencies [57ef2f4]
- Updated dependencies [6700c71]
  - @powersync/service-sync-rules@0.44.0

## 0.21.25

### Patch Changes

- Updated dependencies [5078032]
- Updated dependencies [e87703a]
- Updated dependencies [18f0c95]
- Updated dependencies [c60db6e]
- Updated dependencies [0483d4e]
  - @powersync/service-sync-rules@0.43.0

## 0.21.24

### Patch Changes

- Updated dependencies [5ae6f75]
  - @powersync/service-sync-rules@0.42.0

## 0.21.23

### Patch Changes

- Updated dependencies [4b6a23e]
- Updated dependencies [189bd9e]
- Updated dependencies [bb08068]
- Updated dependencies [646c0de]
- Updated dependencies [3972bac]
  - @powersync/service-sync-rules@0.41.0

## 0.21.22

### Patch Changes

- 123c801: Reconnect PostgreSQL notification connections and restore `LISTEN` subscriptions when the underlying connection is terminated. Harden connection-slot retries and lease handling, and publish checkpoint notifications atomically with checkpoint updates.
- Updated dependencies [8daa300]
- Updated dependencies [be42e25]
- Updated dependencies [cb4c627]
  - @powersync/service-sync-rules@0.40.0

## 0.21.21

### Patch Changes

- Updated dependencies [ea71bf3]
- Updated dependencies [edc6ed4]
  - @powersync/service-sync-rules@0.39.0

## 0.21.20

### Patch Changes

- Updated dependencies [184c39f]
- Updated dependencies [c3f75df]
- Updated dependencies [4bd35ea]
  - @powersync/service-sync-rules@0.38.0

## 0.21.19

### Patch Changes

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

## 0.21.18

### Patch Changes

- 75174c4: Improve Postgres query errors.
- Updated dependencies [f20f318]
- Updated dependencies [17503d1]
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
  - @powersync/service-jsonbig@0.17.13

## 0.21.17

### Patch Changes

- Updated dependencies [2b72c2a]
- Updated dependencies [4611a49]
  - @powersync/service-sync-rules@0.35.0

## 0.21.16

### Patch Changes

- Updated dependencies [dea1e00]
- Updated dependencies [ada86f2]
  - @powersync/service-sync-rules@0.34.1

## 0.21.15

### Patch Changes

- Updated dependencies [224c35e]
- Updated dependencies [acf1486]
- Updated dependencies [391c5ef]
- Updated dependencies [99de8be]
- Updated dependencies [9daf965]
- Updated dependencies [3d230c2]
- Updated dependencies [3a0627e]
- Updated dependencies [7ce1b8e]
  - @powersync/service-sync-rules@0.34.0

## 0.21.14

### Patch Changes

- Updated dependencies [dcddcf1]
- Updated dependencies [c15efc7]
- Updated dependencies [e7152ce]
- Updated dependencies [b410924]
  - @powersync/service-sync-rules@0.33.0

## 0.21.13

### Patch Changes

- 15aea77: Support connection parameters via database URL query string. PostgreSQL supports `connect_timeout`. MongoDB supports `connectTimeoutMS`, `socketTimeoutMS`, `serverSelectionTimeoutMS`, `maxPoolSize`, `maxIdleTimeMS`. MySQL supports `connectTimeout`, `connectionLimit`, `queueLimit`.
- Updated dependencies [1c45667]
- Updated dependencies [8785a3f]
- Updated dependencies [d7ff4ad]
- Updated dependencies [8bd83e8]
- Updated dependencies [79a9729]
- Updated dependencies [5edd95f]
  - @powersync/service-sync-rules@0.32.0

## 0.21.12

### Patch Changes

- Updated dependencies [a04252d]
  - @powersync/service-sync-rules@0.31.1

## 0.21.11

### Patch Changes

- Updated dependencies [0e99ce0]
- Updated dependencies [479997b]
  - @powersync/service-sync-rules@0.31.0

## 0.21.10

### Patch Changes

- e108ffd: Export SocketAdapter class, the async socket wrapper for pgwire.
- Updated dependencies [05b9661]
- Updated dependencies [eaa04cc]
- Updated dependencies [e578245]
  - @powersync/service-sync-rules@0.30.0

## 0.21.9

### Patch Changes

- bdfd287: Add the `timestamp_max_precision` option for sync rules. It can be set to `seconds`, `milliseconds` or `microseconds` to restrict the precision of synced datetime values.
- c2da2be: Update `pgwire` to version `0.8.1`.
- Updated dependencies [bdfd287]
  - @powersync/service-sync-rules@0.29.10

## 0.21.8

### Patch Changes

- Updated dependencies [21b3a41]
  - @powersync/service-sync-rules@0.29.9

## 0.21.7

### Patch Changes

- 82c490e: Fix stack overflow when parsing large escaped strings in structured values from Postgres.
- Updated dependencies [0156d10]
  - @powersync/service-sync-rules@0.29.8

## 0.21.6

### Patch Changes

- Updated dependencies [fff0024]
  - @powersync/service-sync-rules@0.29.7

## 0.21.5

### Patch Changes

- 88982d9: Migrate to trusted publishing
- Updated dependencies [b4fa979]
- Updated dependencies [c2bd0b0]
- Updated dependencies [0268858]
- Updated dependencies [88982d9]
  - @powersync/service-sync-rules@0.29.6
  - @powersync/service-jsonbig@0.17.12

## 0.21.4

### Patch Changes

- Updated dependencies [a98cecb]
- Updated dependencies [704553e]
  - @powersync/service-sync-rules@0.29.5

## 0.21.3

### Patch Changes

- Updated dependencies [221289d]
  - @powersync/service-sync-rules@0.29.4

## 0.21.2

### Patch Changes

- f34da91: Node 22.19.0 other minor dependency updates
- Updated dependencies [f34da91]
  - @powersync/service-sync-rules@0.29.3

## 0.21.1

### Patch Changes

- Updated dependencies [17aae6d]
  - @powersync/service-sync-rules@0.29.2

## 0.21.0

### Minor Changes

- 9681b4c: Add utilities for parsing serialized structures like compound types and arrays.

### Patch Changes

- Updated dependencies [9681b4c]
  - @powersync/service-sync-rules@0.29.1

## 0.20.2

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
  - @powersync/service-jsonbig@0.17.11

## 0.20.1

### Patch Changes

- a882b94: Change application_name on postgres connections from 'PowerSync' to 'powersync/{version}'.

## 0.20.0

### Minor Changes

- 951b010: Implement resuming of initial replication snapshots.

### Patch Changes

- 08b7aa9: Add types to pgwireRows.

## 0.19.0

### Minor Changes

- 8675236: Allow custom lookup function and tls_servername. Also reduce dependencies.

## 0.18.5

### Patch Changes

- Updated dependencies [fea550f]
- Updated dependencies [fea550f]
  - @powersync/service-sync-rules@0.23.1
  - @powersync/service-types@0.7.0

## 0.18.4

### Patch Changes

- Updated dependencies [0bf1309]
- Updated dependencies [a66be3b]
  - @powersync/service-types@0.6.0
  - @powersync/service-sync-rules@0.23.0

## 0.18.3

### Patch Changes

- f1e9ef3: Improve timeouts and table snapshots for Postgres initial replication.
- Updated dependencies [ebc62ff]
  - @powersync/service-types@0.5.0

## 0.18.2

### Patch Changes

- Updated dependencies [a235c9f]
  - @powersync/service-sync-rules@0.22.0

## 0.18.1

### Patch Changes

- Updated dependencies [35c267f]
  - @powersync/service-types@0.4.0

## 0.18.0

### Minor Changes

- 57bd18b: - Introduced modules to the powersync service architecture
  - Core functionality has been moved to "engine" classes. Modules can register additional functionality with these engines.
  - The sync API functionality used by the routes has been abstracted to an interface. API routes are now managed by the RouterEngine.
  - Replication is managed by the ReplicationEngine and new replication data sources can be registered to the engine by modules.
  - Refactored existing Postgres replication as a module.
  - Removed Postgres specific code from the core service packages.

### Patch Changes

- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
- Updated dependencies [57bd18b]
  - @powersync/service-sync-rules@0.21.0
  - @powersync/service-types@0.3.0

## 0.17.14

### Patch Changes

- Updated dependencies [c9ad713]
  - @powersync/service-types@0.2.0

## 0.17.13

### Patch Changes

- 7587a74: Fix date parsing in replication for dates further back than 100 AD.

## 0.17.12

### Patch Changes

- 5f5163f: Fix performance issue when reading a lot of data from a socket.

## 0.17.11

### Patch Changes

- Updated dependencies [3d9feb2]
  - @powersync/service-types@0.1.0

## 0.17.10

### Patch Changes

- 285f368: Initial public release
- Updated dependencies [285f368]
  - @powersync/service-jsonbig@0.17.10
  - @powersync/service-types@0.0.2
