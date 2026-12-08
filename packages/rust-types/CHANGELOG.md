# @powersync/service-rust-types

## 0.1.1

### Patch Changes

- 88f65dd: Add `rust_evaluation` option to MongoDB storage configurations. When set to `force`, replicated rows are processed through an experimental Rust implementation of Sync Streams.

  Note that the option required incremental reprocessing and `edition: 3` Sync Streams, doesn't support most SQL functions and expressions yet and only works for MongoDB source databases.

## 0.1.0

### Minor Changes

- bc89e42: Prepare Rust module to accelerate some PowerSync Service features.
