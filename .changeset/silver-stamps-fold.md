---
'@powersync/service-module-mongodb-storage': minor
'@powersync/service-core': minor
'@powersync/service-image': minor
'@powersync/service-errors': patch
'@powersync/service-module-mongodb': patch
'@powersync/service-rust-types': patch
'@powersync/service-sync-rules': patch
---

Add `rust_evaluation` option to MongoDB storage configurations. When set to `force`, replicated rows are processed through an experimental Rust implementation of Sync Streams.

Note that the option required incremental reprocessing and `edition: 3` Sync Streams, doesn't support most SQL functions and expressions yet and only works for MongoDB source databases.
