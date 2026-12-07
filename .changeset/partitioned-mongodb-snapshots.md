---
'@powersync/service-module-mongodb': minor
---

Allow MongoDB replication query providers to split a table snapshot into partitions, each paged in `_id` order and resumable. Providers implement `getSnapshotPartitions` in place of `getSnapshotFilter`, and the new `estimateSnapshotCount` for progress counts; the exported `estimateDefaultSnapshotCount` gives the default behaviour. This lets a filter such as a large `$in` be read in smaller batches of values, each served efficiently by an index such as `{ store_id: 1, _id: 1 }`.
