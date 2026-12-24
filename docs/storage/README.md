# Storage Docs

These notes describe bucket storage data structures, invariants, and implementation behavior.

- [Storage v3](./storage-v3.md): storage version 3 data structure notes.
- [Bucket properties](./bucket-properties.md): formal bucket operation properties.
- [Compacting operations](./compacting-operations.md): bucket operation compaction process.
- [Parameter lookups](./parameter-lookups.md): dynamic parameter lookup implementation.

## Optional PostgreSQL checksum index

Checksum aggregation can benefit from a covering index on read-heavy deployments. It uses additional storage and
increases write amplification during replication and compaction. This is not created by default.

Run the [add script](../../modules/module-postgres-storage/maintenance/add-bucket-data-checksum-index.sql)
against the PostgreSQL bucket storage database as a maintenance operation, outside an explicit transaction. Allow
sufficient disk space and monitor the build and write workload. The script intentionally fails if the index name is
already present: verify the existing definition and validity, rather than silently accepting a failed concurrent build.
If the index is not suitable for the workload, use the [remove script](../../modules/module-postgres-storage/maintenance/remove-bucket-data-checksum-index.sql)
outside an explicit transaction. Neither script changes the primary key or the storage migration history.
