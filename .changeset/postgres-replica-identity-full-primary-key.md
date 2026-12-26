---
'@powersync/service-module-postgres': patch
'@powersync/service-image': minor
---

Add the `replica_identity_full_use_primary_key` boolean option for PostgreSQL sources. When enabled, `REPLICA IDENTITY FULL` tables that have a primary key use the primary key as their replica id instead of all columns, so column changes no longer trigger a full re-snapshot and each UPDATE is replicated as a single operation instead of a delete+insert pair. Disabled by default.
