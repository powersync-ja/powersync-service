---
'@powersync/service-module-mongodb-storage': patch
---

Fix compaction using up the storage connection pool while it waits for replication, which could block both for over a minute.
