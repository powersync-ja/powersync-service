---
'@powersync/service-module-mongodb-storage': patch
---

Ensure write checkpoint read-after-write lookups in `MongoWriteCheckpointAPI` explicitly read from `primary` so a MongoDB URI `readPreference` allowing secondaries cannot return stale checkpoint numbers.
