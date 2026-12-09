---
'@powersync/service-core': patch
'@powersync/service-module-mongodb-storage': patch
'@powersync/service-module-mongodb': patch
---

Coordinate MongoDB snapshot and change stream fetch sizes with the storage replication batch profile, requesting twice the storage input row-count target per source fetch.
