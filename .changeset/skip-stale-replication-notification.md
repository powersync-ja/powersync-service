---
'@powersync/service-module-mongodb-storage': patch
'@powersync/service-image': patch
---

Skip checkpoint notifications when replication recovery finds no stream to replace. After a MongoDB storage reset, this prevents stale recovery requests from creating an uncapped `checkpoint_events` collection.
