---
'@powersync/service-core': patch
'@powersync/service-image': patch
'@powersync/lib-services-framework': patch
'@powersync/service-errors': patch
'@powersync/service-module-mongodb-storage': patch
'@powersync/service-module-postgres-storage': patch
---

Check storage migrations before deploying a new sync config, reprocessing a sync config, or starting a replication job. Report pending, unreadable, and inconsistent migration history with distinct error codes. Existing replication jobs continue receiving heartbeats while new jobs wait.
