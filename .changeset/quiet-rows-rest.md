---
'@powersync/service-module-postgres-storage': patch
'@powersync/service-image': patch
---

Avoid downloading the full sync config from Postgres bucket storage on every replicator refresh.
