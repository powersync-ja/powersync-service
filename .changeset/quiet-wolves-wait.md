---
'@powersync/service-core': patch
'@powersync/service-module-postgres': patch
'@powersync/service-module-mongodb-storage': patch
'@powersync/service-module-postgres-storage': patch
---

Fix clients seeing part of a large Postgres transaction, when older transactions are replicated again after a restart.
