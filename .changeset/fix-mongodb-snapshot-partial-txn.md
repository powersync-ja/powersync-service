---
'@powersync/service-module-mongodb': patch
---

Flush snapshot batches without calling `commit()` in `MongoSnapshotter.replicateTable` so deploying a new sync config cannot publish a partial source transaction to an already-active sync config.
