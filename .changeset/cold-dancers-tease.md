---
'@powersync/service-core': patch
'@powersync/service-core-benchmarks': patch
'@powersync/service-core-tests': patch
'@powersync/service-module-mongodb': patch
'@powersync/service-module-mongodb-storage': patch
'@powersync/service-module-postgres-storage': patch
---

Restructure http response batching, which can reduce the number of individual HTTP 2 frames.
