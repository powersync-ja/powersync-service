---
'@powersync/service-core': patch
'@powersync/service-core-tests': patch
'@powersync/service-image': patch
---

Fix clients getting stuck in the middle of a checkpoint when compaction merges newer operations into a bucket during the download.
