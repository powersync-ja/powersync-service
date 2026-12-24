---
'@powersync/service-image': patch
'@powersync/service-sync-rules': patch
---

Fix a bug where Sync Streams filtering a source table column with two columns from a join and a value extracted from request data can sync buckets a user should not have access to ([GHSA-p587-8wpc-h8pp](https://github.com/powersync-ja/powersync-service/security/advisories/GHSA-p587-8wpc-h8pp)).
