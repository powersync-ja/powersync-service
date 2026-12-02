---
'@powersync/service-sync-rules': patch
---

Fix client-side schema generation failing for Sync Streams that select a column using `->`, `->>` or `SUBSTRING(x FROM a FOR b)`, and support `SUBSTRING(x FROM a FOR b)` in the JavaScript expression engine.
