---
'@powersync/service-module-mongodb': patch
---

Bound prefiltered MongoDB snapshot queries by the highest matching `_id`. When MongoDB reads a filtered collection through the `_id` index, the final page no longer scans the rest of the collection after the last match, which could time out. This does not change which index MongoDB chooses. If the upper-bound lookup times out, the snapshot continues without the bound.
