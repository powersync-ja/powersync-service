---
'@powersync/service-module-mongodb': patch
---

Stop paging a bounded MongoDB snapshot query once it reaches the upper bound, instead of running one more query that returns nothing. Filtered snapshots that use an upper bound on the highest matching `_id` now finish their range after the page containing that document.
