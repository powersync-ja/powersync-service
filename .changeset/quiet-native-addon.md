---
'@powersync/service-core': patch
---

Warn on failure to load the optional Rust addon and continue service initialization without it. Features that explicitly require Rust evaluation still fail if the addon is unavailable.
