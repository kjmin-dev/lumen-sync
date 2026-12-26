---
'@lumen-sync/edge': patch
---

`EdgeSyncCoordinator.pull` works over RPC from other Workers. It failed with a `DataCloneError` as soon as a page held a row.
