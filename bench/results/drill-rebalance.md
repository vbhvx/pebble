# Rebalance drill

A 3-node cluster (N=3, R=W=2, 64 vnodes per node) is loaded with 20,000 keys, then grows to 4 and to 5
nodes with `addNode` (phases: check, prepare, stream, reads, commit, cleanup). During each change, 2
clients per existing node run a recorded atomic-mode workload (half gets, half puts/deletes) on 10
other keys, which is checked for linearizability afterwards.

"Predicted" is the number of loaded keys whose preference list gains the new node, computed from the
ring alone. Each old replica of such a key streams it (they hold the same keys, so each sends about
the same number; writes landing during the change add a few). "Misplaced" counts loaded keys missing
from a node that should hold them, or held by one that should not, after cleanup.

| Change | Keys predicted to move | Share | Records streamed to the new node, per sender | Streamed anywhere else | Dropped by cleanup | Misplaced | Unreadable | Workload during the change | History | Phase ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 -> 4 | 13,877 | 69.4% | n2 13882, n1 13882, n3 13882 | none | n2 5109, n3 4847, n1 3926 | 0 | 0 | 182210 ops, 0 errors | linearizable | check 1, prepare 27, stream 85, reads 21, commit 23, cleanup 148 |
| 4 -> 5 | 12,702 | 63.5% | n3 9229, n4 8578, n2 9916, n1 10416 | none | n3 3343, n2 3396, n1 2508, n4 3466 | 0 | 0 | 178869 ops, 0 errors | linearizable | check 1, prepare 47, stream 86, reads 27, commit 39, cleanup 197 |

Machine: {"cpu":"Apple M5","cores":10,"memGB":16,"os":"Darwin 27.0.0","node":"v26.12.1","loadavg":[4.99,5.32,6.2],"date":"2026-12-16T05:07:06.370Z"}
