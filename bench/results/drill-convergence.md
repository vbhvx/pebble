# Convergence drill

A 3-node cluster (N=3, R=W=2, fsync sync). Eight writers keep writing (fresh keys) through n1 and n2
while n3 is killed with SIGKILL for the given time, then restarted. "Converged" is the moment all
three nodes' digests (an order-independent hash of every key and version they store) are equal.

| Mechanism | n3 down for | Writes acknowledged while down | Write errors | Hints stored on n1+n2 | n3 restart ms | Converged | Records on n3 after |
|---|---:|---:|---:|---:|---:|---:|---:|
| hints | 1 s | 331 | 0 | 339 | 156 | 55 ms after start | 571 |
| hints | 5 s | 1,744 | 0 | 1,756 | 155 | 116 ms after start | 1,965 |
| hints | 15 s | 5,590 | 0 | 5,600 | 155 | 182 ms after start | 5,816 |
| no hints, then one repair pass | 5 s | 2,608 | 0 | 0 | 156 | repair took 71 ms | 2,825 |

With hints, n1 and n2 replay them as soon as their failure detector sees n3 answer again (pings
every 250 ms). Without hints, nothing reaches n3 until it is read (read repair) or repaired; the
last row runs `repairAll` (each node compares 256 bucket digests with each peer and exchanges only
differing buckets).

Machine: {"cpu":"Apple M5","cores":10,"memGB":16,"os":"Darwin 27.0.0","node":"v26.12.1","loadavg":[2.92,3.62,5.14],"date":"2026-12-16T05:11:52.556Z"}
