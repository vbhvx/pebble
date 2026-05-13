# Throughput and latency

All processes on one machine: Apple M5, 10 cores, 16 GB, Darwin 27.0.0, Node v26.12.1; load average
at start 6 / 4.49 / 5.21 (the machine was shared with other work). Each setting runs a fresh
cluster of real `pebble-node` processes over loopback TCP, with data in fresh /tmp directories. The
load generator (`src/bench/loadgen.ts`) runs closed-loop clients (each sends one request and waits for
the reply) in 4 worker threads; client i talks to node i mod N, so every node coordinates. Values are
100 bytes; gets read 10,000 preloaded keys, puts write fresh keys. 3 s measured per row after 0.5 s
of warm-up; every latency is kept, so percentiles are exact. One run per row.

| Setting | fsync | Op | Clients | ops/s | p50 ms | p99 ms | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 node, N=1 | sync | put | 1 | 249 | 3.993 | 6.022 | 0 |
| 1 node, N=1 | sync | put | 8 | 1,007 | 7.985 | 8.498 | 0 |
| 1 node, N=1 | sync | put | 32 | 4,139 | 7.941 | 8.571 | 0 |
| 1 node, N=1 | sync | put | 128 | 16,704 | 7.22 | 28.477 | 0 |
| 1 node, N=1 | sync | get | 1 | 38,668 | 0.025 | 0.047 | 0 |
| 1 node, N=1 | sync | get | 8 | 131,881 | 0.06 | 0.128 | 0 |
| 1 node, N=1 | sync | get | 32 | 136,197 | 0.213 | 0.458 | 0 |
| 1 node, N=1 | sync | get | 128 | 124,031 | 0.956 | 2.227 | 0 |
| N=3, R=W=1, fast | sync | put | 1 | 108 | 8.087 | 15.469 | 0 |
| N=3, R=W=1, fast | sync | put | 8 | 523 | 15.334 | 23.508 | 0 |
| N=3, R=W=1, fast | sync | put | 32 | 1,955 | 15.69 | 25.022 | 0 |
| N=3, R=W=1, fast | sync | put | 128 | 7,543 | 15.808 | 85.54 | 0 |
| N=3, R=W=1, fast | sync | get | 1 | 16,981 | 0.049 | 0.15 | 0 |
| N=3, R=W=1, fast | sync | get | 8 | 70,110 | 0.101 | 0.422 | 0 |
| N=3, R=W=1, fast | sync | get | 32 | 77,354 | 0.349 | 1.429 | 0 |
| N=3, R=W=1, fast | sync | get | 128 | 78,672 | 1.508 | 3.736 | 0 |
| N=3, R=W=2, fast | sync | put | 1 | 125 | 7.204 | 13.813 | 0 |
| N=3, R=W=2, fast | sync | put | 8 | 508 | 15.034 | 29.232 | 0 |
| N=3, R=W=2, fast | sync | put | 32 | 1,797 | 16.341 | 49.302 | 0 |
| N=3, R=W=2, fast | sync | put | 128 | 7,409 | 16.491 | 77.228 | 0 |
| N=3, R=W=2, fast | sync | get | 1 | 16,601 | 0.057 | 0.12 | 0 |
| N=3, R=W=2, fast | sync | get | 8 | 47,337 | 0.146 | 0.417 | 0 |
| N=3, R=W=2, fast | sync | get | 32 | 72,596 | 0.393 | 1.277 | 0 |
| N=3, R=W=2, fast | sync | get | 128 | 77,186 | 1.523 | 4.026 | 0 |
| N=3, R=W=2, atomic (default) | sync | put | 1 | 109 | 9.315 | 13.337 | 0 |
| N=3, R=W=2, atomic (default) | sync | put | 8 | 420 | 18.965 | 29.787 | 0 |
| N=3, R=W=2, atomic (default) | sync | put | 32 | 1,912 | 16.54 | 24.573 | 0 |
| N=3, R=W=2, atomic (default) | sync | put | 128 | 7,578 | 16.747 | 57.559 | 0 |
| N=3, R=W=2, atomic (default) | sync | get | 1 | 14,237 | 0.061 | 0.188 | 0 |
| N=3, R=W=2, atomic (default) | sync | get | 8 | 52,829 | 0.133 | 0.39 | 0 |
| N=3, R=W=2, atomic (default) | sync | get | 32 | 68,196 | 0.399 | 1.52 | 0 |
| N=3, R=W=2, atomic (default) | sync | get | 128 | 74,398 | 1.56 | 4.38 | 0 |
| N=3, R=W=2, atomic, fsync periodic | periodic | put | 1 | 9,445 | 0.09 | 0.194 | 0 |
| N=3, R=W=2, atomic, fsync periodic | periodic | put | 8 | 26,422 | 0.21 | 0.963 | 0 |
| N=3, R=W=2, atomic, fsync periodic | periodic | put | 32 | 31,000 | 0.661 | 4.938 | 0 |
| N=3, R=W=2, atomic, fsync periodic | periodic | put | 128 | 28,862 | 3.381 | 28.26 | 0 |
| N=3, R=W=2, atomic, fsync periodic | periodic | get | 1 | 13,232 | 0.064 | 0.205 | 0 |
| N=3, R=W=2, atomic, fsync periodic | periodic | get | 8 | 40,405 | 0.181 | 0.444 | 0 |
| N=3, R=W=2, atomic, fsync periodic | periodic | get | 32 | 57,110 | 0.449 | 1.937 | 0 |
| N=3, R=W=2, atomic, fsync periodic | periodic | get | 128 | 61,928 | 1.766 | 6.392 | 0 |

Machine: {"cpu":"Apple M5","cores":10,"memGB":16,"os":"Darwin 27.0.0","node":"v26.12.1","loadavg":[6,4.49,5.21],"date":"2026-12-16T05:14:34.079Z"}
