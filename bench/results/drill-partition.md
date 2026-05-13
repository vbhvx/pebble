# Partition drill

A 3-node cluster (N=3, R=W=2, atomic mode, fsync sync, 300 ms replica timeout) with a fault proxy on
each node-to-node link. 2 clients are pinned to each node. At 2 s the proxies between n1 and
{n2, n3} start holding all traffic (a black hole: connections stay open, nothing is delivered); at
7 s they deliver what they held and pass traffic again. Clients reach their own node directly.

Operations by the time they started (ok / failed, per side):

| Window | Network | Through n1 (minority) | Through n2, n3 (majority) |
|---|---:|---:|---:|
| 0-0.5 s | healthy | 107 ok / 0 failed | 219 ok / 0 failed |
| 0.5-1 s | healthy | 94 ok / 0 failed | 195 ok / 0 failed |
| 1-1.5 s | healthy | 83 ok / 0 failed | 157 ok / 0 failed |
| 1.5-2 s | healthy | 107 ok / 2 failed | 206 ok / 0 failed |
| 2-2.5 s | partitioned | 0 ok / 2 failed | 215 ok / 0 failed |
| 2.5-3 s | partitioned | 0 ok / 4 failed | 209 ok / 0 failed |
| 3-3.5 s | partitioned | 0 ok / 22 failed | 172 ok / 0 failed |
| 3.5-4 s | partitioned | 0 ok / 47 failed | 154 ok / 0 failed |
| 4-4.5 s | partitioned | 0 ok / 48 failed | 183 ok / 0 failed |
| 4.5-5 s | partitioned | 0 ok / 48 failed | 177 ok / 0 failed |
| 5-5.5 s | partitioned | 0 ok / 48 failed | 160 ok / 0 failed |
| 5.5-6 s | partitioned | 0 ok / 48 failed | 193 ok / 0 failed |
| 6-6.5 s | partitioned | 0 ok / 48 failed | 163 ok / 0 failed |
| 6.5-7 s | partitioned | 0 ok / 48 failed | 159 ok / 0 failed |
| 7-7.5 s | healed | 87 ok / 0 failed | 187 ok / 0 failed |
| 7.5-8 s | healed | 102 ok / 0 failed | 196 ok / 0 failed |
| 8-8.5 s | healed | 109 ok / 0 failed | 189 ok / 0 failed |
| 8.5-9 s | healed | 96 ok / 0 failed | 178 ok / 0 failed |
| 9-9.5 s | healed | 108 ok / 0 failed | 205 ok / 0 failed |
| 9.5-10 s | healed | 103 ok / 0 failed | 207 ok / 0 failed |

- History: 5,085 operations, 182 writes with unknown outcome, checked per key: **linearizable** (10 keys, 15 ms).
- Errors by code: {"UNAVAILABLE":365}.
- Convergence: the workload ran on for 3 s after the heal; 4 ms after it stopped, all three nodes' digests were equal.

The minority side fails fast once n1's failure detector marks n2 and n3 down (1 s without an answer);
before that its requests wait for the 300 ms replica timeout. The majority side never loses a quorum.

Machine: {"cpu":"Apple M5","cores":10,"memGB":16,"os":"Darwin 27.0.0","node":"v26.12.1","loadavg":[3.18,5.45,6.38],"date":"2026-12-16T05:05:08.953Z"}
