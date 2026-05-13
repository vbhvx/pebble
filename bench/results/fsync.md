# fsync cost

Each process appends 150 bytes and calls `fdatasync` 300 times in a row (Node's fdatasync on macOS
waits for the drive to flush its cache, which durability needs).

| Processes syncing at once | ms per append + fdatasync |
|---|---:|
| 1 | 3.73 |
| 2 | 7.29 |
| 3 | 10.89 |

Three local nodes share one SSD, so their fsyncs queue behind each other. A put under `fsync: sync`
waits for W=2 replicas to fsync, which on this machine means waiting in that queue; on three real
machines each replica would sync its own disk in parallel.

Machine: {"cpu":"Apple M5","cores":10,"memGB":16,"os":"Darwin 27.0.0","node":"v26.12.1","loadavg":[5.28,10.09,7.53],"date":"2026-12-16T04:54:35.650Z"}
