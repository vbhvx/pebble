# Crash drill

5 rounds per row. Eight writers put unique keys through the node that is killed (so it is the
coordinator and a replica of every key) and record each acknowledgement; SIGKILL lands 300-1200 ms in.
Kill rounds use a 256 KiB memtable so kills also land mid-flush; power-cut rounds use the default 4 MiB,
because every flush fsyncs and frequent flushes would shrink the loss window the drill is measuring.
"Power cut" also truncates the active WAL segment to the last offset the node had fsynced (recorded by
`--debug-sync-marker`), which is what losing the OS page cache does. Every acknowledged key is then read back.

| Scenario | fsync | Rounds | Writes acknowledged | Acknowledged writes lost | Wrong values | Torn tail cut and reported | Loss window (oldest lost write, acked before the kill) |
|---|---:|---:|---:|---:|---:|---:|---:|
| kill -9 | sync | 5 | 3,562 | 0 | 0 | - | - |
| kill -9 + torn WAL tail | sync | 5 | 4,436 | 0 | 0 | 5/5 | - |
| kill -9 + power cut (WAL cut to last fsync) | sync | 5 | 2,280 | 0 | 0 | - | - |
| kill -9 + power cut (WAL cut to last fsync) | periodic | 5 | 192,371 | 6,422 | 0 | - | 58 ms |
| kill -9 of the coordinator, 3 nodes R=W=2 | sync | 5 | 1,741 | 0 | 0 | - | - |

Machine: {"cpu":"Apple M5","cores":10,"memGB":16,"os":"Darwin 27.0.0","node":"v26.12.1","loadavg":[4.72,7.51,7.01],"date":"2026-12-16T04:58:14.168Z"}
