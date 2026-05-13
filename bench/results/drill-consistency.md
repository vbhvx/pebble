# Consistency drill

Each row: a fresh 3-node cluster (N=3) with a fault proxy on every node-to-node link, 6 clients (2
pinned to each node, so every node coordinates), 10 keys, 12 s, half gets and half
puts/deletes of unique values. Every operation's invoke and completion time is recorded on one
clock. Puts that fail are "unknown outcome" (they may have reached some replicas), failed gets are
dropped (they observed nothing). The history is checked per key with the Wing-Gong-Lowe search
(`src/check/linearizability.ts`). Default R=W=2 unless stated.

| Scenario | Faults | Ops | Completed | Writes with unknown outcome | Failed gets | Keys with a violation | Verdict | Check ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| atomic, no faults | none | 331,875 | 331,875 | 0 | 0 | 0 of 10 | linearizable | 2,589 |
| atomic, kill -9 and restart | kill -9 one node every 2 s | 303,287 | 302,797 | 238 | 252 | 0 of 10 | linearizable | 2,123 |
| atomic, partitions | isolate one node for 2 s, rotating | 304,629 | 304,189 | 213 | 227 | 0 of 10 | linearizable | 2,166 |
| atomic, partitions + clock skew | partitions; n2 +2 s, n3 -3 s | 273,244 | 272,862 | 189 | 193 | 0 of 10 | linearizable | 1,791 |
| fast R=W=2, no faults | none | 321,566 | 321,566 | 0 | 0 | 0 of 10 | linearizable | 2,621 |
| fast R=W=2, clock skew | n2 +2 s, n3 -3 s | 374,291 | 374,291 | 0 | 0 | 4 of 10 | NOT linearizable | 2,388 |
| fast R=W=1, partitions | isolate one node for 2 s, rotating | 567,695 | 567,695 | 0 | 0 | 10 of 10 | NOT linearizable | 234 |

Atomic mode is expected to be linearizable in every row. Fast mode is the negative control: it shows
the checker can fail on this workload, and what quorums alone (without ABD's read-before-write and
read write-back) do not guarantee.

Example violation (fast R=W=2, clock skew, key `d:1`), the operations around the point where no ordering works:

```json
[
 {
  "id": 615,
  "client": 4,
  "key": "d:1",
  "kind": "del",
  "value": null,
  "invoke": 31.720541999995476,
  "complete": 32.01075000000128,
  "status": "ok",
  "node": "n3"
 },
 {
  "id": 616,
  "client": 1,
  "key": "d:1",
  "kind": "get",
  "value": "c2-36",
  "invoke": 31.751083999988623,
  "complete": 32.019916999997804,
  "status": "ok",
  "node": "n1"
 },
 {
  "id": 617,
  "client": 5,
  "key": "d:1",
  "kind": "put",
  "value": "c5-53",
  "invoke": 31.815791999993962,
  "complete": 32.05412499999511,
  "status": "ok",
  "node": "n3"
 }
]
```

Machine: {"cpu":"Apple M5","cores":10,"memGB":16,"os":"Darwin 27.0.0","node":"v26.12.1","loadavg":[4.4,5.23,6.18],"date":"2026-12-16T05:06:50.447Z"}
