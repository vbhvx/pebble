# Pebble

**A distributed key-value store written from scratch in TypeScript:** an LSM storage engine on every
node (write-ahead log, SSTables, compaction), consistent-hash partitioning with virtual nodes,
N=3 leaderless quorum replication with read repair and hinted handoff, add-node rebalancing, a
client library and CLI, and a linearizability checker that tests the consistency it claims.
Zero runtime dependencies.

> **Status: learning project, module 27 of programme P7 (Systems from scratch).** Every node binds to
> 127.0.0.1 on ports 6500 to 6599, there is no auth or TLS, and it is not for production data. Every
> guarantee below names the test or drill that tries to break it; anything without one is under
> [Known limits](#known-limits).
>
> **Inspiration:** Amazon's Dynamo paper (leaderless quorums, hinted handoff, read repair, consistent
> hashing with virtual nodes), Apache Cassandra (strict quorums, hints that do not count), the ABD
> register protocol (atomic reads and writes over quorums) and LevelDB/RocksDB (the LSM layout). Pebble
> shares no code with any of them and is not affiliated with them. It follows [25 Blink](https://github.com/vbhvx/blink),
> the single-node cache that came before it in the programme.

The question it answers: *what does a distributed store actually guarantee when machines die and
networks split, and how do you check it?* "Eventually consistent" is not an answer. Each mechanism here
(group commit, quorum intersection, read repair, hints, joint-quorum rebalancing) exists to keep one
invariant true, and each invariant has a test or a drill. The [blueprint](docs/BLUEPRINT.md) (stages
1 to 9, written before any code) holds the design; [What I got wrong](#what-i-got-wrong) is the log of
where it did not survive contact, and the P7 rule is that it is written first, so read it before the
results.

## Quick start

Requirements: Node 23.6 or later (it runs TypeScript directly; tested on Node 26.12). No build step.

```bash
npm install                      # dev only: typescript and @types/node
npm run demo                     # 3 nodes on 6501-6503, fsync on, 1,000 sample keys, data in /tmp
node bin/pebble.ts status        # every node: health, storage, hints, latency
node bin/pebble.ts put user:7 Ada
node bin/pebble.ts locate user:7 # token and preference list
node bin/pebble.ts inspect user:7 # the version each replica holds
node bin/pebble-dashboard.ts     # http://127.0.0.1:6590 : landing, docs, benchmarks, live dashboard
node bin/pebble-cluster.ts stop --dir /tmp/pebble-demo-XXXX --clean   # the demo prints the exact line
```

A real session, copied from a run (n3 was killed with `kill -9` after the third command):

```text
$ pebble put user:7 Ada
OK (version 1840535654411264@n1)
$ pebble locate user:7
token 3716204404 (0xdd80c774)
preference list: n2 -> n1 -> n3
$ pebble inspect user:7
REPLICA  VALUE  VERSION
n2       "Ada"  1840535654411264@n1
n1       "Ada"  1840535654411264@n1
n3       "Ada"  1840535654411264@n1
$ pebble put user:7 Grace
OK (version 1840535656419328@n1)
$ pebble put user:7 Hopper --w 3
error (UNAVAILABLE): quorum not reached: needed 3 of [n2,n1,n3]; ok []; n3: UNAVAILABLE n3 is down
```

| Command | What it does |
|---|---|
| `npm test` | all 56 tests (storage model and crash properties, ring, framing fuzz, quorums over real processes, hints, kill -9, partitions, rebalancing, the checker) in about 40 s |
| `npm run typecheck` | `tsc --noEmit`, strict |
| `npm run drill:crash` | kill -9, torn WAL tail, simulated power cut; writes `bench/results/drill-crash.*` |
| `npm run drill:convergence` | a node down for 1, 5, 15 s, with and without hints |
| `npm run drill:partition` | a network partition by fault proxies, availability per half second |
| `npm run drill:consistency` | recorded histories under kills, partitions and clock skew, checked for linearizability |
| `npm run drill:rebalance` | 3 to 4 to 5 nodes under load |
| `npm run bench` | get and put throughput and latency matrix; `node bench/fsync.ts` for the fsync cost |
| `npm run web` | builds the site from README and results, serves it and the live dashboard on :6590 |
| `node bin/pebble-bench.ts -h 127.0.0.1:6501 -c 32 -d 5 -t put,get` | the load generator against any running cluster |
| `node bin/pebble.ts check <data-dir> [--fix]` | offline check of manifest, tables and WAL; cuts a torn tail with `--fix` |

## What is in the box

| Part | Where | Notes |
|---|---|---|
| Storage engine | `src/storage/` | CRC-framed WAL with group commit, memtable, SSTables with block CRCs, index and bloom filter, atomic manifest, compaction in a worker thread. |
| Ring | `src/ring/` | murmur3, virtual nodes, preference lists, ring diffs. Pure code: the dashboard runs this same file in the browser. |
| Node | `src/node/` | Coordinator (quorums, hybrid logical clock versions, atomic and fast modes, read repair), replica handlers, hints, failure detector, add-node phases, repair. |
| Net | `src/net/` | Length-prefixed JSON frames with a size cap, multiplexed RPC client and server. |
| Client and CLI | `src/client/`, `bin/` | `pebble`, `pebble-node`, `pebble-cluster`, `pebble-bench`, `pebble-dashboard`. |
| Checker | `src/check/` | Wing-Gong-Lowe per-key linearizability search, cross-checked against brute force. |
| Test kit | `src/testkit/` | Local cluster harness, fault proxies for partitions, history recorder, crash rounds. |
| Site | `web/`, `scripts/build-web.ts` | Landing, docs and benchmarks pages generated from this README and `bench/results/`; the live dashboard. |

## Why TypeScript on Node

The brief allowed Go, Rust or TypeScript on Node. Only Node was installed (`go` and `cargo` were not
found) and installing a toolchain system-wide was against the rules, which made the choice. It was a
workable one, not just a fallback:

- **A node is mostly waiting on sockets and fsync,** which is what an event loop is for, and one data
  thread per node makes every replica operation atomic without locks. The only other thread is the
  compaction worker, which reads immutable files and writes a new one.
- **Group commit falls out of the loop:** while one `fdatasync` is in flight, new records gather and are
  written and synced together.
- **The costs are real and measured, not hidden:** GC pauses, JSON framing, and one core per node. On
  this machine a single node serves about 136,000 gets/s and, with every put fsynced, about 4,100
  puts/s at 32 clients. A Go or Rust node would be faster and would not change a single invariant here.

## Design decisions and the alternatives I rejected

| Decision | Chosen | Rejected, and why |
|---|---|---|
| Storage | LSM tree (WAL, memtable, SSTables, compaction) | Bitcask (keeps every key in memory, no ordered scan, which rebalancing and repair need); B-tree (page cache and torn-page handling are a project on their own). |
| Version resolution | At read time: a write never reads, a read takes the highest version it finds | Read-before-write in the engine (a random read per write). Read-time resolution makes WAL replay, hints, repair and streaming idempotent for free (INV-10). |
| Partitioning | Consistent hashing, 64 virtual nodes per node | Hash mod N (adding a node moves almost every key); range partitioning (needs split and merge logic and a metadata service, with no range queries to justify it). |
| Replication | Leaderless quorums, N=3, R=W=2 by default | A Raft or Paxos group per partition: linearizable through a log, but elections, log matching and snapshots are module 72's subject. |
| Consistency | Atomic mode = ABD on top of the quorums; fast mode = plain quorums, labelled | Claiming quorums alone are linearizable (they are not, see below). |
| Versions | (hybrid logical clock timestamp, node id) | Vector clocks with siblings: push conflict resolution onto every client, and the checker would need another model. |
| Quorum type | Strict: hints never count toward W | Sloppy quorums: higher write availability, but a successful write can be invisible to a later quorum read. |
| Repair | Bucket digests (256 token buckets), run on demand | Merkle trees: they only save comparison traffic, which does not matter at this scale. |
| Membership | Admin-driven add-node in joint-quorum phases | Switching every node at once (old write quorum and new read quorum need not intersect, which loses acknowledged writes); gossip (more moving parts than a static ring needs). |
| Durability | Group commit with an async `fdatasync` pipeline; ack only after fsync | One fsync per write (about 4 ms each on this Mac); acking before fsync (breaks INV-1). |
| Compaction | Worker thread; flush stays on the main thread | Compacting inline (a full rewrite stalls the event loop; a test measures that it does not). |
| Wire format | Binary length prefix, JSON body | A hand-rolled binary codec: faster, but harder to debug. The cost shows in the benchmarks. |

## How it works

**A put, in atomic mode.** The coordinator (any node) computes the key's preference list from the ring,
reads the version from a read quorum (R), picks a timestamp strictly above everything it saw, then
writes the record to all N replicas and answers when W of them have fsynced it. A replica that is down
or times out is skipped and the coordinator keeps a hint for it. Fewer than W acks is `UNAVAILABLE`,
and the write's outcome is then unknown: it may have reached some replicas.

**A get, in atomic mode.** The coordinator reads from the replicas and waits for R replies, takes the
highest version, and if fewer than W replicas already hold it, writes it back to a write quorum before
answering. Stale or late replicas are repaired in the background (read repair). Fast mode skips both
extra steps.

**On a node.** `engine.apply` appends to the WAL; when the group's fsync finishes the record enters the
memtable, and only then is it acknowledged and readable (INV-1). At 4 MiB the memtable is flushed to an
SSTable (data blocks with a CRC each, a sparse index, a bloom filter, a footer) and the manifest is
swapped atomically, which is the commit point (INV-5). With four tables a worker thread merges them.

**Recovery.** The manifest names the live tables; anything else in the directory is deleted on start.
The WAL is replayed as a prefix: a short or CRC-failing *final* record is a torn tail and is cut and
logged; damage followed by any valid record refuses to start and prints the offset (INV-2).

**Failure detection, hints, repair.** Each node pings its peers every 250 ms; a peer is down after 1 s
without an answer or on a refused connection. Writes for a down peer become hints in a per-target log
and are replayed in batches of 500 when it answers again. `pebble admin repair` compares 256 bucket
digests per peer pair and exchanges only the buckets that differ.

**Rebalancing.** Adding a node is five phases, each acknowledged by every node before the next:
prepare (writes need W on the old list *and* W on the new list), stream (every holder pushes the keys
that gain the new node), reads (reads move to the new lists), commit, cleanup (a compaction drops the
keys a node no longer replicates). A change is refused while any node is down.

## The consistency model it claims, and how that is checked

- **Atomic mode (the default) is linearizable per key** when R + W > N, the ring is static, and a
  write that returned an error is treated as "may or may not have happened". This holds with nodes
  killed and restarted, with a partitioned node, and with clock skew of seconds between nodes.
- **During a rebalance** the same guarantee is measured to hold (joint quorums), but the argument that
  it must is weaker than for a static ring; see the limits.
- **Fast mode is not linearizable and says so.** It is plain quorums: no read-before-write, no read
  write-back. With R=W=1 it is eventually consistent; with R=W=2 it still can return a value that a
  later read does not (a read overlapping a write that reached only one replica), and writes ordered by
  skewed coordinator clocks can lose to older ones.
- **No claim across keys.** There are no transactions and no multi-key operations.
- **After faults heal and hints drain (or one repair runs) all replicas hold the same version** of every
  key (INV-12). Deletes are tombstones kept for 24 h so a replica that missed one cannot resurrect it.

*How it is checked.* The workload drives six clients, two pinned to each node (so every node
coordinates), over a few keys. Every operation's invoke and completion times are recorded on one clock;
failed gets observed nothing and are dropped; failed puts and deletes are recorded as "unknown outcome"
(they may take effect at any point after their start, or never). `src/check/linearizability.ts` is a
per-key Wing-Gong-Lowe search with memoised states and is itself tested against a brute-force checker on
3,000 random small histories, so it can fail for the right reasons. The negative control is mandatory:
fast mode under clock skew and with R=W=1 under partitions must be caught, and is.

| Scenario (12 s, 10 keys, 6 clients) | Operations | Writes with unknown outcome | Keys with a violation | Verdict |
|---|---:|---:|---:|---|
| atomic, no faults | 331,875 | 0 | 0 of 10 | linearizable |
| atomic, kill -9 and restart a node every 2 s | 303,287 | 238 | 0 of 10 | linearizable |
| atomic, partitions (one node isolated for 2 s, rotating) | 304,629 | 213 | 0 of 10 | linearizable |
| atomic, partitions plus clock skew (n2 +2 s, n3 -3 s) | 273,244 | 189 | 0 of 10 | linearizable |
| fast R=W=2, no faults | 321,566 | 0 | 0 of 10 | linearizable in this run (see below) |
| fast R=W=2, clock skew | 374,291 | 0 | 4 of 10 | NOT linearizable |
| fast R=W=1, partitions | 567,695 | 0 | 10 of 10 | NOT linearizable |

The fast R=W=2 row without faults found violations on 4 of 10 keys in the run I inherited and none in
this one: a random schedule may or may not hit the interleaving, which is why it is not used as the
negative control (mistake 9). `npm test` runs the atomic kill and skew case and the R=W=1 partition
negative control, in 5 to 9 s each. `bench/results/drill-consistency.md` holds a printed violation
witness.

## Invariants and the tests that prove them

Run with `npm test`; "drill" means the recorded run under `npm run drill:*`, whose results are below.

| Invariant | What it says | Proven by |
|---|---|---|
| INV-1 Ack implies durable | A replica acks after its WAL record is fsynced, and the record is readable only after that | `wal.test.ts` "a record is not visible until its WAL write is durable"; `crash.test.ts` (kill -9 and simulated power loss lose no acknowledged write); drill:crash |
| INV-2 Recovery replays a prefix | A torn final record is cut; damage before a valid record refuses to start | `wal.test.ts` (cut at every byte of the last record, flip every byte, damage before the end); `crash.test.ts` torn tail; `cli.test.ts` `pebble check` and `--fix` |
| INV-3 Engine equals the model | get and scan equal a last-writer-wins model across put, delete, flush, compaction, reopen and crash reopen | `storage.property.test.ts` (40 seeds x 400 ops inline, 5 seeds x 300 with the worker) |
| INV-4 Compaction preserves visible state | Same answers before and after; tombstones dropped only by a full compaction past grace; cleanup drops only unowned keys | `compaction.test.ts` (full compaction, tombstone grace, cleanup filter, event loop stays responsive) |
| INV-5 The manifest is the commit point | A crash at any step of a flush or compaction recovers the same data; orphans are deleted | `compaction.test.ts` (crash before the swap, crash after the swap before inputs are deleted) |
| INV-6 Checksums are always checked | A bad WAL record or SSTable block, index or footer is an error, never data | `wal.test.ts`; `sstable.test.ts` (flipped data byte reported, damaged footer, index or bloom refuses to open) |
| INV-7 Placement is a pure function of the ring | Same key and config give the same N distinct nodes everywhere | `ring.test.ts` (deterministic across instances and node order; murmur3 reference vectors); the dashboard computes the list in the browser from `src/ring/ring.ts` and shows it beside the cluster's own answer |
| INV-8 Minimal movement | Adding a node only inserts it into preference lists; keys move only to it | `ring.test.ts` (100,000 keys; 3 to 4 nodes moves 75% of lists, a quarter of stored replicas) |
| INV-9 No loss across a rebalance | Acknowledged writes stay readable; after cleanup each key is only on its new list | `rebalance.test.ts` (exact movement and placement under load; refused while a node is down); drill:rebalance |
| INV-10 Versions only go up | LWW merge is commutative, associative, idempotent, so replays and duplicates change nothing | `versions.test.ts` (all 120 delivery orders, each record twice, a reopen mid-way); `storage.property.test.ts` (duplicate and late deliveries) |
| INV-11 Quorum honesty | OK only after W distinct replicas acked; hints and timeouts never count | `cluster.test.ts` (1 down serves, 2 down is UNAVAILABLE, W=3 needs all three); `partition.test.ts` (minority side only ever fails) |
| INV-12 Convergence | After heal and hint drain (or one repair) all replicas hold the same versions | `convergence.test.ts` (hinted handoff after 2,000 writes; read repair plus repair without hints; deletes and newer versions both ways); `hints.test.ts`; `partition.test.ts` (digests equal after heal); drill:convergence |
| INV-13 Atomic mode is linearizable | Every recorded history passes the checker, including kills, partitions, skewed clocks; fast mode must be caught | `consistency.test.ts` (kill -9 plus skew); `partition.test.ts` (partition, and the fast R=W=1 negative control); `linearizability.test.ts` (checker vs brute force); drill:consistency |
| INV-14 Bounded input | Oversized frames are refused before buffering; a malformed frame closes only its connection | `net.test.ts` (framing at every split, 1 GiB header, 300 mutated frames while other clients are served) |

Gaps, stated plainly: a full disk or failing `fsync` (the write must fail, never ack) has no test, and
INV-13 during a rebalance is covered by the rebalance drill's recorded history, not by `npm test`.

## Results

Every number below was measured on one machine: Apple M5, 10 cores, 16 GB, macOS (Darwin 27.0.0),
Node 26.12.1, with other work running on it (load average 3 to 6 at the start of each run). Three
nodes and the load generator share one SSD. Raw results and the exact setup are in `bench/results/`.

### Drills

**Crash drill** (`npm run drill:crash`, 5 rounds per row). Eight writers put unique keys through the
node that is killed; SIGKILL lands 300 to 1,200 ms in; every acknowledged key is then read back. The
power-cut rows also truncate the active WAL to the last offset the node had fsynced, which is what
losing the OS page cache does.

| Scenario | fsync | Acknowledged | Lost | Wrong values | Torn tail cut and reported |
|---|---|---:|---:|---:|---|
| kill -9 | sync | 3,562 | 0 | 0 | - |
| kill -9 + torn WAL tail | sync | 4,436 | 0 | 0 | 5 of 5 |
| kill -9 + power cut | sync | 2,280 | 0 | 0 | - |
| kill -9 + power cut | periodic (100 ms) | 192,371 | 6,422 | 0 | - (loss window up to 58 ms of acked writes in this run) |
| kill -9 of the coordinator, 3 nodes R=W=2 | sync | 1,741 | 0 | 0 | - |

`fsync: sync` loses nothing under any of the faults; `periodic` is honest about the loss window it
buys (the previous recorded run measured 104 ms; a 100 ms period plus the fsync itself predicts that
order). Mistake 2 explains why that number used to be too good.

**Torn WAL tail** is also covered byte by byte in `wal.test.ts`: cutting the final record at every
length, and flipping every byte of it, always recovers the earlier records.

**Convergence drill** (`npm run drill:convergence`): n3 is killed with SIGKILL while eight writers keep
going through n1 and n2, then restarted.

| Mechanism | n3 down | Writes acknowledged meanwhile | Write errors | Hints stored | Converged |
|---|---:|---:|---:|---:|---|
| hints | 1 s | 331 | 0 | 339 | 55 ms after n3 started |
| hints | 5 s | 1,744 | 0 | 1,756 | 116 ms |
| hints | 15 s | 5,590 | 0 | 5,600 | 182 ms |
| hints off, one repair pass | 5 s | 2,608 | 0 | 0 | repair took 71 ms |

Converged means all three nodes' order-independent digests of every key and version are equal. This
drill is the one that found mistakes 7 and 8; the table is from the run after both were fixed, and
the same row passed six times in a row under a temporary loop.

**Partition drill** (`npm run drill:partition`): fault proxies hold all traffic between n1 and
{n2, n3} from 2 s to 7 s (connections stay open, nothing is delivered). Through the minority node n1,
not one operation succeeded between 2 s and 7 s (all `UNAVAILABLE`, failing fast once n1's detector
marked the others down, after about 1 s); through n2 and n3 not one failed. In the first half second
after the heal n1 served again (87 ok, 0 failed). History: 5,085 operations, 182 writes with unknown outcome, linearizable on all 10 keys, and all
three digests equal 4 ms after the workload stopped. See `bench/results/drill-partition.md` for the
per-window table.

**Rebalance drill** (`npm run drill:rebalance`): 20,000 keys, 3 to 4 to 5 nodes, 2 recorded atomic
clients per existing node on other keys during each change.

| Change | Keys predicted to move | Streamed anywhere else | Misplaced after cleanup | Unreadable | Workload during the change | History |
|---|---:|---|---:|---:|---|---|
| 3 to 4 | 13,877 (69.4%) | none | 0 | 0 | 182,210 operations, 0 errors | linearizable |
| 4 to 5 | 12,702 (63.5%) | none | 0 | 0 | 178,869 operations, 0 errors | linearizable |

"Predicted" comes from the ring alone; each old replica streamed the same count (13,882 each for 3 to 4,
the extra few being writes that landed during the change). A change takes about 0.2 to 0.4 s end to
end on this data (phase times are in `bench/results/drill-rebalance.md`). 69% of keys gain a replica
because with N=3 and 3 nodes every node holds every key, and a fourth node enters the list of about
three in four; only a quarter of stored replicas actually move.

### Throughput and latency

`npm run bench`. Closed-loop clients (each sends one request and waits for the reply) from 4 worker
threads; client i talks to node i mod N, so every node coordinates. Values are 100 bytes; gets read
10,000 preloaded keys, puts write fresh keys. 3 s measured per row after 0.5 s of warm-up; every
latency is kept, so percentiles are exact. **One run per row**, so differences of 10 to 15% between
rows are inside the noise of a shared laptop. "fsync sync" means a put is acknowledged by each replica
only after `fdatasync`; the default mode is atomic.

**put**

| Setting | Clients | ops/s | p50 ms | p99 ms |
|---|---:|---:|---:|---:|
| 1 node, N=1 | 1 | 249 | 3.993 | 6.022 |
|  | 8 | 1,007 | 7.985 | 8.498 |
|  | 32 | 4,139 | 7.941 | 8.571 |
|  | 128 | 16,704 | 7.22 | 28.477 |
| N=3, R=W=1, fast | 1 | 108 | 8.087 | 15.469 |
|  | 8 | 523 | 15.334 | 23.508 |
|  | 32 | 1,955 | 15.69 | 25.022 |
|  | 128 | 7,543 | 15.808 | 85.54 |
| N=3, R=W=2, fast | 1 | 125 | 7.204 | 13.813 |
|  | 8 | 508 | 15.034 | 29.232 |
|  | 32 | 1,797 | 16.341 | 49.302 |
|  | 128 | 7,409 | 16.491 | 77.228 |
| N=3, R=W=2, atomic (default) | 1 | 109 | 9.315 | 13.337 |
|  | 8 | 420 | 18.965 | 29.787 |
|  | 32 | 1,912 | 16.54 | 24.573 |
|  | 128 | 7,578 | 16.747 | 57.559 |
| N=3, R=W=2, atomic, fsync periodic | 1 | 9,445 | 0.09 | 0.194 |
|  | 8 | 26,422 | 0.21 | 0.963 |
|  | 32 | 31,000 | 0.661 | 4.938 |
|  | 128 | 28,862 | 3.381 | 28.26 |

**get**

| Setting | Clients | ops/s | p50 ms | p99 ms |
|---|---:|---:|---:|---:|
| 1 node, N=1 | 1 | 38,668 | 0.025 | 0.047 |
|  | 8 | 131,881 | 0.06 | 0.128 |
|  | 32 | 136,197 | 0.213 | 0.458 |
|  | 128 | 124,031 | 0.956 | 2.227 |
| N=3, R=W=1, fast | 1 | 16,981 | 0.049 | 0.15 |
|  | 8 | 70,110 | 0.101 | 0.422 |
|  | 32 | 77,354 | 0.349 | 1.429 |
|  | 128 | 78,672 | 1.508 | 3.736 |
| N=3, R=W=2, fast | 1 | 16,601 | 0.057 | 0.12 |
|  | 8 | 47,337 | 0.146 | 0.417 |
|  | 32 | 72,596 | 0.393 | 1.277 |
|  | 128 | 77,186 | 1.523 | 4.026 |
| N=3, R=W=2, atomic (default) | 1 | 14,237 | 0.061 | 0.188 |
|  | 8 | 52,829 | 0.133 | 0.39 |
|  | 32 | 68,196 | 0.399 | 1.52 |
|  | 128 | 74,398 | 1.56 | 4.38 |
| N=3, R=W=2, atomic, fsync periodic | 1 | 13,232 | 0.064 | 0.205 |
|  | 8 | 40,405 | 0.181 | 0.444 |
|  | 32 | 57,110 | 0.449 | 1.937 |
|  | 128 | 61,928 | 1.766 | 6.392 |

How to read this:

- **Puts are fsync-bound.** One `append + fdatasync` takes 3.7 ms alone, 7.3 ms with two processes
  syncing at once and 10.9 ms with three (`bench/results/fsync.md`), because the three local nodes
  share one SSD and their syncs queue. That is why one node does 249 puts/s at one client (4 ms each)
  and three replicas need 7 to 9 ms. Group commit is what lets throughput climb to 4,139 (one node) and
  about 1,900 (three nodes, R=W=2) puts/s at 32 clients and over 7,000 at 128: concurrent writes share
  fsyncs. Three real machines would sync three disks in parallel and would not pay the queue.
- **The consistency price is small next to the fsync price here.** Atomic and fast puts at R=W=2 are
  within noise of each other (1,912 against 1,797 puts/s at 32 clients), because the extra version read
  costs a network hop on a loopback, not a disk sync. W=1 does not help much for the same reason.
- **Removing fsync** (`periodic`, a 100 ms sync) makes puts 16 times faster at 32 clients (31,000
  against 1,912 ops/s) and is exactly the durability trade the crash drill measured above.
- **Gets** are served from memory and the page cache: 74,000 to 79,000 gets/s at 128 clients with
  three nodes against 124,000 on one node (136,000 at its peak, 32 clients). Reading from two
  replicas and checking versions costs about 40% of the single-node rate with three nodes sharing
  the same cores.
- **The load generator and all three nodes share 10 cores.** These are not numbers for any other
  hardware, and not a comparison against another store.

## Known limits

- **Local and unauthenticated.** 127.0.0.1 only, no auth, no TLS; anyone on the host can read and
  write. The wire protocol has no version negotiation (all nodes run the same build).
- **A failed put may still land.** `UNAVAILABLE` means fewer than W replicas confirmed; the write may
  have reached one or two and become visible later (in the session above, the failed `--w 3` write to
  a cluster with n3 down could still show up in a read). The client never retries a put silently; the
  checker treats failed writes as "unknown outcome".
- **Disk full and fsync errors are untested.** The design fails the write (`INTERNAL`) instead of
  acknowledging it, but no test forces it.
- **Membership is static and admin-driven.** Add-node works (and is checked); there is no remove or
  replace, and a ring change is refused while any node is down. During the change the checker found no
  violation, but the argument for linearizability across epochs is less tight than for a static ring.
- **Clocks.** Atomic mode orders writes by version learned from a quorum read, so skew does not break
  it (tested at +2 s and -3 s). Fast mode orders by coordinator clock and can lose a later write to an
  earlier one under skew; that is the negative control.
- **Tombstones live 24 h.** A replica that is down longer than the grace period and then returns can
  resurrect a deleted key; run `admin repair` before that.
- **Per-key only.** No multi-key operations, no transactions, no client range scan, and the checker
  proves single-key linearizability only.
- **Scale.** Tests run 3 to 5 nodes on one machine with 20,000 to 10,000 keys; nothing here says how it
  behaves with millions of keys, many machines, a real network or a slow disk. JSON framing and one
  core per node set the throughput ceiling.
- **Benchmarks are one run per row** on a shared laptop with every process on one SSD.
- **The site's design pass.** The landing, docs and benchmark pages were built to the repository's
  standard and checked with screenshots, but not through a full automated design-gate run.

## What I got wrong

Written from the commit log and the code comments, in the order it happened. The first five are
from the build; six to nine are from the audit that finished the module.

1. **My torn-tail rule refused to start after an ordinary torn write.** I first decided "torn or
   corrupt?" by looking at what followed a bad frame: zero bytes or nothing meant torn (cut it),
   anything else meant corrupt (refuse). The flip-every-byte test of the final record found the hole
   at once: a damaged *length* field in the last record points somewhere random, so "the bytes after
   the frame" are the record's own payload, not zeros, and the store refused to start over a write
   that was never acknowledged. The rule now asks the question that matters: is there any valid,
   checksummed frame anywhere after the damage? If not, it is a torn tail and is cut; if so, real
   data follows and recovery refuses rather than skipping it.

2. **I repeated a Blink mistake: a drill that flattered the weaker fsync mode.** The first power-cut
   drill reported that `fsync: periodic` (one fsync every 100 ms) only ever lost writes acknowledged
   in the last 18 ms. That number was too good. The drill used a 256 KiB memtable so that kills would
   also land mid-flush, but a flush rotates the WAL and fsyncs it, so at 60,000 writes a second the
   drill was syncing every few milliseconds by accident. With the default 4 MiB memtable the window is
   104 ms, which is what a 100 ms period plus the fsync itself predicts. Blink's README has the same
   lesson (its rewrites fsynced and hid `everysec`'s real window); I had read it and still did it.
   Power-cut rows now use the default memtable, and the drill says why.
3. **A marker file torn by the very kill it was recording.** The power-cut simulation needs to know
   how far the WAL was fsynced when the process died, so the node rewrites a small marker after every
   fsync. The fourth round crashed the drill itself with "Unexpected end of JSON input": `kill -9`
   had landed between the truncate and the write of `writeFileSync`. Any file that must survive a
   crash at any instant has to be written whole and renamed into place; the marker now is, the same
   way the manifest and ring files already were.
4. **The second node I added could not join.** Adding n4 worked; adding n5 in the same drill failed
   with "cannot prepare epoch 3: this node is stable at epoch 1". The new node was started from the
   original `cluster.json`, and `prepare` required "my epoch + 1". My single add-node test had never
   run a second change, so it never saw a joining node with a stale view. A node that is not a member
   of its own ring holds nothing and owns nothing, so it now adopts the cluster's current ring sent
   with `prepare`; the CLI also rewrites the config file after each change, and the drill grows the
   cluster twice.
5. **The demo hung instead of failing.** `pebble-cluster demo` started three nodes and began loading
   sample keys at once. The nodes that booted first had been refused by the others and marked them
   down, so the first puts failed with `UNAVAILABLE` (correctly: two of three replicas looked down).
   The command then sat there forever, because the error path never closed the client's sockets
   and an open socket keeps Node alive. Two fixes: the launcher waits until every node sees every
   other as up before it reports "started" (the test harness already did this, which is why no test
   caught it), and every CLI exits explicitly when its work is done.

6. **Tests that asserted what only a quiet machine delivers.** The first suite said "exactly 2,000
   hints for 2,000 missed writes" and "more than 100 acknowledged writes in 600 ms". A write that
   was slow before the kill adds a harmless extra hint, and a loaded laptop acknowledges fewer
   writes in the same time, so both failed for reasons that had nothing to do with durability.
   They now assert the real property (at least one hint per missed write; at least 20 writes were
   acknowledged, so the check is not vacuous) and every crash and convergence test reports the
   numbers it saw. I also wrote a sentence into the partition drill's report ("hints from the
   partition had already been replayed") that the drill never measured; it was removed rather than
   kept because it sounded right.
   The same lesson came back at the end: with every core busy, the new kill-and-skew consistency test
   failed once with a checker verdict I did not capture, and in 11 further loaded runs it never failed
   again, so I cannot say whether it was a stalled cluster exhausting the checker's search budget or
   something worse. The test now keeps "not decided" apart from "violation": a decided violation fails
   at once with its witness, an inconclusive attempt (too few operations, or an undecided search) is
   repeated on a fresh cluster up to three times, and a pass always needs the checker to say yes. If
   that failure was a real violation it will fail again and say so.
7. **The hint store lost hints, and the unit test could not see it.** The convergence drill failed on
   its second row ("did not converge"): a node that was down for 5 s ended up missing 3 of 1,534
   keys, three writes that were in flight at the moment it was killed. `HintStore.replay` closed the writer,
   awaited, and only then renamed the live file, so a hint added in that gap went to a descriptor
   whose file was then renamed over or deleted. The write had been acknowledged by two replicas and
   nothing remembered that the third had missed it. The earlier convergence test passed on the
   broken code because it only writes after the node is already dead; nothing wrote while a replay
   was running. The file is now renamed in the same tick the writer is retired, and
   `test/hints.test.ts` hammers add and replay together (it fails on the old code: 54 of 93 hints
   delivered in its first trial).
8. **I fixed one bug and declared the symptom fixed.** After that fix the same drill still failed,
   differently: n1 never saw n3 come back, and the hint replay logged "replay in progress" forever.
   The cause was one layer down, in the RPC client: a late `close` event from the old (killed)
   socket cleared the pending connection attempt of the new socket, so when the new attempt was
   refused nobody was ever told, and every caller waiting on it (the failure detector's ping, the
   hint replay) waited for ever. One dead connection could blind a node to its peer for good. I only
   found it because I re-ran the failing drill instead of trusting the new unit test. The fix makes
   every connection attempt settle its own promise once, and `net.test.ts` now kills a server under
   six queued calls 40 times and requires every call to settle (it hangs on the old code in the first
   round). Then I ran that drill row six times in a row to see it pass, instead of calling it done on one green
   run.
9. **A negative control I treated as a guarantee, and traceability that was not.** The consistency
   drill's "fast mode, R=W=2, no faults" row is there to show the checker can fail. In the run I
   inherited it found violations on 4 of 10 keys; in my re-run it found none. Quorum overlap without
   ABD is not linearizable, but whether a 12 s random schedule hits the bad interleaving is luck. The
   rows that fail every time are the ones with a cause: fast mode under clock skew (3 and 4 of 10
   keys) and fast mode with R=W=1 under partitions (10 of 10). The README now claims exactly that.
   In the same audit I found the blueprint pointing INV-10 at a `replication.test.ts` that was never
   written, and INV-13's kill and clock-skew cases living only in the drill, not in `npm test`.
   `test/versions.test.ts` (all 120 delivery orders, every record twice, a reopen in the middle) and
   `test/consistency.test.ts` (atomic mode under kill -9 and skewed clocks) now exist, and the
   blueprint names the right file.
