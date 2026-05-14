# Pebble: Engineering Blueprint

> A distributed key-value store written from scratch: a durable LSM storage engine on every node, consistent-hash partitioning with virtual nodes, N=3 leaderless quorum replication with read repair and hinted handoff, add-node rebalancing, and a history checker that tests the consistency it claims.

| Field | Value |
|---|---|
| **Status** | Built: stages 1 to 9 were written before code; the implementation, drills, benchmarks, site and README with results and mistakes are complete (see README for limits). |
| **Archetype** | D engine/library (see `App_Structure_Standard.md`): used through a client library, a CLI, a live cluster dashboard and docs |
| **Programme** | P7 Systems from scratch, module **27 Pebble** (second of 25 Blink → 27 Pebble → 24 Tempo → 72 Faultline → 74 Origin; only Pebble is in scope here) |
| **Related files** | `README.md` (quick start, results, what I got wrong), `docs/STRUCTURE.md`, `bench/results/` |
| **Safety boundary** | Local learning project. Every node binds to 127.0.0.1 on ports 6500 to 6599, no auth or TLS, not for production data. Inspired by Amazon's Dynamo paper, Cassandra and LevelDB/RocksDB; shares no code with them and is not affiliated with them. |

Fill the 12 stages in order. **Do not start stage 10 (implementation) until stages 1 to 9 are written.** Keep every stage short and testable; if a stage is empty, the project isn't understood yet.

---

## 1. Understand the problem
- **Users:**
  (a) me, proving I understand what a distributed store actually guarantees when machines die and networks split, instead of repeating "it's eventually consistent";
  (b) developers who run Cassandra/DynamoDB-style stores and have tuned `R` and `W` without being sure what they bought;
  (c) a reviewer who should be able to run one command per failure (kill, torn log, partition, add node) and read the recorded result.
- **Problems,** in their words: "we wrote with QUORUM, why did a read return the old value?", "a node was down for an hour, is it missing data now?", "we added a node, how much data moves and is anything lost while it moves?", "the process was killed mid-write, what survived?", "is quorum the same as linearizable?" (it is not, by itself). Each answer is a mechanism: quorum intersection, read repair, hinted handoff, anti-entropy, consistent hashing, a write-ahead log with checksums. Each is easy to name and easy to get subtly wrong.
- **Use cases:**
  1. Start a three-node cluster from one config file and `put`/`get`/`del` through any node with the CLI or the client library.
  2. `kill -9` a node mid-write, restart it, and get back every write it acknowledged; a torn final log record is cut, not replayed.
  3. Take a node down, keep writing, bring it back, and watch hinted handoff and repair converge it.
  4. Split the network with a fault-injecting proxy and see which side keeps serving, and that the recorded history still passes the consistency checker.
  5. Add a fourth node and see exactly the expected keys move, with writes continuing during the move.
- **Constraints:** one developer, days not weeks. Only Node 26 is installed (`go` and `cargo` are not found) and nothing may be installed system-wide. Nodes run locally on ports 6500 to 6599; node data goes in fresh `mktemp -d` directories under /tmp that are deleted afterwards. No external services. A parallel agent is working in another folder, so processes are stopped by PID only.
- **Non-goals:** multi-key transactions, secondary indexes, range queries across the cluster (keys are hashed), consensus-based leader election, automatic membership (gossip) or automatic failure-triggered rebalancing, node removal or replacement (only add), cross-datacenter replication, auth/TLS, binary-safe values (values are UTF-8 strings), and matching the speed of production stores.

## 2. Define requirements
**Functional**
- FR-1 **Storage engine per node:** put, delete (tombstone), get and ordered scan of versioned records; write-ahead log (WAL) with checksummed records and group commit; an in-memory memtable flushed to immutable sorted string tables (SSTables) with a sparse index, a bloom filter and per-block checksums; a manifest naming the live files; compaction that merges tables and drops overwritten values and expired tombstones; crash recovery from manifest + WAL.
- FR-2 **Partitioning:** keys are placed on a consistent-hash ring (32-bit murmur3 tokens) with virtual nodes (default 64 per node). A key's preference list is the first N distinct physical nodes clockwise from its token.
- FR-3 **Membership:** static, from a cluster config file (`cluster.json`: nodes, ports, N, R, W, vnodes, epoch). Each node persists the ring it is using, so a restart keeps it.
- FR-4 **Add-node rebalancing:** `pebble admin add-node` moves the cluster from ring epoch E to E+1 in phases (joint writes → stream data → reads switch → commit → cleanup) while clients keep reading and writing.
- FR-5 **Replication:** leaderless, Dynamo-style. Any node coordinates any request. Writes go to all N replicas and succeed after W durable acks; reads ask all N and answer after R replies. `R` and `W` are set per cluster and can be overridden per request.
- FR-6 **Read repair:** a read that sees replicas on different versions writes the newest version back to the stale ones (blocking in atomic mode, background in fast mode).
- FR-7 **Hinted handoff:** a write that cannot reach a replica is stored as a durable hint on the coordinator and delivered when the replica answers pings again. Hints never count toward W.
- FR-8 **Anti-entropy repair:** `pebble admin repair` compares per-bucket digests between replicas and exchanges only differing buckets, for data that hints could not deliver.
- FR-9 **Two write/read modes:** `atomic` (default: a put first reads versions from R replicas and picks a higher version; a get writes its answer back to a write quorum before returning, the ABD register algorithm) and `fast` (one round: version = coordinator clock; read repair in the background).
- FR-10 **Client library** (`PebbleClient`, TypeScript) with failover across seed nodes, and a **CLI** (`pebble get/put/del/status/ring/locate/admin …`), a node binary (`pebble-node`), a local cluster launcher (`pebble-cluster`), a load generator (`pebble-bench`) and an offline checker (`pebble check <dir>`).
- FR-11 **Cluster status:** every node reports its state (ring epoch and phase, peers up/down, keys, memtable, SSTables, WAL, hints pending, compactions, request counters and latencies); `pebble status` shows the whole cluster.
- FR-12 **Web:** a live dashboard (`pebble-dashboard`, served on 127.0.0.1:6590) with the ring, node health, storage stats and a key locator; a static landing page, docs and benchmarks pages.
- FR-13 **History checker:** record every client operation (invoke time, completion time, outcome) and check the history per key for linearizability (Wing–Gong–Lowe search), treating failed or timed-out writes as "may or may not have happened".
- FR-14 **Fault injection:** a TCP proxy placed between every pair of nodes that can black-hole, reset or delay traffic; a `--clock-skew-ms` node flag to test clock assumptions.

**Non-functional**
- NFR-1 **Durability:** with `fsync: sync` (default), a replica acknowledges a write only after its WAL record is fsynced; group commit shares one fsync among all writes waiting for it. With `periodic` (fsync every 100 ms), a process crash loses nothing that was written to the OS; power loss loses at most about 100 ms plus one fsync.
- NFR-2 **Consistency, stated precisely:** atomic mode with R + W > N on a static ring is linearizable per key; fast mode is eventually consistent (last-writer-wins by version). Both are checked by recorded histories, not asserted.
- NFR-3 **Availability:** with N=3, R=W=2, any one node can be down or partitioned away and every key stays readable and writable through the majority side.
- NFR-4 **Robust input:** malformed or oversized frames never crash a node and close only the offending connection.
- NFR-5 **Measured, not claimed:** ops/s and p50/p99 latency for get and put at several client counts and replication settings, published with machine, settings and method.
- NFR-6 **No runtime dependencies.** The ring code has no Node imports, so the browser dashboard uses the exact placement code the nodes use.

**Acceptance criteria** (one testable sentence each; tests are named in `README.md`)
- FR-1: for thousands of random put/delete/flush/compact/reopen sequences, every get and scan equals an in-memory model of last-writer-wins.
- FR-1: a WAL cut at every byte of its final record, or with a flipped bit in that record, recovers every earlier record and drops only the torn one; damage before the final record refuses to start.
- FR-2: every key gets N distinct nodes; with 64 vnodes per node, each node of a 4-node ring owns within ±25% of an equal share of the token space.
- FR-4: adding a fourth node to a three-node cluster moves exactly the keys whose preference list now contains the new node, no others, and every key is readable throughout.
- FR-5/NFR-3: with one of three nodes killed, R=W=2 operations succeed; with two killed they fail with `UNAVAILABLE`; with W=3, a write fails as soon as one node is down.
- FR-7/FR-8: after a node is down while writes continue and then returns, every replica's digest matches within seconds (hints), and with hints disabled, after one repair.
- NFR-1: `kill -9` under load with `fsync: sync` loses zero acknowledged writes, over repeated runs.
- NFR-2: histories recorded under node kills, a network partition and a skewed clock pass the linearizability checker in atomic mode; the same faults in fast mode with R=W=1 produce violations the checker reports (the negative control that shows the checker can fail).
- NFR-4: random and mutated frames produce error replies or a closed connection, never a crash.

## 3. Identify invariants
Each has an automated check (mapped to tests in `README.md`).

**Storage engine**
- **INV-1 Ack implies durable, and only durable data is visible:** under `fsync: sync`, a replica acknowledges a write only after its WAL record has been fsynced, and the record enters the memtable (becomes readable) only after that. A replica never serves a value it could lose in a crash.
- **INV-2 Recovery replays a prefix:** after any crash, the recovered state equals applying a prefix of the WAL records in order. A torn final record (short, or failing its CRC) is truncated; a bad record followed by valid ones stops startup with its offset.
- **INV-3 Engine equals the model:** for any sequence of put, delete, flush, compaction and reopen, `get` and `scan` return what a last-writer-wins model returns (highest version wins; versions compare by timestamp, then node id).
- **INV-4 Compaction preserves visible state:** the merged table answers every get and scan exactly as its inputs did, except that it may drop a tombstone older than the grace period when the compaction includes every table (a full compaction), and a cleanup compaction drops keys the node no longer replicates.
- **INV-5 The manifest is the commit point:** a crash at any moment of a flush or compaction recovers the same data; files not named by the manifest are deleted on start.
- **INV-6 Checksums are always checked:** every WAL record and every SSTable block, index and footer carries a CRC32 that is verified on read; a mismatch is an error, never silently wrong data.

**Partitioning**
- **INV-7 Placement is a pure function of the ring:** a key's preference list is N distinct physical nodes, computed only from (key, ring config), so every node and the browser compute the same list.
- **INV-8 Minimal movement:** adding a node changes the preference list of a key only by inserting the new node into it; only those keys move, and each moves only to the new node.
- **INV-9 No loss across a rebalance:** every write acknowledged before or during a rebalance is readable at the configured R after it, and after cleanup each key is stored only on its new preference list.

**Replication and consistency**
- **INV-10 Versions only go up:** merging records is last-writer-wins by version, which is commutative, associative and idempotent, so a replica's version for a key never decreases no matter the order or number of times records arrive (WAL replay, hints, read repair, repair and streaming can all repeat).
- **INV-11 Quorum honesty:** a put returns OK only after W distinct replicas from the key's preference list have durably acknowledged it; a get answers only after R distinct replicas replied. Hints, the coordinator's own unrelated copy and timed-out replicas never count. Otherwise the client gets `UNAVAILABLE` or `TIMEOUT` and the write's outcome is unknown.
- **INV-12 Convergence:** after faults heal and hints drain (or one repair runs), every replica of every key holds the same version (equal digests across replicas).
- **INV-13 Atomic mode is linearizable per key** when R + W > N and the ring is static: every recorded history, including under node kills, a partition and a skewed clock, passes the checker. Fast mode makes no such claim, and the negative control must find violations.
- **INV-14 Bounded input:** a frame longer than the limit (default 4 MiB; keys ≤ 1 KiB, values ≤ 1 MiB) is rejected before it is buffered, and a malformed frame closes only its connection.

There are no permission or money rules: Pebble has no accounts. That is stated in `docs/STRUCTURE.md`.

## 4. Design the architecture
```
                     any node can coordinate; all nodes run the same process
 client ──TCP──► ┌──────────────────────────── pebble-node (one Node.js process) ───────────────────────────┐
 (CLI, library,  │ Server (frames) ─► Coordinator ─────────── replica RPCs to the preference list ──────────┼──► peers
  dashboard)     │                     │  ring (epoch, phase)   (r.read / r.write / r.batch)               │   (through
                 │                     │  quorum wait, read repair, HLC versions                            │   fault proxy
                 │                     ├──► HintStore (per-target log files) ── replay when peer is up ──►  │   in tests)
                 │ Replica handlers ───┤                                                                    │
                 │                     └──► Engine (LSM)                                                    │
                 │                           WAL (group commit, CRC) → Memtable → flush → SSTables          │
                 │                           Manifest (atomic swap)   Compaction (worker thread)            │
                 │ FailureDetector (ping every 250 ms) · Rebalancer (phases) · Repair (bucket digests)      │
                 └──────────────────────────────────────────────────────────────────────────────────────────┘
                                 data dir: MANIFEST · wal-N.log · sst-N.sst · hints/<peer>.log · ring.json
```
- **Engine (`src/storage`)** owns WAL, memtable, SSTables, manifest and compaction for one node. It knows nothing about the network or the ring, except that a compaction can take an ownership filter.
- **Ring (`src/ring`)** is pure placement code: hashing, tokens, preference lists, diffs between rings. No I/O, no Node imports.
- **Node (`src/node`)** owns the coordinator (quorum logic, versions, read repair), the replica RPC handlers, hints, the failure detector, rebalancing and repair.
- **Net (`src/net`)** owns framing and the multiplexed RPC connection used by nodes, the client and the dashboard.
- **Client (`src/client`)** is the library; `bin/` holds the CLIs; `src/testkit` holds the fault proxy, the cluster harness used by tests and drills, and the history recorder; `src/check` holds the linearizability checker.
- **Boundaries:** clients talk only to the client-facing operations; replicas mutate only through `engine.apply`; the coordinator never reads another node's files; rebalancing and repair move data only through the same replica write path (so INV-1 and INV-10 cover them too).
- **Communication:** length-prefixed frames over TCP with JSON bodies and request ids, so one connection carries many concurrent requests. Node-to-node is the same protocol. Inside a node everything is one event loop; the only other thread is the compaction worker, which reads immutable files and writes a new one.

**Decisions and rejected alternatives**
- **Language: TypeScript on Node 26.** It is the only installed toolchain (`go` and `cargo` are not found) and installing one system-wide is against the rules. It also fits the problem: a node is mostly waiting on sockets and fsync, which is what an event loop does well, and one data thread per node makes every replica operation atomic without locks. Costs: GC pauses, JSON framing overhead and one core per node; all measured, not hidden.
- **Storage: LSM tree (WAL + memtable + SSTables + compaction).** Rejected: a log-structured hash store (Bitcask). Bitcask is simpler and has one-seek reads, but keeps every key in memory and has no ordered iteration; Pebble needs ordered scans to stream ranges during rebalance and to compute repair digests, and an LSM's immutable files make crash safety a single manifest swap. Rejected: a B-tree (in-place page updates need a page cache and torn-page handling, which is a project on its own).
- **Resolve versions at read time, not write time.** A write never reads; it appends and lands in the memtable at max(version). A read checks the memtable and every SSTable whose key range and bloom filter admit the key and takes the highest version. This makes WAL replay, hints and repair idempotent (INV-10) for free. Cost: a read cannot stop at the first table that has the key, so compaction must keep the table count low. Rejected: read-before-write in the engine (a random read on every write).
- **Partitioning: consistent hashing with 64 virtual nodes per node.** Rejected: range partitioning (keeps key order and allows range scans, but needs split/merge logic and a metadata service to track ranges; Pebble has no cluster-wide range queries to justify it). Rejected: hash mod N (adding one node moves almost every key). Vnodes spread a new node's intake over every existing node instead of one neighbour.
- **Replication: leaderless quorum (Dynamo-style), not leader-per-partition.** Rejected: Raft/Multi-Paxos per partition. It gives linearizability through a leader log but needs elections, log matching and snapshots per partition, which is module 72's subject (Faultline). Leaderless quorums let any node take writes for any key, and stay available for a key as long as W of its N replicas are reachable.
- **Atomic mode = the ABD algorithm on top of the quorums.** Plain R + W > N is not linearizable: a read can see a write that a later read does not (it reached one replica, the second read's quorum missed it), and versions from coordinator clocks can order writes against real time. ABD fixes both: a write first reads versions from a read quorum and picks a strictly higher one, and a read writes its answer back to a write quorum before returning. Cost: one extra round trip per put, and sometimes per get. `fast` mode skips both and is offered, measured and labelled eventually consistent.
- **Versions = (hybrid logical clock timestamp, node id).** The HLC never goes backwards on a node and moves past any timestamp it sees, so versions from one coordinator are unique and increasing; the node id breaks ties between coordinators. Rejected: vector clocks with siblings (Riak style): they keep concurrent writes instead of dropping one, but push conflict resolution onto every client, and the history checker would need a different model.
- **Strict quorums; hints do not count toward W.** Rejected: Dynamo's sloppy quorum, where a fallback node's hint counts as a replica. It raises write availability but breaks quorum intersection, so a successful write can be invisible to a later quorum read. Cassandra made the same choice (hints are best-effort except at consistency ANY).
- **Anti-entropy by bucket digests, not Merkle trees.** Each pair of replicas hashes its shared keys into 256 token buckets and exchanges only buckets whose hashes differ. A Merkle tree only saves comparison traffic, which does not matter at this scale. Repair is an admin command, not continuous.
- **Membership changes are driven by an admin command in phases (joint quorum).** Rejected: switching every node to the new ring at once. Nodes switch at different moments, and a write quorum on the old ring and a read quorum on the new ring need not intersect, which loses acknowledged writes. Rejected: gossip-based membership (more moving parts than a static, admin-driven ring needs).
- **WAL group commit with an async `fdatasync` pipeline.** While one fsync is in flight, new records gather; when it finishes, they are written and synced together. Rejected: one fsync per write (correct but about 4 ms each on this Mac) and acknowledging before fsync (breaks INV-1).
- **Compaction in a worker thread; flush on the main thread.** Compaction can rewrite the whole dataset; a worker keeps the event loop serving while it runs. A flush writes one memtable (4 MiB by default) and takes a few milliseconds, so it stays simple.
- **JSON bodies in binary-length frames.** Rejected: a hand-rolled binary codec (faster, but harder to debug and to read in a packet dump). The cost shows up in the benchmarks.

## 5. Design the data model
- **Record** (the unit everywhere: WAL, memtable, SSTable, wire, hints): `{ key: string, value: string | null (null = tombstone), ts: number, node: string }`. `ts` is an HLC timestamp: `wallMs × 1024 + counter`, an integer below 2^53. Version order: `ts`, then `node` (string compare).
- **WAL** `wal-<seq>.log`: frames `[u32 length][u32 crc32(payload)][payload]`, payload = `[u8 op][f64 ts][u16 keyLen][key][u8 nodeLen][node][u32 valLen | 0xFFFFFFFF for tombstone][value]`. One WAL segment is active; a flush starts a new one.
- **Memtable:** `Map<key, Record>` holding the highest version per key, with a byte counter; sorted when it is flushed or scanned. Threshold 4 MiB.
- **SSTable** `sst-<seq>.sst`: data blocks of ~4 KiB (records sorted by key, each block followed by its CRC32), then an index block (first key, offset and length of each block), a bloom filter (10 bits per key, 7 hashes, about 1% false positives), and a 64-byte footer (offsets, lengths, record count, magic `PBLSST01`, CRC). The index and bloom filter stay in memory; data blocks are read with `pread` through a small block cache.
- **MANIFEST:** JSON `{format: 1, nextSeq, walSeq, tables: [{seq, count, minKey, maxKey, bytes}]}`, replaced by write-temp → fsync → rename → fsync directory. `walSeq` is the oldest WAL segment still needed.
- **Hints** `hints/<target>.log`: WAL-format frames of records for a target node; deleted after every record in it is acknowledged.
- **Ring state** `ring.json`: `{epoch, phase, current: RingConfig, next?: RingConfig}`, replaced atomically like the manifest. `RingConfig = {epoch, n, r, w, vnodes, nodes: [{id, host, port}]}`.
- **Tokens:** `murmur3_32(key)` for keys; vnode tokens are `murmur3_32("<nodeId>#<i>")`. Ring = sorted array of `{token, node}`; lookup is a binary search.
- **Constraints:** key 1 to 1,024 UTF-8 bytes; value ≤ 1 MiB; node ids `[a-z0-9-]{1,32}`; N ≤ number of nodes; 1 ≤ R, W ≤ N.
- **Lifecycle:** a record is created by a put; overwritten by a higher version; a delete writes a tombstone. Overwritten versions disappear at compaction; tombstones are dropped only by a full compaction after `tombstoneGraceMs` (default 24 h, so a replica that missed the delete and comes back within a day cannot resurrect the value). WAL segments are deleted once the flush that covers them is in the manifest. Hints are deleted once delivered. A cleanup compaction after a rebalance drops keys the node no longer replicates.

## 6. Design interfaces and contracts
- **Wire format:** frame = `u32 big-endian length` + UTF-8 JSON. Request `{id, op, ...args}`; response `{id, ok: true, ...}` or `{id, ok: false, code, message}`. Maximum frame 4 MiB; larger is refused before buffering.
- **Client operations:** `get {key, r?, mode?}` → `{found, value, version}`; `put {key, value, w?, r?, mode?}` → `{version}`; `del {key, w?, mode?}` → `{version}`; `status` → this node's stats; `cluster` → ring state and this node's view of peers; `locate {key}` → token and preference list; `inspect {key}` → each replica's version (for the dashboard).
- **Replica operations (node to node):** `r.read {key, meta?}` → record or null; `r.write {record}` → ack after durable; `r.batch {records}` (streaming, repair, hints); `r.digest {peer, epoch}` → 256 bucket hashes over keys both nodes replicate; `r.scan {buckets, peer}` → records; `ping` → `{id, epoch, phase}`.
- **Admin operations:** `admin.ring {action: prepare|stream|reads|commit|cleanup, config}`, `admin.flush`, `admin.compact`, `admin.repair`, `admin.hints {enabled}`.
- **Error codes:** `UNAVAILABLE` (fewer than R/W replicas reachable or answered; outcome of a write unknown), `TIMEOUT` (client-side deadline), `BAD_REQUEST`, `TOO_LARGE`, `WRONG_EPOCH` (admin phase out of order), `NOT_READY` (node still recovering), `INTERNAL`.
- **Client library:** `new PebbleClient({nodes: ['127.0.0.1:6501', …], timeoutMs})` with `get/put/del/status/cluster/locate`; it tries the next seed when a connection fails, and never retries a put silently (a retried put that had partly succeeded is still correct under LWW, but the caller decides).
- **CLI contracts:** `pebble-node --config cluster.json --id n1 --dir <dir> [--fsync sync|periodic] [--peer n2=host:port] [--clock-skew-ms 0]`; `pebble-cluster start|stop --config <file> --dir <dir>`; `pebble [-h host:port] get|put|del|status|ring|locate|inspect …`; `pebble admin add-node --config <file> --id n4 --port 6504`; `pebble admin repair|flush|compact`; `pebble check <data-dir>`; `pebble-bench -c clients -n ops -t get,put`.
- **Web routes (archetype D):** `/` landing, `/docs`, `/benchmarks`, `/dashboard` (live; served by `pebble-dashboard`, which also serves `/api/status`); About is the landing footer plus README.
- **Versioning:** the manifest, SSTable footer (`PBLSST01`) and ring file carry format numbers; an unknown one refuses to load. The wire protocol has no version negotiation (all nodes run the same build), which is listed as a limit.

## 7. Design business logic
- **Put (coordinator, atomic mode):** validate sizes → preference list from the ring (in joint phase: old and new lists) → read phase: `r.read meta` to all replicas, wait for R → `ts = max(hlc.now(), maxSeen.ts + 1)` (and the HLC observes it) → write phase: `r.write` to all replicas, wait for W durable acks (joint phase: W from the old list *and* W from the new list) → OK. A replica marked down, or one that times out (500 ms), gets a hint instead. Fewer than W acks → `UNAVAILABLE`.
- **Put (fast mode):** skip the read phase; `ts = hlc.now()`.
- **Get:** `r.read` to all replicas of the read list, wait for R replies → pick the highest version. Atomic mode: if fewer than W of the replies already hold that version, write it back to the stale replicas and wait until W hold it, then answer (a tombstone answers "not found"). Late replies and stale replicas beyond that are repaired in the background. Fast mode: answer straight away, repair in the background.
- **Replica write:** `engine.apply(record)`: append to the WAL; when the group's fsync completes, put into the memtable if its version is higher than the memtable's; ack. Applying the same record twice changes nothing.
- **Replica read:** highest version across memtable and candidate SSTables (key range check, then bloom filter, then index and block).
- **Flush:** when the memtable passes its threshold after a group commit: rotate the WAL, write the SSTable (fsync file), write the manifest with the new table and the new `walSeq` (fsync, rename, fsync dir), then delete old WAL segments.
- **Compaction (size-tiered):** when there are 4 or more tables, the worker merges all of them (a full compaction) into one: k-way merge by key, keep the highest version, drop tombstones older than grace, drop keys failing the ownership filter if this is a cleanup. Commit = manifest swap; inputs are deleted once no open scan holds them.
- **Hinted handoff:** each target has an append-only hint log. When the failure detector sees the target come up (or every second while hints are pending), replay in batches of 500 with `r.batch`; truncate when all are acked. Hints can be disabled (for testing repair).
- **Failure detector:** ping every peer every 250 ms; a peer is down after 1 s without a reply or on connection refusal, and up on the next reply. Down peers are skipped by coordinators (hint immediately) so a dead node costs no timeout.
- **Ring change state machine (per node, persisted):** `stable(E) → prepare(E→E+1): writes need W in old and W in new lists, reads use old → stream: every node pushes each key it holds to the nodes added to that key's list (r.batch, LWW) → reads: reads use the new lists, writes still joint → commit: stable(E+1), writes use new lists → cleanup: flush and a cleanup compaction drop keys the node no longer replicates`. The admin moves to the next phase only after every node has acknowledged the current one, and a node acknowledges a phase only after requests it started under the previous phase have finished. Every node must be up to start a change; each phase is idempotent, so the admin command can be re-run after a crash.
- **Repair:** for each peer: request the peer's 256 bucket digests over keys both nodes replicate; compute our own; for each differing bucket, fetch the peer's records, apply the newer ones, and send ours to the peer with `r.batch`.
- **Validation:** keys non-empty and ≤ 1 KiB, values ≤ 1 MiB, R and W integers in 1..N, mode `atomic|fast`.
- **Permissions:** none by design (no accounts, no auth). Everything binds to 127.0.0.1, and the docs say so.

## 8. Map data and control flows
1. **`put user:7 Ada` through n1, atomic mode, N=3, R=W=2.** Client frame → n1 Server → Coordinator validates → ring: token = murmur3("user:7") → preference list [n2, n3, n1] → read phase: `r.read meta` to n2, n3, n1 (n1 locally) → first two replies give maxSeen → `ts = max(hlc, maxSeen+1)` → write phase: `r.write` to the three → each replica appends to its WAL, the group's fdatasync completes, the record enters the memtable, the replica acks → after two acks n1 answers `{version}`; the third ack is just counted. If n3 is down, n1 writes a hint to `hints/n3.log` and still succeeds with n2 + n1. *Decisions:* placement in the ring, version in the coordinator, durability in the replica's WAL. *Transformation:* the HLC turns wall time into a unique version.
2. **`kill -9` of n3 and restart.** Start → read `ring.json` and MANIFEST → open each SSTable (verify footer, load index and bloom) → replay WAL segments from `walSeq`: each frame's CRC is checked; a final frame that is short or fails its CRC is truncated away (logged with its offset and size); a bad frame followed by valid ones refuses to start (`pebble check` shows where) → delete files the manifest does not name → listen. Meanwhile n1 and n2 marked n3 down and kept hints; their next ping succeeds, and they replay hints to n3 with `r.batch`.
3. **`pebble admin add-node --id n4`.** Admin starts n4 with the epoch E+1 config → sends `admin.ring prepare` to n1..n4 (each now writes to old ∪ new lists, joint W) → `stream`: n1..n3 scan their keys; for keys whose new list contains n4 they push to n4 in batches; n4 applies with LWW → `reads`: everyone reads the new lists → `commit` → `cleanup`: each node flushes and compacts with the filter "keep a key only if I am in its new list". The admin prints how many records were streamed and how many each node dropped; the test compares both with the ring's own prediction.

## 9. Identify failure and security cases
| Case | What happens | Must still hold | Handling | Test |
|---|---|---|---|---|
| `kill -9` mid-write | process gone between write, fsync and ack | INV-1, INV-2 | ack only after fsync; recovery replays the WAL | `crash.test.ts`, `npm run drill:crash` (kill under load, check every acked key) |
| Torn final WAL record | short record or bad CRC at the end | INV-2 | truncate the tail, log it, start | `wal.test.ts`: cut at every byte, flip each byte of the tail; drill appends a torn record before restart |
| Corrupt record mid-WAL | later records cannot be trusted to follow | INV-2, INV-6 | refuse to start with the offset; `pebble check` | `wal.test.ts` |
| Corrupt SSTable block | wrong data could be served | INV-6 | CRC per block; read returns an error, `pebble check` reports | `sstable.test.ts` |
| Crash during flush or compaction | half-written table | INV-5 | manifest swap is the commit point; orphans deleted on start | `compaction.test.ts` (orphan output, crash before swap) |
| Overwrites and deletes across tables | stale value resurfaces | INV-3, INV-4 | max-version resolution; tombstones kept until full compaction + grace | `storage.property.test.ts`, `compaction.test.ts` |
| One replica down | writes cannot reach it | INV-11, NFR-3 | quorum of the other two; hint for the down one | `quorum.test.ts` |
| Two replicas down | no quorum | INV-11 | `UNAVAILABLE`, never a false OK | `quorum.test.ts` |
| Replica comes back | it missed writes | INV-12 | hinted handoff on the next ping; repair for anything else | `convergence.test.ts`, `npm run drill:convergence` |
| Hint holder dies too | hints never delivered | INV-12 | `admin repair` (bucket digests) | `convergence.test.ts` (hints disabled) |
| Slow replica / timeout | coordinator waits | availability | 500 ms replica timeout, then hint; quorum from the others | `quorum.test.ts` (proxy delay) |
| Network partition | minority cannot reach a quorum | INV-11, INV-13 | minority side fails with `UNAVAILABLE`; majority serves; heal converges | `partition.test.ts`, `npm run drill:partition` (fault proxy) |
| Concurrent writes to one key | two coordinators, same moment | INV-10, INV-13 | HLC + node id total order; atomic mode reads first | `consistency` drill (history checker) |
| Clock skew between nodes | a later write gets a lower timestamp | INV-13 | atomic mode orders by quorum-read version, not wall time; fast mode documented as losing such writes | `consistency` drill with `--clock-skew-ms` (atomic passes, fast fails) |
| Coordinator crashes mid-write | write on some replicas only | INV-13 | client sees an error and treats the write as unknown; the checker allows it either way; read write-back makes it stick once seen | `consistency` drill (kills) |
| Duplicate delivery (retry, hint + repair) | same record applied twice | INV-10 | LWW apply is idempotent | `storage.property.test.ts`, `versions.test.ts` |
| Add node while writing | quorums of old and new ring differ | INV-9 | joint-quorum phases; streaming from every old replica | `rebalance.test.ts`, `npm run drill:rebalance` |
| Node down during rebalance | stream incomplete | INV-9 | `prepare` refuses unless every node is up; phases re-runnable | `rebalance.test.ts` |
| Malformed or huge frame | parser state or memory blown | INV-14, NFR-4 | length checked before buffering; JSON errors close that connection | `net.test.ts` (fuzz + 1 GiB header) |
| Tombstone resurrection | a replica that missed a delete returns after the tombstone was purged | INV-12 | grace period (24 h) longer than any expected outage; documented | `compaction.test.ts` (tombstone kept within grace) |
| Disk full / fsync error | write cannot be made durable | INV-1 | the write is failed (replica replies `INTERNAL`), never acked | not tested (listed as a known limit) |
| Unauthorized access | anyone on the host can read and write | (no auth by design) | bind 127.0.0.1; documented | README "Known limits" |
| Abuse: huge scans / many connections | loop blocked or memory | availability | no client scan API; scans for repair yield every 1,000 keys; frame size cap | `net.test.ts` |

---

## 10. Implement incrementally
1. **Slice 1:** WAL with CRC frames, group commit and torn-tail recovery; tests.
2. **Slice 2:** memtable, SSTable writer/reader with bloom filter and block CRCs, manifest; engine with flush and recovery; property tests against a model.
3. **Slice 3:** compaction in a worker; compaction tests; `pebble check`.
4. **Slice 4:** ring (murmur3, vnodes, preference lists, ring diff); placement and movement tests.
5. **Slice 5:** framing and RPC; `pebble-node` serving a single-node cluster; client library and CLI; kill -9 crash drill.
6. **Slice 6:** coordinator with quorums, HLC versions, atomic and fast modes, read repair; failure detector; hints; quorum and convergence tests.
7. **Slice 7:** fault proxy, partition tests, linearizability checker and the consistency drill (with the negative control).
8. **Slice 8:** add-node rebalancing with joint phases; repair; rebalance tests and drill.
9. **Slice 9:** benchmarks; dashboard; landing, docs and benchmarks pages; README with results and what I got wrong.

## 11. Test and verify
The traceability table (requirement → invariant → test) lives in `README.md` ("Invariants and the tests that prove them") so it sits next to the real results.

## 12. Deploy and observe
- Local only: `pebble-cluster start` runs a cluster; `pebble-dashboard` serves the dashboard and the static site on 127.0.0.1:6590. Nothing is deployed from this repo.
- Observability: `status` per node (ring epoch and phase, peers up/down, keys estimate, memtable bytes, tables, WAL bytes, hints pending per peer, compactions, flushes, counters and p50/p99 per operation); one JSON log line per notable event (start, recovery and truncation, flush, compaction, peer up/down, hint replay, ring phase).
- Known limits and next steps: see README.
