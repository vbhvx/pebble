// A Pebble node: storage engine + replica handlers + coordinator for any key.
//
// Put (atomic mode): read versions from R replicas of the read list, pick ts above all of them, write
// to every replica of the write sets, answer after W durable acks in each set. Get: read R replicas,
// take the highest version; in atomic mode write it back until W replicas hold it, then answer
// (the ABD register algorithm on top of Dynamo-style quorums). Fast mode: one round each, versions
// from the coordinator clock, repair in the background.
import path from 'node:path';
import type net from 'node:net';
import { Engine, validateRecord } from '../storage/engine.ts';
import type { FsyncPolicy } from '../storage/wal.ts';
import { type Rec, type Version, cmpVersion } from '../storage/record.ts';
import { keyToken, type RingConfig } from '../ring/ring.ts';
import { murmur3 } from '../ring/murmur3.ts';
import { RpcClient, PebbleError, serve, type Request } from '../net/rpc.ts';
import { Hlc } from './hlc.ts';
import { RingView, loadRingFile, saveRingFile, type RingFile } from './ringstate.ts';
import { HintStore } from './hints.ts';
import { FailureDetector } from './detector.ts';
import { LatencyWindow } from './stats.ts';
import { awaitQuorum, satisfied } from './quorum.ts';
import { handleRingAdmin } from './rebalance.ts';
import { digestFor, scanBuckets, repairWithPeers } from './repair.ts';

export type Mode = 'atomic' | 'fast';

export interface NodeOptions {
  id: string;
  dir: string;
  config: RingConfig;
  /** Listen address when this node is not (yet) in the config, e.g. a node about to be added. */
  host?: string;
  port?: number;
  fsync?: FsyncPolicy;
  memtableBytes?: number;
  /** Route traffic for a peer through another address (the fault proxy in tests). */
  peerRoutes?: Record<string, { host: string; port: number }>;
  clockSkewMs?: number;
  replicaTimeoutMs?: number;
  pingMs?: number;
  downAfterMs?: number;
  hints?: boolean;
  mode?: Mode;
  tombstoneGraceMs?: number;
  syncMarker?: boolean;
  log?: (line: string) => void;
}

const KEY_MAX = 1024;
const VALUE_MAX = 1024 * 1024;

export class PebbleNode {
  readonly id: string;
  readonly dir: string;
  readonly opts: NodeOptions;
  engine!: Engine;
  hints!: HintStore;
  readonly hlc: Hlc;
  view!: RingView;
  private viewSeq = 1;
  private server: net.Server | null = null;
  private peers = new Map<string, { client: RpcClient; addr: string }>();
  detector!: FailureDetector;
  private inflight = new Map<number, number>();
  private drainWaiters: (() => boolean)[] = [];
  private timers: NodeJS.Timeout[] = [];
  readonly replicaTimeoutMs: number;
  defaultMode: Mode;
  readonly started = Date.now();
  readonly lat = {
    get: new LatencyWindow(),
    put: new LatencyWindow(),
    del: new LatencyWindow(),
    'r.read': new LatencyWindow(),
    'r.write': new LatencyWindow(),
  };
  counters = { readRepairs: 0, writeBacks: 0, unavailable: 0, hintsStored: 0, hintsReplayed: 0, streamed: 0, repairs: 0 };

  constructor(opts: NodeOptions) {
    this.id = opts.id;
    this.dir = opts.dir;
    this.opts = opts;
    this.hlc = new Hlc(opts.clockSkewMs ?? 0);
    this.replicaTimeoutMs = opts.replicaTimeoutMs ?? 500;
    this.defaultMode = opts.mode ?? 'atomic';
  }

  log(event: string, data: Record<string, unknown> = {}): void {
    this.opts.log?.(JSON.stringify({ t: new Date().toISOString(), node: this.id, event, ...data }));
  }

  get durable(): boolean {
    return (this.opts.fsync ?? 'sync') !== 'none';
  }

  async start(): Promise<void> {
    this.engine = await Engine.open(path.join(this.dir, 'data'), {
      fsync: this.opts.fsync ?? 'sync',
      memtableBytes: this.opts.memtableBytes,
      tombstoneGraceMs: this.opts.tombstoneGraceMs,
      syncMarker: this.opts.syncMarker,
      log: (event, data) => this.log(event, data),
    });
    // Records replayed from the WAL carry timestamps; never issue one below them.
    this.hlc.observe(this.engine.maxTs());
    this.setRing(loadRingFile(this.dir, this.opts.config));
    this.hints = new HintStore(path.join(this.dir, 'hints'), this.opts.fsync ?? 'sync');
    this.hints.enabled = this.opts.hints ?? true;
    const me = this.view.address(this.id) ?? (this.opts.port ? { host: this.opts.host ?? '127.0.0.1', port: this.opts.port } : undefined);
    if (!me) throw new Error(`node ${this.id} is not in the cluster config and no --port was given`);
    this.server = serve((req, sock) => this.handle(req, sock), (e) => this.log('error', { message: e.message, stack: e.stack }));
    await new Promise<void>((resolve, reject) => {
      this.server!.once('error', reject);
      this.server!.listen(me.port, '127.0.0.1', () => resolve());
    });
    this.detector = new FailureDetector(
      () => this.view.members().filter((id) => id !== this.id),
      async (id, timeoutMs) => {
        const r = await this.peer(id).call('ping', { from: this.id }, timeoutMs);
        return { epoch: r.epoch as number, phase: r.phase as string };
      },
      this.opts.pingMs ?? 250,
      this.opts.downAfterMs ?? 1000,
    );
    this.detector.onUp = (id) => {
      this.log('peer.up', { peer: id });
      void this.replayHints(id);
    };
    this.detector.onDown = (id) => this.log('peer.down', { peer: id });
    this.detector.start();
    const t = setInterval(() => {
      for (const [id, n] of Object.entries(this.hints.counts())) if (n > 0 && this.detector.isUp(id)) void this.replayHints(id);
    }, 1000);
    t.unref();
    this.timers.push(t);
    this.log('node.started', { port: me.port, epoch: this.view.epoch, phase: this.view.phase, recovery: this.engine.recovery, pid: process.pid });
  }

  async stop(): Promise<void> {
    this.detector?.stop();
    for (const t of this.timers) clearInterval(t);
    await new Promise<void>((r) => (this.server ? this.server.close(() => r()) : r()));
    for (const p of this.peers.values()) p.client.close();
    await this.hints?.close();
    await this.engine?.close();
  }

  setRing(file: RingFile): void {
    this.view = new RingView(file, this.viewSeq++);
    saveRingFile(this.dir, file, this.durable);
  }

  /** Resolves once no request started under a view older than the current one is still running. */
  drainOlderViews(): Promise<void> {
    return new Promise((resolve) => {
      const check = () => {
        for (const [seq, n] of this.inflight) if (seq < this.view.seq && n > 0) return false;
        return true;
      };
      if (check()) return resolve();
      this.drainWaiters.push(() => {
        if (check()) {
          resolve();
          return true;
        }
        return false;
      });
    });
  }

  private enter(seq: number): void {
    this.inflight.set(seq, (this.inflight.get(seq) ?? 0) + 1);
  }

  private leave(seq: number): void {
    const n = (this.inflight.get(seq) ?? 1) - 1;
    if (n === 0) this.inflight.delete(seq);
    else this.inflight.set(seq, n);
    if (this.drainWaiters.length) this.drainWaiters = this.drainWaiters.filter((w) => !w());
  }

  peer(id: string): RpcClient {
    const route = this.opts.peerRoutes?.[id] ?? this.view.address(id);
    if (!route) throw new PebbleError('UNAVAILABLE', `unknown node ${id}`);
    const addr = `${route.host}:${route.port}`;
    let p = this.peers.get(id);
    if (!p || p.addr !== addr) {
      p?.client.close();
      p = { client: new RpcClient(route.host, route.port, 500), addr };
      this.peers.set(id, p);
    }
    return p.client;
  }

  /** Call a replica op on a node; on this node, run it directly. A peer marked down fails fast. */
  async callReplica(id: string, op: string, args: Record<string, unknown>, timeoutMs = this.replicaTimeoutMs): Promise<Record<string, unknown>> {
    if (id === this.id) return (await this.handleReplica({ id: 0, op, ...args })) ?? {};
    if (!this.detector.isUp(id)) throw new PebbleError('UNAVAILABLE', `${id} is down`);
    return this.peer(id).call(op, args, timeoutMs);
  }

  private async readFrom(id: string, key: string, meta = false): Promise<Rec | null> {
    const r = await this.callReplica(id, 'r.read', { key, meta });
    return (r.rec as Rec | null) ?? null;
  }

  /** Write a record to one replica; a replica that does not ack gets a hint (when hint is set). */
  private async writeTo(id: string, rec: Rec, hint: boolean): Promise<void> {
    try {
      await this.callReplica(id, 'r.write', { rec });
    } catch (e) {
      if (hint && id !== this.id && this.hints.enabled) {
        this.counters.hintsStored++;
        this.hints.add(id, rec).catch((err) => this.log('hint.failed', { peer: id, error: (err as Error).message }));
      }
      throw e;
    }
  }

  private async replayHints(id: string): Promise<void> {
    try {
      const n = await this.hints.replay(id, async (recs) => {
        await this.peer(id).call('r.batch', { recs }, 5000);
      });
      if (n > 0) {
        this.counters.hintsReplayed += n;
        this.log('hints.replayed', { peer: id, records: n });
      }
    } catch (e) {
      this.log('hints.replay_failed', { peer: id, error: (e as Error).message });
    }
  }

  // ---------------------------------------------------------------- request handling

  private async handle(req: Request, _sock: net.Socket): Promise<Record<string, unknown> | void> {
    switch (req.op) {
      case 'get':
        return this.timed('get', () => this.coordGet(req));
      case 'put':
        return this.timed('put', () => this.coordPut(req, false));
      case 'del':
        return this.timed('del', () => this.coordPut(req, true));
      case 'status':
        return this.status();
      case 'cluster':
        return { ring: this.view.toFile(), peers: this.detector.snapshot(), self: this.id };
      case 'locate': {
        const key = this.checkKey(req.key);
        return { key, token: keyToken(key), readList: this.view.readList(key), writeSets: this.view.writeSets(key, this.view.current.config.w), epoch: this.view.epoch, phase: this.view.phase };
      }
      case 'inspect':
        return this.inspect(this.checkKey(req.key));
      case 'ping':
        return { id: this.id, epoch: this.view.epoch, phase: this.view.phase };
      case 'admin.ring':
        return handleRingAdmin(this, req);
      case 'admin.flush':
        await this.engine.flush();
        return { stats: this.engine.stats() };
      case 'admin.compact':
        return { result: await this.engine.compact() };
      case 'admin.repair':
        return repairWithPeers(this);
      case 'admin.hints':
        if (typeof req.enabled === 'boolean') this.hints.enabled = req.enabled;
        return { enabled: this.hints.enabled, pending: this.hints.counts() };
      case 'admin.mode':
        if (req.mode === 'atomic' || req.mode === 'fast') this.defaultMode = req.mode;
        return { mode: this.defaultMode };
      case 'admin.digest': {
        // Order-independent hash of every (key, version) this node stores, tombstones included.
        let xor = 0;
        let sum = 0;
        let count = 0;
        let live = 0;
        for (const r of this.engine.scan()) {
          const h = murmur3(`${r.key}\u0000${r.ts}\u0000${r.node}`);
          xor = (xor ^ h) >>> 0;
          sum = (sum + h) >>> 0;
          count++;
          if (r.value !== null) live++;
        }
        return { digest: `${xor.toString(16).padStart(8, '0')}${sum.toString(16).padStart(8, '0')}`, count, live };
      }
      case 'admin.keys': {
        // Every key this node stores (tests and drills: placement checks). Not for large datasets.
        const keys: string[] = [];
        for (const r of this.engine.scan()) if (r.value !== null || req.tombstones) keys.push(r.key);
        return { keys };
      }
      case 'admin.debug':
        return { walSynced: this.engine.walSynced(), pid: process.pid };
      default:
        if (req.op.startsWith('r.')) return this.handleReplica(req);
        throw new PebbleError('BAD_REQUEST', `unknown op ${JSON.stringify(req.op)}`);
    }
  }

  async handleReplica(req: Request): Promise<Record<string, unknown>> {
    switch (req.op) {
      case 'r.read': {
        const t0 = performance.now();
        const key = this.checkKey(req.key);
        const rec = this.engine.get(key) ?? null;
        this.lat['r.read'].add(performance.now() - t0);
        if (!rec) return { rec: null };
        return { rec: req.meta ? { key, value: null, ts: rec.ts, node: rec.node } : rec };
      }
      case 'r.write': {
        const t0 = performance.now();
        const rec = req.rec as Rec;
        const bad = rec && typeof rec === 'object' ? validateRecord(rec) : 'rec must be a record';
        if (bad) throw new PebbleError('BAD_REQUEST', bad);
        await this.engine.apply(rec);
        this.hlc.observe(rec.ts);
        this.lat['r.write'].add(performance.now() - t0);
        return {};
      }
      case 'r.batch': {
        const recs = req.recs as Rec[];
        if (!Array.isArray(recs)) throw new PebbleError('BAD_REQUEST', 'recs must be an array');
        for (const r of recs) {
          const bad = r && typeof r === 'object' ? validateRecord(r) : 'recs must hold records';
          if (bad) throw new PebbleError('BAD_REQUEST', bad);
        }
        await this.engine.applyMany(recs);
        for (const r of recs) this.hlc.observe(r.ts);
        return { applied: recs.length };
      }
      case 'r.digest':
        return digestFor(this, String(req.peer));
      case 'r.scan':
        return { recs: await scanBuckets(this, String(req.peer), req.buckets as number[]) };
      default:
        throw new PebbleError('BAD_REQUEST', `unknown op ${JSON.stringify(req.op)}`);
    }
  }

  private async timed<T>(op: 'get' | 'put' | 'del', fn: () => Promise<T>): Promise<T> {
    const t0 = performance.now();
    const seq = this.view.seq;
    this.enter(seq);
    try {
      const r = await fn();
      this.lat[op].add(performance.now() - t0);
      return r;
    } catch (e) {
      this.lat[op].errors++;
      if ((e as PebbleError).code === 'UNAVAILABLE') this.counters.unavailable++;
      throw e;
    } finally {
      this.leave(seq);
    }
  }

  private checkKey(k: unknown): string {
    if (typeof k !== 'string' || k.length === 0) throw new PebbleError('BAD_REQUEST', 'key must be a non-empty string');
    if (Buffer.byteLength(k) > KEY_MAX) throw new PebbleError('TOO_LARGE', `key longer than ${KEY_MAX} bytes`);
    return k;
  }

  private level(v: unknown, def: number, name: string): number {
    if (v === undefined || v === null) return def;
    const n = this.view.current.config.n;
    if (!Number.isInteger(v) || (v as number) < 1 || (v as number) > n) throw new PebbleError('BAD_REQUEST', `${name} must be an integer 1..${n}`);
    return v as number;
  }

  private mode(v: unknown): Mode {
    if (v === undefined || v === null) return this.defaultMode;
    if (v !== 'atomic' && v !== 'fast') throw new PebbleError('BAD_REQUEST', 'mode must be atomic or fast');
    return v;
  }

  private async coordGet(req: Request): Promise<Record<string, unknown>> {
    const key = this.checkKey(req.key);
    const view = this.view;
    const cfg = view.current.config;
    const r = this.level(req.r, cfg.r, 'r');
    const w = this.level(req.w, cfg.w, 'w');
    const mode = this.mode(req.mode);
    const list = view.readList(key);
    const q = await awaitQuorum(list, (id) => this.readFrom(id, key), [{ nodes: list, need: r }]);
    let best: Rec | null = null;
    for (const rec of q.results.values()) if (rec && (!best || cmpVersion(rec, best) > 0)) best = rec;
    const fresh = new Set<string>();
    if (best) {
      for (const [id, rec] of q.results) if (rec && cmpVersion(rec, best) === 0) fresh.add(id);
      if (mode === 'atomic') {
        // ABD write-back: before answering, make sure a write quorum holds what we return, so no
        // later read can return something older.
        const sets = view.writeSets(key, w);
        if (!satisfied(sets, fresh)) {
          const targets = [...new Set(sets.flatMap((s) => s.nodes))].filter((id) => !fresh.has(id));
          const b = best;
          await awaitQuorum(targets, (id) => this.writeTo(id, b, true), sets, fresh);
          this.counters.writeBacks++;
          for (const id of targets) fresh.add(id);
        }
      }
      const b = best;
      // Background read repair: replicas that answered late, or with something older.
      q.settled.then(({ results }) => {
        for (const [id, rec] of results) {
          if (fresh.has(id) || (rec && cmpVersion(rec, b) >= 0)) continue;
          this.counters.readRepairs++;
          this.writeTo(id, b, false).catch(() => {});
        }
      });
    }
    if (!best || best.value === null) return { found: false, version: best ? { ts: best.ts, node: best.node } : null };
    return { found: true, value: best.value, version: { ts: best.ts, node: best.node } };
  }

  private async coordPut(req: Request, del: boolean): Promise<Record<string, unknown>> {
    const key = this.checkKey(req.key);
    let value: string | null = null;
    if (!del) {
      if (typeof req.value !== 'string') throw new PebbleError('BAD_REQUEST', 'value must be a string');
      if (Buffer.byteLength(req.value) > VALUE_MAX) throw new PebbleError('TOO_LARGE', `value longer than ${VALUE_MAX} bytes`);
      value = req.value;
    }
    const view = this.view;
    const cfg = view.current.config;
    const w = this.level(req.w, cfg.w, 'w');
    const r = this.level(req.r, cfg.r, 'r');
    const mode = this.mode(req.mode);
    let ts: number;
    if (mode === 'atomic') {
      // Phase 1: learn the highest version a read quorum holds, and go above it.
      const list = view.readList(key);
      const q = await awaitQuorum(list, (id) => this.readFrom(id, key, true), [{ nodes: list, need: r }]);
      let maxTs = 0;
      for (const rec of q.results.values()) if (rec && rec.ts > maxTs) maxTs = rec.ts;
      ts = this.hlc.after(maxTs);
    } else {
      ts = this.hlc.now();
    }
    const rec: Rec = { key, value, ts, node: this.id };
    const sets = view.writeSets(key, w);
    const targets = [...new Set(sets.flatMap((s) => s.nodes))];
    await awaitQuorum(targets, (id) => this.writeTo(id, rec, true), sets);
    const version: Version = { ts, node: this.id };
    return { version };
  }

  /** Each replica's current version of a key (dashboard and drills; not a consistent read). */
  private async inspect(key: string): Promise<Record<string, unknown>> {
    const nodes = [...new Set(this.view.writeSets(key, 1).flatMap((s) => s.nodes))];
    const replicas = await Promise.all(
      nodes.map(async (id) => {
        try {
          const rec = await this.readFrom(id, key);
          return { node: id, rec };
        } catch (e) {
          return { node: id, error: (e as Error).message };
        }
      }),
    );
    return { key, token: keyToken(key), readList: this.view.readList(key), replicas };
  }

  status(): Record<string, unknown> {
    const ops: Record<string, unknown> = {};
    for (const [k, l] of Object.entries(this.lat)) ops[k] = { count: l.count, errors: l.errors, ...l.percentiles() };
    const mem = process.memoryUsage();
    return {
      id: this.id,
      pid: process.pid,
      uptimeMs: Date.now() - this.started,
      epoch: this.view.epoch,
      phase: this.view.phase,
      ring: { n: this.view.current.config.n, r: this.view.current.config.r, w: this.view.current.config.w, nodes: this.view.current.nodeIds, next: this.view.next?.nodeIds ?? null },
      mode: this.defaultMode,
      peers: this.detector.snapshot(),
      hints: { enabled: this.hints.enabled, pending: this.hints.counts(), total: this.hints.total(), stored: this.hints.stored, delivered: this.hints.delivered },
      storage: this.engine.stats(),
      ops,
      counters: this.counters,
      rssBytes: mem.rss,
      heapBytes: mem.heapUsed,
    };
  }
}
