// The storage engine of one node: an LSM tree.
//
//   apply(rec) ─► WAL append (group commit, fsync) ─► memtable (visible only once durable, INV-1)
//   memtable over its limit ─► (WAL barrier) rotate WAL, write SSTable, swap MANIFEST, delete old WAL
//   4+ tables ─► full compaction in a worker thread ─► swap MANIFEST, delete inputs when unreferenced
//   get(key) = highest version among memtable and every table that may hold the key
//
// Versions are resolved at read time, so applying a record twice, or out of order, never changes the
// outcome (INV-10): WAL replay, hints, repair and streaming can all repeat safely.
import fs from 'node:fs';
import path from 'node:path';
import { Worker } from 'node:worker_threads';
import { type Rec, encodeRecord, decodeRecord, maxRec } from './record.ts';
import { Memtable } from './memtable.ts';
import { WalWriter, readWalFile, type FsyncPolicy } from './wal.ts';
import { BlockCache, SSTable, writeTable, type TableMeta } from './sstable.ts';
import { compactFiles, mergeSorted, type CompactResult } from './compaction.ts';
import { atomicWriteFile } from './fsutil.ts';
import { Ring, type RingConfig } from '../ring/ring.ts';

export interface EngineOptions {
  fsync?: FsyncPolicy;
  fsyncPeriodMs?: number;
  memtableBytes?: number;
  /** Start a full compaction when this many tables exist. */
  compactAt?: number;
  autoCompact?: boolean;
  /** Run compactions in a worker thread (default) or inline (tests). */
  compactionWorker?: boolean;
  tombstoneGraceMs?: number;
  /** Drills only: keep `<dir>/.synced` = {file, bytes} of the WAL known to be fsynced. */
  syncMarker?: boolean;
  log?: (event: string, data?: Record<string, unknown>) => void;
}

export interface Manifest {
  format: 1;
  nextSeq: number;
  walSeq: number;
  tables: TableMeta[];
}

export interface RecoveryReport {
  tables: number;
  walSegments: number;
  replayed: number;
  truncated: { file: string; atOffset: number; droppedBytes: number; reason: string } | null;
  orphansDeleted: string[];
  ms: number;
}

export class WalCorruptError extends Error {
  readonly file: string;
  readonly offset: number;
  constructor(file: string, offset: number, reason: string) {
    super(`${file}: corrupt write-ahead log (${reason}); records after it cannot be trusted. Run 'pebble check --fix' to cut the log there.`);
    this.name = 'WalCorruptError';
    this.file = file;
    this.offset = offset;
  }
}

const KEY_MAX = 1024;
const VALUE_MAX = 1024 * 1024;

export function validateRecord(r: Rec): string | null {
  if (typeof r.key !== 'string' || r.key.length === 0) return 'key must be a non-empty string';
  if (Buffer.byteLength(r.key) > KEY_MAX) return `key longer than ${KEY_MAX} bytes`;
  if (r.value !== null && typeof r.value !== 'string') return 'value must be a string or null';
  if (r.value !== null && Buffer.byteLength(r.value) > VALUE_MAX) return `value longer than ${VALUE_MAX} bytes`;
  if (!Number.isSafeInteger(r.ts) || r.ts < 0) return 'ts must be a non-negative safe integer';
  if (typeof r.node !== 'string' || Buffer.byteLength(r.node) > 255) return 'bad node id';
  return null;
}

const walName = (seq: number) => `wal-${String(seq).padStart(8, '0')}.log`;
const sstName = (seq: number) => `sst-${String(seq).padStart(8, '0')}.sst`;
const FILE_RE = /^(wal|sst)-(\d+)\.(log|sst)$/;

export function readManifest(dir: string): Manifest | null {
  const file = path.join(dir, 'MANIFEST');
  if (!fs.existsSync(file)) return null;
  const m = JSON.parse(fs.readFileSync(file, 'utf8')) as Manifest;
  if (m.format !== 1) throw new Error(`${file}: unknown manifest format ${String(m.format)}`);
  return m;
}

export class Engine {
  private mem = new Memtable();
  private tables: SSTable[] = [];
  private wal!: WalWriter;
  private manifest!: Manifest;
  private cache = new BlockCache(2048);
  private flushQueued = false;
  private flushWaiters: (() => void)[] = [];
  private compaction: Promise<CompactResult | null> | null = null;
  private closed = false;
  readonly opts: Required<Omit<EngineOptions, 'log'>> & Pick<EngineOptions, 'log'>;
  recovery!: RecoveryReport;
  counters = { applies: 0, gets: 0, flushes: 0, compactions: 0, compactionMs: 0, lastFlushMs: 0, tombstonesDropped: 0, notOwnedDropped: 0 };
  lastCompaction: CompactResult | null = null;

  readonly dir: string;

  private constructor(dir: string, opts: EngineOptions) {
    this.dir = dir;
    this.opts = {
      fsync: opts.fsync ?? 'sync',
      fsyncPeriodMs: opts.fsyncPeriodMs ?? 100,
      memtableBytes: opts.memtableBytes ?? 4 * 1024 * 1024,
      compactAt: opts.compactAt ?? 4,
      autoCompact: opts.autoCompact ?? true,
      compactionWorker: opts.compactionWorker ?? true,
      tombstoneGraceMs: opts.tombstoneGraceMs ?? 24 * 3600 * 1000,
      syncMarker: opts.syncMarker ?? false,
      log: opts.log,
    };
  }

  static async open(dir: string, opts: EngineOptions = {}): Promise<Engine> {
    const e = new Engine(dir, opts);
    e.recover();
    return e;
  }

  private log(event: string, data?: Record<string, unknown>): void {
    this.opts.log?.(event, data);
  }

  private recover(): void {
    const t0 = performance.now();
    fs.mkdirSync(this.dir, { recursive: true });
    const m = readManifest(this.dir) ?? { format: 1, nextSeq: 1, walSeq: 1, tables: [] };
    const live = new Set(m.tables.map((t) => sstName(t.seq)));
    let maxSeq = 0;
    const wals: number[] = [];
    const orphans: string[] = [];
    for (const f of fs.readdirSync(this.dir)) {
      if (f.endsWith('.tmp')) {
        fs.rmSync(path.join(this.dir, f), { force: true });
        orphans.push(f);
        continue;
      }
      const mt = FILE_RE.exec(f);
      if (!mt) continue;
      const seq = Number(mt[2]);
      maxSeq = Math.max(maxSeq, seq);
      if (mt[1] === 'sst' && !live.has(f)) {
        fs.rmSync(path.join(this.dir, f));
        orphans.push(f);
      } else if (mt[1] === 'wal') {
        if (seq < m.walSeq) {
          fs.rmSync(path.join(this.dir, f));
          orphans.push(f);
        } else wals.push(seq);
      }
    }
    for (const t of m.tables) this.tables.push(new SSTable(path.join(this.dir, sstName(t.seq)), t.seq, this.cache));
    wals.sort((a, b) => a - b);
    let replayed = 0;
    let truncated: RecoveryReport['truncated'] = null;
    for (let i = 0; i < wals.length; i++) {
      const file = path.join(this.dir, walName(wals[i]));
      const scan = readWalFile(file);
      for (const p of scan.payloads) {
        let rec: Rec;
        try {
          rec = decodeRecord(p, 0).rec;
        } catch (err) {
          throw new WalCorruptError(file, -1, `a record with a valid checksum does not decode: ${(err as Error).message}`);
        }
        this.mem.put(rec);
        replayed++;
      }
      if (scan.status === 'corrupt' || (scan.status === 'torn' && i < wals.length - 1)) {
        throw new WalCorruptError(file, scan.validEnd, scan.reason ?? 'damage');
      }
      if (scan.status === 'torn') {
        const size = fs.statSync(file).size;
        const fd = fs.openSync(file, 'r+');
        fs.ftruncateSync(fd, scan.validEnd);
        fs.fsyncSync(fd);
        fs.closeSync(fd);
        truncated = { file: path.basename(file), atOffset: scan.validEnd, droppedBytes: size - scan.validEnd, reason: scan.reason ?? '' };
        this.log('wal.truncated', truncated);
      }
    }
    const nextSeq = Math.max(m.nextSeq, maxSeq + 1);
    // Replayed records live only in old segments and the memtable; they stay until the next flush.
    this.manifest = { ...m, nextSeq: nextSeq + 1 };
    this.wal = new WalWriter(path.join(this.dir, walName(nextSeq)), this.opts.fsync, this.opts.fsyncPeriodMs);
    if (this.opts.syncMarker) {
      const marker = path.join(this.dir, '.synced');
      // Plain write, no fsync: it only has to survive a process kill, to tell the drill what a
      // power cut at that moment would have kept.
      this.wal.onSynced = (file, bytes) => {
        // Written whole then renamed, so a kill mid-update leaves the old marker, never half of one.
        fs.writeFileSync(marker + '.next', JSON.stringify({ file: path.basename(file), bytes }));
        fs.renameSync(marker + '.next', marker);
      };
      this.wal.onSynced(this.wal.path, 0);
    }
    this.recovery = { tables: this.tables.length, walSegments: wals.length, replayed, truncated, orphansDeleted: orphans, ms: performance.now() - t0 };
    this.log('engine.recovered', { ...this.recovery });
  }

  private writeManifest(): void {
    this.manifest.tables = this.tables.map((t) => ({ seq: t.seq, count: t.count, minKey: t.minKey, maxKey: t.maxKey, bytes: t.bytes }));
    atomicWriteFile(path.join(this.dir, 'MANIFEST'), JSON.stringify(this.manifest, null, 1), this.durable);
  }

  /** Highest version for the key, including tombstones; undefined if never written. */
  get(key: string): Rec | undefined {
    this.counters.gets++;
    let best = this.mem.get(key);
    for (const t of this.tables) best = maxRec(best, t.get(key));
    return best;
  }

  /** Append to the WAL; once durable, make visible. Resolves after both. */
  async apply(rec: Rec): Promise<void> {
    if (this.closed) throw new Error('engine closed');
    const bad = validateRecord(rec);
    if (bad) throw new Error(bad);
    await this.wal.append(encodeRecord(rec));
    this.mem.put(rec);
    this.counters.applies++;
    this.maybeFlush();
  }

  applyMany(recs: Rec[]): Promise<void> {
    return Promise.all(recs.map((r) => this.apply(r))).then(() => undefined);
  }

  private maybeFlush(): void {
    if (this.mem.bytes >= this.opts.memtableBytes) this.queueFlush();
  }

  private queueFlush(): void {
    if (this.flushQueued) return;
    this.flushQueued = true;
    this.wal.barrier(() => {
      this.flushQueued = false;
      try {
        this.flushNow();
      } finally {
        const ws = this.flushWaiters;
        this.flushWaiters = [];
        for (const w of ws) w();
      }
    });
  }

  /** Force a flush of the memtable (waits for in-flight writes first). */
  flush(): Promise<void> {
    return new Promise((resolve) => {
      this.flushWaiters.push(resolve);
      this.queueFlush();
    });
  }

  private flushNow(): void {
    if (this.mem.size === 0) return;
    const t0 = performance.now();
    const walSeq = this.manifest.nextSeq++;
    this.wal.rotate(path.join(this.dir, walName(walSeq)));
    const seq = this.manifest.nextSeq++;
    const file = path.join(this.dir, sstName(seq));
    writeTable(file, seq, this.mem.sorted(), this.durable);
    this.tables.push(new SSTable(file, seq, this.cache));
    this.manifest.walSeq = walSeq;
    this.writeManifest();
    for (const f of fs.readdirSync(this.dir)) {
      const mt = FILE_RE.exec(f);
      if (mt && mt[1] === 'wal' && Number(mt[2]) < walSeq) fs.rmSync(path.join(this.dir, f), { force: true });
    }
    this.mem = new Memtable();
    this.counters.flushes++;
    this.counters.lastFlushMs = performance.now() - t0;
    this.log('engine.flush', { seq, ms: Math.round(this.counters.lastFlushMs) });
    if (this.opts.autoCompact && this.tables.length >= this.opts.compactAt && !this.compaction) {
      this.compact().catch((e) => this.log('engine.compaction_failed', { error: (e as Error).message }));
    }
  }

  /**
   * Full compaction: merge every current table into one. With owner set, it is a cleanup that keeps
   * only keys the node replicates in that ring. Tombstones older than the grace period are dropped.
   */
  compact(owner?: { ring: RingConfig; node: string }): Promise<CompactResult | null> {
    const run = async (): Promise<CompactResult | null> => {
      const inputs = [...this.tables];
      if (inputs.length === 0 || (inputs.length === 1 && !owner && !this.hasOldTombstones(inputs[0]))) return null;
      for (const t of inputs) t.ref();
      const seq = this.manifest.nextSeq++;
      const output = path.join(this.dir, sstName(seq));
      const job = {
        inputs: inputs.map((t) => ({ file: t.file, seq: t.seq })),
        output,
        seq,
        tombstoneCutoffTs: this.tombstoneCutoff(),
        owner,
        durable: this.durable,
      };
      const t0 = performance.now();
      let res: CompactResult;
      try {
        res = this.opts.compactionWorker ? await runWorker(job) : compactInline(job);
      } catch (e) {
        for (const t of inputs) t.unref();
        fs.rmSync(output, { force: true });
        throw e;
      }
      if (this.closed) {
        for (const t of inputs) t.unref();
        fs.rmSync(output, { force: true });
        return res;
      }
      const done = new Set(inputs);
      this.tables = [...this.tables.filter((t) => !done.has(t)), ...(res.count > 0 ? [new SSTable(output, seq, this.cache)] : [])];
      this.writeManifest();
      if (res.count === 0) fs.rmSync(output, { force: true });
      for (const t of inputs) {
        t.deleteOnClose = true;
        t.unref(); // the compaction's reference
        t.unref(); // the live set's reference
      }
      this.counters.compactions++;
      this.counters.compactionMs += performance.now() - t0;
      this.counters.tombstonesDropped += res.droppedTombstones;
      this.counters.notOwnedDropped += res.droppedNotOwned;
      this.lastCompaction = res;
      this.log('engine.compaction', { inputs: inputs.length, inputRecords: res.inputRecords, output: res.count, droppedTombstones: res.droppedTombstones, droppedNotOwned: res.droppedNotOwned, ms: Math.round(performance.now() - t0) });
      return res;
    };
    const prev = this.compaction ?? Promise.resolve(null);
    const p = prev.catch(() => null).then(run);
    this.compaction = p;
    const clear = () => {
      if (this.compaction === p) this.compaction = null;
    };
    p.then(clear, clear);
    return p;
  }

  /** Under fsync 'none' nothing is fsynced: not the WAL, tables or manifest (tests and CPU-path benchmarks). */
  private get durable(): boolean {
    return this.opts.fsync !== 'none';
  }

  private tombstoneCutoff(): number {
    return Math.max(0, (Date.now() - this.opts.tombstoneGraceMs) * 1024);
  }

  private hasOldTombstones(t: SSTable): boolean {
    return t.minTs < this.tombstoneCutoff();
  }

  /**
   * Ordered snapshot scan of every key (including tombstones), highest version per key. Tables are
   * referenced for the duration, so a compaction finishing mid-scan cannot delete them underneath.
   */
  *scan(): Generator<Rec> {
    const tables = [...this.tables];
    for (const t of tables) t.ref();
    const mem = this.mem.sorted();
    try {
      yield* mergeSorted([mem[Symbol.iterator](), ...tables.map((t) => t.iterate())]);
    } finally {
      for (const t of tables) t.unref();
    }
  }

  /** Highest timestamp stored (a restarted node's clock must not issue versions below it). */
  maxTs(): number {
    return Math.max(this.mem.maxTs, ...this.tables.map((t) => t.maxTs));
  }

  stats() {
    return {
      memtableKeys: this.mem.size,
      memtableBytes: this.mem.bytes,
      tables: this.tables.length,
      tableRecords: this.tables.reduce((s, t) => s + t.count, 0),
      tableBytes: this.tables.reduce((s, t) => s + t.bytes, 0),
      walBytes: this.wal.size,
      walSyncs: this.wal.syncs,
      walBatches: this.wal.batches,
      fsync: this.opts.fsync,
      compacting: this.compaction !== null,
      blockCache: { hits: this.cache.hits, misses: this.cache.misses },
      ...this.counters,
      recovery: this.recovery,
    };
  }

  /** Bytes of the active WAL known to be fsynced (power-loss simulation in drills). */
  walSynced(): { file: string; bytes: number } {
    return { file: path.basename(this.wal.path), bytes: this.wal.syncedSize };
  }

  /**
   * Tests only: stop like a crash. Nothing more is written (no WAL flush, no manifest); a running
   * compaction is waited for and discarded so it cannot touch files a recovering engine now owns,
   * which a real crash guarantees by ending the process.
   */
  async crashForTest(): Promise<void> {
    this.closed = true;
    if (this.compaction) await this.compaction.catch(() => null);
  }

  async close(): Promise<void> {
    if (this.closed) return;
    if (this.compaction) await this.compaction.catch(() => null);
    this.closed = true;
    await this.wal.close();
    for (const t of this.tables) t.unref();
    this.tables = [];
  }
}

interface Job {
  inputs: { file: string; seq: number }[];
  output: string;
  seq: number;
  tombstoneCutoffTs?: number;
  owner?: { ring: RingConfig; node: string };
  durable: boolean;
}

function compactInline(job: Job): CompactResult {
  const ring = job.owner ? new Ring(job.owner.ring) : null;
  const keep = ring && job.owner ? (key: string) => ring.replicates(job.owner!.node, key) : undefined;
  return compactFiles(job.inputs, job.output, job.seq, { tombstoneCutoffTs: job.tombstoneCutoffTs, keep, durable: job.durable });
}

function runWorker(job: Job): Promise<CompactResult> {
  return new Promise((resolve, reject) => {
    const w = new Worker(new URL('./compact-worker.ts', import.meta.url), { workerData: job });
    w.once('message', (m: { ok: boolean; res?: CompactResult; error?: string }) => {
      if (m.ok) resolve(m.res as CompactResult);
      else reject(new Error(m.error));
    });
    w.once('error', reject);
    w.once('exit', (code) => {
      if (code !== 0) reject(new Error(`compaction worker exited with ${code}`));
    });
  });
}
