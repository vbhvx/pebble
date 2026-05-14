// Hinted handoff: writes a replica did not acknowledge are kept on the coordinator, one append-only
// file per target (WAL frame format, so a torn tail is handled the same way), and replayed in
// batches when the target answers pings again. Hints never count toward W.
import fs from 'node:fs';
import path from 'node:path';
import { WalWriter, readWalFile, type FsyncPolicy } from '../storage/wal.ts';
import { type Rec, encodeRecord, decodeRecord } from '../storage/record.ts';

export class HintStore {
  readonly dir: string;
  private writers = new Map<string, WalWriter>();
  private pending = new Map<string, number>();
  private replaying = new Set<string>();
  private seq = 0;
  private fsync: FsyncPolicy;
  enabled = true;
  stored = 0;
  delivered = 0;

  constructor(dir: string, fsync: FsyncPolicy) {
    this.dir = dir;
    this.fsync = fsync;
    fs.mkdirSync(dir, { recursive: true });
    for (const f of fs.readdirSync(dir)) {
      const m = /^([a-z0-9-]+)(?:\.\d+)?\.(log|sending)$/.exec(f);
      if (!m) continue;
      const seq = Number(/\.(\d+)\.sending$/.exec(f)?.[1] ?? 0);
      if (seq > this.seq) this.seq = seq;
      const scan = readWalFile(path.join(dir, f));
      this.pending.set(m[1], (this.pending.get(m[1]) ?? 0) + scan.payloads.length);
    }
  }

  counts(): Record<string, number> {
    return Object.fromEntries([...this.pending].filter(([, n]) => n > 0));
  }

  total(): number {
    let n = 0;
    for (const v of this.pending.values()) n += v;
    return n;
  }

  /** Store a hint. Best effort: a failure to store a hint does not fail the client's write. */
  async add(target: string, rec: Rec): Promise<void> {
    if (!this.enabled) return;
    let w = this.writers.get(target);
    if (!w) {
      w = new WalWriter(path.join(this.dir, `${target}.log`), this.fsync);
      this.writers.set(target, w);
    }
    this.pending.set(target, (this.pending.get(target) ?? 0) + 1);
    this.stored++;
    await w.append(encodeRecord(rec));
  }

  /**
   * Deliver every hint for target with send(batch). The live file is renamed to a numbered
   * .sending file in the same tick that its writer is taken out of use, so a hint added while the
   * old writer is still flushing opens a fresh live file and is never renamed or deleted from under
   * an open descriptor (my first version closed the writer, awaited, and only then renamed, and hints
   * added in that gap were silently lost). Files that fail to send stay and are retried in order;
   * sending twice would be harmless anyway, because applying a record is idempotent.
   */
  async replay(target: string, send: (recs: Rec[]) => Promise<void>, batch = 500): Promise<number> {
    if (this.replaying.has(target)) return 0;
    this.replaying.add(target);
    try {
      const live = path.join(this.dir, `${target}.log`);
      const w = this.writers.get(target);
      this.writers.delete(target);
      if (fs.existsSync(live)) fs.renameSync(live, path.join(this.dir, `${target}.${++this.seq}.sending`));
      if (w) await w.close();
      const num = (f: string) => Number(/\.(\d+)\.sending$/.exec(f)?.[1] ?? 0);
      const files = fs
        .readdirSync(this.dir)
        .filter((f) => f === `${target}.sending` || (f.startsWith(`${target}.`) && /^\d+\.sending$/.test(f.slice(target.length + 1))))
        .sort((x, y) => num(x) - num(y));
      let total = 0;
      for (const f of files) {
        const recs = readWalFile(path.join(this.dir, f)).payloads.map((p) => decodeRecord(p, 0).rec);
        for (let i = 0; i < recs.length; i += batch) await send(recs.slice(i, i + batch));
        fs.rmSync(path.join(this.dir, f));
        this.pending.set(target, Math.max(0, (this.pending.get(target) ?? 0) - recs.length));
        this.delivered += recs.length;
        total += recs.length;
      }
      return total;
    } finally {
      this.replaying.delete(target);
    }
  }

  async close(): Promise<void> {
    for (const w of this.writers.values()) await w.close();
    this.writers.clear();
  }
}
