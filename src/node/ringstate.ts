// The ring a node uses, and the phases of a membership change (joint quorum).
//
//   stable(E)      reads: ring E            writes: ring E
//   joint          reads: ring E            writes: W in ring E AND W in ring E+1
//   joint-reads    reads: ring E+1          writes: W in ring E AND W in ring E+1
//   commit         -> stable(E+1)
//
// The admin moves every node to the next phase only after every node has acknowledged the current
// one, so at any moment two nodes are at most one phase apart, and any read quorum intersects any
// write quorum that a node in an adjacent phase could use.
import fs from 'node:fs';
import path from 'node:path';
import { Ring, type RingConfig, validateConfig } from '../ring/ring.ts';
import { atomicWriteFile } from '../storage/fsutil.ts';

export type Phase = 'stable' | 'joint' | 'joint-reads';

export interface RingFile {
  format: 1;
  phase: Phase;
  current: RingConfig;
  next: RingConfig | null;
}

export interface QuorumSet {
  nodes: string[];
  need: number;
}

export class RingView {
  readonly phase: Phase;
  readonly current: Ring;
  readonly next: Ring | null;
  /** Increments on every change, so in-flight requests can be counted per view. */
  readonly seq: number;

  constructor(file: RingFile, seq: number) {
    this.phase = file.phase;
    this.current = new Ring(file.current);
    this.next = file.next ? new Ring(file.next) : null;
    this.seq = seq;
  }

  get epoch(): number {
    return this.current.config.epoch;
  }

  readRing(): Ring {
    return this.phase === 'joint-reads' && this.next ? this.next : this.current;
  }

  readList(key: string): string[] {
    return this.readRing().preferenceList(key);
  }

  writeSets(key: string, w: number): QuorumSet[] {
    const sets: QuorumSet[] = [{ nodes: this.current.preferenceList(key), need: w }];
    if (this.phase !== 'stable' && this.next) sets.push({ nodes: this.next.preferenceList(key), need: w });
    return sets;
  }

  /** Every node that appears in either ring. */
  members(): string[] {
    const ids = new Set(this.current.nodeIds);
    if (this.next) for (const id of this.next.nodeIds) ids.add(id);
    return [...ids];
  }

  address(id: string): { host: string; port: number } | undefined {
    const n = this.next?.node(id) ?? this.current.node(id);
    return n ? { host: n.host, port: n.port } : undefined;
  }

  toFile(): RingFile {
    return { format: 1, phase: this.phase, current: this.current.config, next: this.next?.config ?? null };
  }
}

export function loadRingFile(dir: string, seed: RingConfig): RingFile {
  const file = path.join(dir, 'ring.json');
  const errs = validateConfig(seed);
  if (errs.length) throw new Error(`bad cluster config: ${errs.join('; ')}`);
  if (fs.existsSync(file)) {
    const saved = JSON.parse(fs.readFileSync(file, 'utf8')) as RingFile;
    if (saved.format !== 1) throw new Error(`${file}: unknown ring format`);
    // The persisted ring wins unless the config file is newer (an operator edited it on purpose).
    if (saved.current.epoch >= seed.epoch) return saved;
  }
  return { format: 1, phase: 'stable', current: seed, next: null };
}

export function saveRingFile(dir: string, f: RingFile, durable = true): void {
  atomicWriteFile(path.join(dir, 'ring.json'), JSON.stringify(f, null, 1), durable);
}
