// Consistent hashing with virtual nodes. Pure code (no Node imports): nodes, the CLI and the browser
// dashboard all compute placement with this file, so a key's preference list depends only on the
// key and the ring config (INV-7).
import { murmur3 } from './murmur3.ts';

export interface NodeInfo {
  id: string;
  host: string;
  port: number;
  /** Virtual nodes for this node; defaults to the ring's vnodes. */
  vnodes?: number;
}

export interface RingConfig {
  epoch: number;
  n: number;
  r: number;
  w: number;
  vnodes: number;
  nodes: NodeInfo[];
}

export const TOKEN_SPACE = 2 ** 32;

export function keyToken(key: string): number {
  return murmur3(key);
}

export function vnodeToken(nodeId: string, i: number): number {
  return murmur3(`${nodeId}#${i}`);
}

export function validateConfig(c: RingConfig): string[] {
  const errs: string[] = [];
  const ids = new Set<string>();
  if (!Array.isArray(c.nodes) || c.nodes.length === 0) errs.push('nodes must be a non-empty list');
  for (const n of c.nodes ?? []) {
    if (!/^[a-z0-9-]{1,32}$/.test(n.id)) errs.push(`bad node id ${JSON.stringify(n.id)}`);
    if (ids.has(n.id)) errs.push(`duplicate node id ${n.id}`);
    ids.add(n.id);
    if (!Number.isInteger(n.port) || n.port < 1 || n.port > 65535) errs.push(`bad port for ${n.id}`);
  }
  const count = c.nodes?.length ?? 0;
  if (!Number.isInteger(c.n) || c.n < 1 || c.n > count) errs.push(`n must be 1..${count}`);
  if (!Number.isInteger(c.r) || c.r < 1 || c.r > c.n) errs.push(`r must be 1..n`);
  if (!Number.isInteger(c.w) || c.w < 1 || c.w > c.n) errs.push(`w must be 1..n`);
  if (!Number.isInteger(c.vnodes) || c.vnodes < 1 || c.vnodes > 4096) errs.push('vnodes must be 1..4096');
  if (!Number.isInteger(c.epoch) || c.epoch < 1) errs.push('epoch must be a positive integer');
  return errs;
}

export class Ring {
  readonly tokens: Uint32Array;
  readonly owners: string[];
  readonly nodeIds: string[];

  readonly config: RingConfig;

  constructor(config: RingConfig) {
    this.config = config;
    const points: { t: number; id: string }[] = [];
    for (const node of config.nodes) {
      const v = node.vnodes ?? config.vnodes;
      for (let i = 0; i < v; i++) points.push({ t: vnodeToken(node.id, i), id: node.id });
    }
    points.sort((a, b) => a.t - b.t || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
    this.tokens = Uint32Array.from(points.map((p) => p.t));
    this.owners = points.map((p) => p.id);
    this.nodeIds = config.nodes.map((n) => n.id);
  }

  get n(): number {
    return this.config.n;
  }

  /** Index of the first vnode whose token is >= t (wrapping to 0). */
  private successor(t: number): number {
    let lo = 0;
    let hi = this.tokens.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (this.tokens[mid] < t) lo = mid + 1;
      else hi = mid;
    }
    return lo === this.tokens.length ? 0 : lo;
  }

  /** The first n distinct physical nodes clockwise from the token. */
  preferenceForToken(t: number, n = this.config.n): string[] {
    const out: string[] = [];
    const start = this.successor(t);
    const len = this.tokens.length;
    for (let i = 0; i < len && out.length < n; i++) {
      const id = this.owners[(start + i) % len];
      if (!out.includes(id)) out.push(id);
    }
    return out;
  }

  preferenceList(key: string, n = this.config.n): string[] {
    return this.preferenceForToken(keyToken(key), n);
  }

  replicates(nodeId: string, key: string): boolean {
    return this.preferenceList(key).includes(nodeId);
  }

  node(id: string): NodeInfo | undefined {
    return this.config.nodes.find((n) => n.id === id);
  }

  /**
   * Fraction of the token space each node holds a replica for (sums to n), computed exactly from
   * the vnode arcs: the arc (prev, token] belongs to the preference list starting at token.
   */
  ownership(): Map<string, number> {
    const share = new Map<string, number>(this.nodeIds.map((id) => [id, 0]));
    const len = this.tokens.length;
    for (let i = 0; i < len; i++) {
      const prev = i === 0 ? this.tokens[len - 1] - TOKEN_SPACE : this.tokens[i - 1];
      const arc = (this.tokens[i] - prev) / TOKEN_SPACE;
      if (arc === 0) continue;
      for (const id of this.preferenceForToken(this.tokens[i])) share.set(id, (share.get(id) ?? 0) + arc);
    }
    return share;
  }

  /** Arcs as [start, end] tokens with their preference lists (for the dashboard). */
  arcs(): { start: number; end: number; nodes: string[] }[] {
    const out: { start: number; end: number; nodes: string[] }[] = [];
    const len = this.tokens.length;
    for (let i = 0; i < len; i++) {
      const prev = i === 0 ? this.tokens[len - 1] : this.tokens[i - 1];
      out.push({ start: prev, end: this.tokens[i], nodes: this.preferenceForToken(this.tokens[i]) });
    }
    return out;
  }
}

/** Nodes that a key gains when moving from ring a to ring b (they must receive it). */
export function gainedReplicas(a: Ring, b: Ring, key: string): string[] {
  const before = a.preferenceList(key);
  return b.preferenceList(key).filter((id) => !before.includes(id));
}

/** Nodes that a key loses when moving from ring a to ring b (they may drop it after cleanup). */
export function lostReplicas(a: Ring, b: Ring, key: string): string[] {
  const after = b.preferenceList(key);
  return a.preferenceList(key).filter((id) => !after.includes(id));
}
