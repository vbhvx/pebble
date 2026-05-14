// Anti-entropy repair by bucket digests. For a pair of replicas, both hash the keys they should
// both hold into 256 token buckets (XOR and sum of a hash of key + version, both order-independent),
// compare, and exchange records only for buckets that differ. Newer versions win on both sides.
import { setImmediate as yieldLoop } from 'node:timers/promises';
import { murmur3 } from '../ring/murmur3.ts';
import { keyToken } from '../ring/ring.ts';
import { PebbleError } from '../net/rpc.ts';
import { type Rec, newer } from '../storage/record.ts';
import type { PebbleNode } from './node.ts';

export const BUCKETS = 256;
export const bucketOf = (key: string) => keyToken(key) >>> 24;

function sharedWith(node: PebbleNode, peer: string): (key: string) => boolean {
  const ring = node.view.current;
  return (key) => {
    const list = ring.preferenceList(key);
    return list.includes(node.id) && list.includes(peer);
  };
}

function requireStable(node: PebbleNode): void {
  if (node.view.phase !== 'stable') throw new PebbleError('WRONG_EPOCH', 'repair runs only on a stable ring');
}

export async function digestFor(node: PebbleNode, peer: string): Promise<{ xor: number[]; sum: number[]; count: number[] }> {
  requireStable(node);
  const shared = sharedWith(node, peer);
  const xor = new Array<number>(BUCKETS).fill(0);
  const sum = new Array<number>(BUCKETS).fill(0);
  const count = new Array<number>(BUCKETS).fill(0);
  let i = 0;
  for (const r of node.engine.scan()) {
    if (++i % 2000 === 0) await yieldLoop();
    if (!shared(r.key)) continue;
    const b = bucketOf(r.key);
    const h = murmur3(`${r.key}\u0000${r.ts}\u0000${r.node}`);
    xor[b] = (xor[b] ^ h) >>> 0;
    sum[b] = (sum[b] + h) >>> 0;
    count[b]++;
  }
  return { xor, sum, count };
}

export async function scanBuckets(node: PebbleNode, peer: string, buckets: number[]): Promise<Rec[]> {
  requireStable(node);
  const want = new Set(buckets);
  const shared = sharedWith(node, peer);
  const out: Rec[] = [];
  let i = 0;
  for (const r of node.engine.scan()) {
    if (++i % 2000 === 0) await yieldLoop();
    if (want.has(bucketOf(r.key)) && shared(r.key)) out.push(r);
  }
  return out;
}

export async function repairWithPeers(node: PebbleNode): Promise<Record<string, unknown>> {
  requireStable(node);
  const report: Record<string, unknown>[] = [];
  for (const peer of node.view.current.nodeIds) {
    if (peer === node.id) continue;
    if (!node.detector.isUp(peer)) {
      report.push({ peer, skipped: 'down' });
      continue;
    }
    const client = node.peer(peer);
    const remote = (await client.call('r.digest', { peer: node.id }, 60_000)) as unknown as { xor: number[]; sum: number[]; count: number[] };
    const local = await digestFor(node, peer);
    const diff: number[] = [];
    for (let b = 0; b < BUCKETS; b++) {
      if (remote.xor[b] !== local.xor[b] || remote.sum[b] !== local.sum[b] || remote.count[b] !== local.count[b]) diff.push(b);
    }
    let pulled = 0;
    let pushed = 0;
    if (diff.length) {
      const mine = new Map((await scanBuckets(node, peer, diff)).map((r) => [r.key, r]));
      for (let i = 0; i < diff.length; i += 32) {
        const chunk = diff.slice(i, i + 32);
        const theirs = (await client.call('r.scan', { peer: node.id, buckets: chunk }, 60_000)).recs as Rec[];
        const theirMap = new Map(theirs.map((r) => [r.key, r]));
        const pull = theirs.filter((r) => newer(r, mine.get(r.key)));
        if (pull.length) await node.engine.applyMany(pull);
        const chunkSet = new Set(chunk);
        const push = [...mine.values()].filter((r) => chunkSet.has(bucketOf(r.key)) && newer(r, theirMap.get(r.key)));
        for (let j = 0; j < push.length; j += 500) await client.call('r.batch', { recs: push.slice(j, j + 500) }, 30_000);
        pulled += pull.length;
        pushed += push.length;
      }
    }
    report.push({ peer, buckets: BUCKETS, differing: diff.length, pulled, pushed });
  }
  node.counters.repairs++;
  node.log('repair.done', { report });
  return { report };
}
