// One crash round: writers put unique keys and record every acknowledgement; the node is killed
// with SIGKILL at a random moment; optionally a torn record is appended to its newest WAL segment
// (what a crash halfway through an append leaves); the node restarts and every acknowledged key is
// read back. Shared by test/crash.test.ts and scripts/drill-crash.ts.
import fs from 'node:fs';
import path from 'node:path';
import { LocalCluster } from './cluster.ts';
import { RpcClient } from '../net/rpc.ts';

export interface CrashRoundOptions {
  basePort: number;
  nodes?: 1 | 3;
  writers?: number;
  killAfterMs: number;
  torn?: boolean;
  /** Also cut the WAL back to the last fsynced offset, as a power cut would (page cache lost). */
  powerLoss?: boolean;
  fsync?: 'sync' | 'periodic';
  /** Memtable flush threshold; small values make kills land mid-flush, but every flush syncs. */
  memtableBytes?: number;
}

export interface CrashRoundResult {
  nodes: number;
  fsync: string;
  torn: boolean;
  powerLoss: boolean;
  /** The loss window: how long before the kill the oldest lost write was acknowledged. */
  lossWindowMs: number;
  killAfterMs: number;
  acked: number;
  failed: number;
  lost: number;
  wrong: number;
  inFlightAtKill: number;
  inFlightFound: number;
  recovery: { replayed: number; truncated: unknown; ms: number } | null;
  tornBytesAppended: number;
}

export async function crashRound(o: CrashRoundOptions): Promise<CrashRoundResult> {
  const nodes = o.nodes ?? 1;
  const c = await LocalCluster.start({ basePort: o.basePort, nodes, n: nodes, r: nodes === 1 ? 1 : 2, w: nodes === 1 ? 1 : 2, fsync: o.fsync ?? 'sync', tag: 'crash', memtableBytes: o.memtableBytes ?? 256 * 1024, nodeArgs: o.powerLoss ? { n1: ['--debug-sync-marker'] } : undefined });
  try {
    const victim = 'n1';
    const acked = new Map<string, string>();
    const ackedAt = new Map<string, number>();
    const inflight = new Map<string, string>();
    let failed = 0;
    let stop = false;
    // Clients talk to the victim, so it is the coordinator and a replica of every key.
    const cl = c.client([victim], 2000);
    const writers = Array.from({ length: o.writers ?? 8 }, async (_, w) => {
      for (let i = 0; !stop; i++) {
        const key = `w${w}:${i}`;
        const value = `value-${w}-${i}-${'x'.repeat(i % 50)}`;
        inflight.set(key, value);
        try {
          await cl.put(key, value);
          acked.set(key, value);
          ackedAt.set(key, performance.now());
        } catch {
          failed++;
          stop = true;
        } finally {
          inflight.delete(key);
        }
      }
    });
    await new Promise((r) => setTimeout(r, o.killAfterMs));
    const pending = new Map(inflight);
    await c.kill(victim, 'SIGKILL');
    const killedAt = performance.now();
    stop = true;
    await Promise.all(writers);
    let tornBytes = 0;
    if (o.torn) {
      const dataDir = path.join(c.nodeDir(victim), 'data');
      const wal = fs.readdirSync(dataDir).filter((f) => f.startsWith('wal-')).sort().at(-1)!;
      // A frame header promising 200 bytes, followed by only 37 of them.
      const torn = Buffer.alloc(8 + 37, 0xab);
      torn.writeUInt32BE(200, 0);
      fs.appendFileSync(path.join(dataDir, wal), torn);
      tornBytes = torn.length;
    }
    if (o.powerLoss) {
      const dataDir = path.join(c.nodeDir(victim), 'data');
      const m = JSON.parse(fs.readFileSync(path.join(dataDir, '.synced'), 'utf8')) as { file: string; bytes: number };
      fs.truncateSync(path.join(dataDir, m.file), m.bytes);
      for (const f of fs.readdirSync(dataDir)) if (f.startsWith('wal-') && f > m.file) fs.rmSync(path.join(dataDir, f));
    }
    await c.startNode(victim);
    await c.waitHealthy();
    const rc = new RpcClient('127.0.0.1', o.basePort);
    const st = (await rc.call('status')) as { storage: { recovery: CrashRoundResult['recovery'] } };
    rc.close();
    const reader = c.client([victim], 5000);
    let lost = 0;
    let wrong = 0;
    let oldestLost = Infinity;
    const keys = [...acked.keys()];
    for (let i = 0; i < keys.length; i += 64) {
      await Promise.all(keys.slice(i, i + 64).map(async (k) => {
        const r = await reader.get(k);
        if (!r.found) {
          lost++;
          oldestLost = Math.min(oldestLost, ackedAt.get(k)!);
        }
        else if (r.value !== acked.get(k)) wrong++;
      }));
    }
    let inFlightFound = 0;
    for (const [k, v] of pending) {
      const r = await reader.get(k);
      if (r.found && r.value === v) inFlightFound++;
    }
    return { nodes, fsync: o.fsync ?? 'sync', torn: !!o.torn, powerLoss: !!o.powerLoss, lossWindowMs: lost ? Math.round(killedAt - oldestLost) : 0, killAfterMs: o.killAfterMs, acked: acked.size, failed, lost, wrong, inFlightAtKill: pending.size, inFlightFound, recovery: st.storage.recovery, tornBytesAppended: tornBytes };
  } finally {
    await c.stop();
  }
}
