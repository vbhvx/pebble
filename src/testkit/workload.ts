// A recorded workload for the history checker: clients pinned to nodes (so every node coordinates)
// put unique values and get them back on a small set of keys, and every operation is recorded with
// one clock. Puts that error are recorded as "unknown outcome"; gets that error observed nothing.
import { PebbleClient } from '../client/client.ts';
import type { PebbleError } from '../net/rpc.ts';
import type { HistoryOp } from '../check/linearizability.ts';
import type { LocalCluster } from './cluster.ts';

export interface WorkloadOptions {
  cluster: LocalCluster;
  nodes: string[];
  clientsPerNode?: number;
  keys?: number;
  keyPrefix?: string;
  durationMs: number;
  mode?: 'atomic' | 'fast';
  r?: number;
  w?: number;
  readRatio?: number;
  deleteRatio?: number;
  timeoutMs?: number;
  seed?: number;
}

export interface RecordedOp extends HistoryOp {
  node: string;
  error?: string;
}

export interface WorkloadResult {
  history: RecordedOp[];
  /** History rows with failed gets removed (they observed nothing): what the checker gets. */
  checkable: HistoryOp[];
  ok: number;
  failed: number;
  byCode: Record<string, number>;
  ms: number;
}

export async function runWorkload(o: WorkloadOptions): Promise<WorkloadResult> {
  const t0 = performance.now();
  const now = () => performance.now() - t0;
  const history: RecordedOp[] = [];
  const byCode: Record<string, number> = {};
  let seed = o.seed ?? 1;
  const rand = () => {
    seed = (seed * 1103515245 + 12345) & 0x7fffffff;
    return seed / 0x7fffffff;
  };
  let nextId = 0;
  const clients: PebbleClient[] = [];
  const workers: Promise<void>[] = [];
  const perNode = o.clientsPerNode ?? 2;
  const keys = o.keys ?? 8;
  const prefix = o.keyPrefix ?? 'lin';
  o.nodes.forEach((node, ni) => {
    for (let k = 0; k < perNode; k++) {
      const clientId = ni * perNode + k;
      const cl = new PebbleClient({ nodes: [o.cluster.addr(node)], timeoutMs: o.timeoutMs ?? 2000 });
      clients.push(cl);
      workers.push(
        (async () => {
          let seq = 0;
          while (now() < o.durationMs) {
            const key = `${prefix}:${Math.floor(rand() * keys)}`;
            const x = rand();
            const kind: HistoryOp['kind'] = x < (o.readRatio ?? 0.5) ? 'get' : x < (o.readRatio ?? 0.5) + (o.deleteRatio ?? 0.05) ? 'del' : 'put';
            const value = kind === 'put' ? `c${clientId}-${seq++}` : null;
            const op: RecordedOp = { id: nextId++, client: clientId, key, kind, value, invoke: now(), complete: Infinity, status: 'info', node };
            try {
              const opts = { mode: o.mode, r: o.r, w: o.w };
              if (kind === 'get') {
                const r = await cl.get(key, opts);
                op.value = r.found ? (r.value as string) : null;
              } else if (kind === 'put') await cl.put(key, value as string, opts);
              else await cl.del(key, opts);
              op.complete = now();
              op.status = 'ok';
            } catch (e) {
              const code = (e as PebbleError).code ?? 'ERROR';
              byCode[code] = (byCode[code] ?? 0) + 1;
              op.error = code;
              // Do not hammer a node that is down: back off briefly.
              await new Promise((r) => setTimeout(r, 20));
            }
            history.push(op);
          }
        })(),
      );
    }
  });
  await Promise.all(workers);
  for (const c of clients) c.close();
  const checkable = history.filter((h) => !(h.kind === 'get' && h.status !== 'ok'));
  return { history, checkable, ok: history.filter((h) => h.status === 'ok').length, failed: history.filter((h) => h.status !== 'ok').length, byCode, ms: now() };
}
