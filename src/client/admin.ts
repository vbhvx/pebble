// Cluster administration: adding a node (a ring change in joint-quorum phases) and repair.
// Every phase goes to every node, and the next phase starts only when all of them acknowledged,
// so no two nodes are ever more than one phase apart. Every node must be up to start.
import { RpcClient, PebbleError } from '../net/rpc.ts';
import type { NodeInfo, RingConfig } from '../ring/ring.ts';
import type { RingFile } from '../node/ringstate.ts';

export interface AddNodeReport {
  from: number;
  to: number;
  node: string;
  streamed: Record<string, { scanned: number; sent: Record<string, number> }>;
  dropped: Record<string, number>;
  phaseMs: Record<string, number>;
  config: RingConfig;
}

function conn(n: { host: string; port: number }): RpcClient {
  return new RpcClient(n.host, n.port, 1000);
}

async function onAll<T>(nodes: NodeInfo[], fn: (c: RpcClient, n: NodeInfo) => Promise<T>): Promise<Record<string, T>> {
  const out: Record<string, T> = {};
  await Promise.all(
    nodes.map(async (n) => {
      const c = conn(n);
      try {
        out[n.id] = await fn(c, n);
      } catch (e) {
        throw new PebbleError((e as PebbleError).code ?? 'INTERNAL', `${n.id}: ${(e as Error).message}`);
      } finally {
        c.close();
      }
    }),
  );
  return out;
}

export async function getRing(seed: { host: string; port: number }): Promise<RingFile> {
  const c = conn(seed);
  try {
    return (await c.call('cluster', {}, 3000)).ring as RingFile;
  } finally {
    c.close();
  }
}

export async function addNode(seed: { host: string; port: number }, node: NodeInfo, onPhase: (phase: string, detail?: unknown) => void = () => {}): Promise<AddNodeReport> {
  const ring = await getRing(seed);
  let next: RingConfig;
  if (ring.phase === 'stable') {
    if (ring.current.nodes.some((n) => n.id === node.id)) throw new PebbleError('BAD_REQUEST', `${node.id} is already in the ring (epoch ${ring.current.epoch})`);
    next = { ...ring.current, epoch: ring.current.epoch + 1, nodes: [...ring.current.nodes, node] };
  } else if (ring.next && ring.next.nodes.some((n) => n.id === node.id)) {
    next = ring.next; // resume an interrupted change
  } else {
    throw new PebbleError('WRONG_EPOCH', `a ring change to epoch ${ring.next?.epoch} is already in progress`);
  }
  const old = ring.current.nodes;
  const all = next.nodes;
  const phaseMs: Record<string, number> = {};
  const timed = async <T>(name: string, fn: () => Promise<T>): Promise<T> => {
    const t0 = performance.now();
    onPhase(name);
    const r = await fn();
    phaseMs[name] = Math.round(performance.now() - t0);
    onPhase(`${name} done`, r);
    return r;
  };
  await timed('check', () =>
    onAll(all, async (c) => {
      try {
        return await c.call('ping', {}, 1500);
      } catch (e) {
        throw new PebbleError('UNAVAILABLE', `unreachable (${(e as Error).message}); every node, including the new one, must be up to change the ring`);
      }
    }),
  );
  await timed('prepare', () => onAll(all, (c) => c.call('admin.ring', { action: 'prepare', current: ring.current, next }, 30_000)));
  const streamed = await timed('stream', () => onAll(old, async (c) => (await c.call('admin.ring', { action: 'stream' }, 600_000)) as unknown as { scanned: number; sent: Record<string, number> }));
  await timed('reads', () => onAll(all, (c) => c.call('admin.ring', { action: 'reads' }, 30_000)));
  await timed('commit', () => onAll(all, (c) => c.call('admin.ring', { action: 'commit', epoch: next.epoch }, 30_000)));
  const cleaned = await timed('cleanup', () => onAll(old, async (c) => ((await c.call('admin.ring', { action: 'cleanup' }, 600_000)).dropped as number)));
  return { from: ring.current.epoch, to: next.epoch, node: node.id, streamed, dropped: cleaned, phaseMs, config: next };
}

/** Run anti-entropy repair from every node in turn. */
export async function repairAll(seed: { host: string; port: number }): Promise<Record<string, unknown>> {
  const ring = await getRing(seed);
  const out: Record<string, unknown> = {};
  for (const n of ring.current.nodes) {
    const c = conn(n);
    try {
      out[n.id] = (await c.call('admin.repair', {}, 600_000)).report;
    } catch (e) {
      out[n.id] = { error: (e as Error).message };
    } finally {
      c.close();
    }
  }
  return out;
}
