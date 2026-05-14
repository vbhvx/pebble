import { RpcClient } from '../../src/net/rpc.ts';
import type { LocalCluster } from '../../src/testkit/cluster.ts';

export async function digests(c: LocalCluster, ids: string[]): Promise<Record<string, { digest: string; count: number }>> {
  const out: Record<string, { digest: string; count: number }> = {};
  for (const id of ids) {
    const rc = new RpcClient('127.0.0.1', Number(c.addr(id).split(':')[1]));
    try {
      out[id] = (await rc.call('admin.digest', {}, 30000)) as unknown as { digest: string; count: number };
    } finally {
      rc.close();
    }
  }
  return out;
}

/** Poll until all digests are equal; returns ms waited. */
export async function waitConverged(c: LocalCluster, ids: string[], timeoutMs = 60000): Promise<number> {
  const t0 = performance.now();
  while (performance.now() - t0 < timeoutMs) {
    const d = await digests(c, ids);
    if (new Set(Object.values(d).map((x) => x.digest)).size === 1) return Math.round(performance.now() - t0);
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error('did not converge');
}
