// INV-12: replicas converge after a node is down and comes back: by hinted handoff, and with hints
// disabled, by read repair and by anti-entropy repair.
import test from 'node:test';
import assert from 'node:assert/strict';
import { LocalCluster } from '../src/testkit/cluster.ts';
import { RpcClient } from '../src/net/rpc.ts';
import { sleep } from './helpers.ts';

async function digests(c: LocalCluster, ids = ['n1', 'n2', 'n3']): Promise<Record<string, { digest: string; count: number }>> {
  const out: Record<string, { digest: string; count: number }> = {};
  for (const id of ids) {
    const port = Number(c.addr(id).split(':')[1]);
    const rc = new RpcClient('127.0.0.1', port);
    out[id] = (await rc.call('admin.digest', {}, 10000)) as unknown as { digest: string; count: number };
    rc.close();
  }
  return out;
}

async function waitConverged(c: LocalCluster, timeoutMs: number): Promise<number> {
  const t0 = Date.now();
  while (Date.now() - t0 < timeoutMs) {
    const d = await digests(c);
    if (new Set(Object.values(d).map((x) => x.digest)).size === 1) return Date.now() - t0;
    await sleep(100);
  }
  throw new Error(`not converged after ${timeoutMs} ms: ${JSON.stringify(await digests(c))}`);
}

test('hinted handoff: a node down during 2,000 writes has them all within seconds of returning', async (t) => {
  const c = await LocalCluster.start({ basePort: 6510, tag: 'conv' });
  try {
    const cl = c.client(['n1', 'n2']);
    for (let i = 0; i < 200; i++) await cl.put(`pre:${i}`, 'x');
    await c.kill('n3');
    await Promise.all(Array.from({ length: 8 }, async (_, w) => {
      for (let i = w; i < 2000; i += 8) await cl.put(`down:${i}`, `v${i}`);
    }));
    const st1 = (await c.client(['n1']).status()) as { hints: { total: number } };
    const st2 = (await c.client(['n2']).status()) as { hints: { total: number } };
    // At least one hint per write n3 missed; a slow ack before the kill (500 ms replica timeout
    // under a loaded machine) can add a harmless extra one.
    assert.ok(st1.hints.total + st2.hints.total >= 2000, `${st1.hints.total + st2.hints.total} hints for 2,000 missed writes`);
    const d = await digests(c, ['n1', 'n2']);
    assert.equal(d.n1.digest, d.n2.digest);
    await c.startNode('n3');
    const ms = await waitConverged(c, 10000);
    const after = await digests(c);
    assert.equal(after.n3.count, 2200);
    const h = (await c.client(['n1']).status()) as { hints: { total: number; delivered: number } };
    assert.equal(h.hints.total, 0);
    t.diagnostic(`converged ${ms} ms after n3 restarted`);
  } finally {
    await c.stop();
  }
});

test('without hints: read repair fixes what is read, anti-entropy repair fixes the rest', async () => {
  const c = await LocalCluster.start({ basePort: 6513, tag: 'conv', hints: false });
  try {
    const cl = c.client(['n1', 'n2']);
    await c.kill('n3');
    for (let i = 0; i < 1000; i++) await cl.put(`k:${i}`, `v${i}`);
    await c.startNode('n3');
    await c.waitHealthy();
    let d = await digests(c);
    assert.equal(d.n3.count, 0, 'n3 missed everything and no hints exist');
    // Read repair: atomic reads through n3 write back what they return.
    const viaN3 = c.client(['n3']);
    for (let i = 0; i < 100; i++) assert.equal((await viaN3.get(`k:${i}`)).value, `v${i}`);
    await sleep(200);
    d = await digests(c);
    assert.ok(d.n3.count >= 100, `read repair gave n3 ${d.n3.count} keys`);
    // Anti-entropy: one repair pass from each node.
    for (const id of ['n1', 'n2', 'n3']) await c.client([id]).call('admin.repair', {}, 60000);
    d = await digests(c);
    assert.equal(new Set(Object.values(d).map((x) => x.digest)).size, 1, JSON.stringify(d));
    assert.equal(d.n3.count, 1000);
  } finally {
    await c.stop();
  }
});

test('repair also carries deletes (tombstones) and newer versions both ways', async () => {
  const c = await LocalCluster.start({ basePort: 6516, tag: 'conv', hints: false });
  try {
    const cl = c.client(['n1']);
    for (let i = 0; i < 300; i++) await cl.put(`k:${i}`, 'old');
    await c.kill('n2');
    for (let i = 0; i < 100; i++) await cl.del(`k:${i}`);
    for (let i = 100; i < 200; i++) await cl.put(`k:${i}`, 'new');
    await c.startNode('n2');
    await c.waitHealthy();
    await c.client(['n2']).call('admin.repair', {}, 60000);
    const d = await digests(c);
    assert.equal(new Set(Object.values(d).map((x) => x.digest)).size, 1, JSON.stringify(d));
    const viaN2 = c.client(['n2']);
    assert.equal((await viaN2.get('k:5', { r: 1, mode: 'fast' })).found, false);
    assert.equal((await viaN2.get('k:150', { r: 1, mode: 'fast' })).value, 'new');
    assert.equal((await viaN2.get('k:250', { r: 1, mode: 'fast' })).value, 'old');
  } finally {
    await c.stop();
  }
});
