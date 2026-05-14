// Basic cluster behaviour over real processes and sockets, and INV-11 (quorum honesty) with nodes
// killed: W and R count only distinct replicas, and too few gives UNAVAILABLE, never a false OK.
import test, { after, before } from 'node:test';
import assert from 'node:assert/strict';
import { LocalCluster } from '../src/testkit/cluster.ts';
import { PebbleError } from '../src/net/rpc.ts';

let c: LocalCluster;
before(async () => {
  c = await LocalCluster.start({ basePort: 6500, tag: 'basic', fsync: 'sync' });
});
after(async () => {
  await c?.stop();
});

test('put through one node, get through every node', async () => {
  const w = c.client(['n1']);
  const { version } = await w.put('user:7', 'Ada');
  assert.ok(version.ts > 0 && version.node === 'n1');
  for (const id of ['n1', 'n2', 'n3']) {
    const r = await c.client([id]).get('user:7');
    assert.deepEqual(r, { found: true, value: 'Ada', version });
  }
  await w.del('user:7');
  assert.equal((await c.client(['n3']).get('user:7')).found, false);
  assert.equal((await w.get('never-written')).found, false);
});

test('every replica of the preference list holds a written key', async () => {
  const cl = c.client();
  for (let i = 0; i < 50; i++) await cl.put(`k${i}`, `v${i}`);
  for (let i = 0; i < 50; i++) {
    const info = await cl.inspect(`k${i}`);
    const reps = info.replicas as { node: string; rec: { value: string } | null }[];
    assert.equal(reps.length, 3);
    // W=2 acked, the third may still be landing: wait briefly, then all three must hold it.
    for (const rep of reps) if (!rep.rec) await new Promise((r) => setTimeout(r, 50));
  }
  await new Promise((r) => setTimeout(r, 100));
  for (let i = 0; i < 50; i++) {
    const reps = (await cl.inspect(`k${i}`)).replicas as { rec: { value: string } | null }[];
    for (const rep of reps) assert.equal(rep.rec?.value, `v${i}`);
  }
});

test('bad requests are refused with codes', async () => {
  const cl = c.client(['n1']);
  await assert.rejects(cl.put('', 'x'), (e: PebbleError) => e.code === 'BAD_REQUEST');
  await assert.rejects(cl.put('k'.repeat(2000), 'x'), (e: PebbleError) => e.code === 'TOO_LARGE');
  await assert.rejects(cl.put('k', 'x', { w: 4 }), (e: PebbleError) => e.code === 'BAD_REQUEST');
  await assert.rejects(cl.call('nope'), (e: PebbleError) => e.code === 'BAD_REQUEST');
});

test('quorum with nodes killed: 1 down still serves R=W=2; 2 down is UNAVAILABLE; W=3 needs all', async () => {
  const cl = c.client(['n1']);
  await cl.put('q', 'before');
  await c.kill('n3');
  await cl.put('q', 'one-down');
  assert.equal((await cl.get('q')).value, 'one-down');
  await assert.rejects(cl.put('q', 'w3', { w: 3 }), (e: PebbleError) => e.code === 'UNAVAILABLE');
  assert.equal((await cl.get('q', { r: 1 })).found, true);
  await c.kill('n2');
  await assert.rejects(cl.put('q', 'two-down'), (e: PebbleError) => e.code === 'UNAVAILABLE');
  await assert.rejects(cl.get('q'), (e: PebbleError) => e.code === 'UNAVAILABLE');
  // R=1 W=1 still works on the survivor, in fast mode (atomic mode's write-back needs W=1 too).
  await cl.put('q', 'alone', { w: 1, r: 1 });
  assert.equal((await cl.get('q', { r: 1, w: 1 })).value, 'alone');
  await c.startNode('n2');
  await c.startNode('n3');
  await c.waitHealthy();
  await cl.put('q', 'healed', { w: 3 });
  assert.equal((await c.client(['n2']).get('q', { r: 3 })).value, 'healed');
});
