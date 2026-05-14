// INV-8 and INV-9 on a live cluster: adding a fourth node moves exactly the keys whose preference
// list gains it, every key ends up on exactly its new preference list, and nothing acknowledged is
// lost or unreadable while writes and reads continue through the change.
import test from 'node:test';
import assert from 'node:assert/strict';
import { LocalCluster } from '../src/testkit/cluster.ts';
import { addNode, getRing } from '../src/client/admin.ts';
import { Ring } from '../src/ring/ring.ts';
import { RpcClient } from '../src/net/rpc.ts';

async function keysOn(c: LocalCluster, id: string): Promise<Set<string>> {
  const rc = new RpcClient('127.0.0.1', Number(c.addr(id).split(':')[1]));
  try {
    return new Set((await rc.call('admin.keys', {}, 30000)).keys as string[]);
  } finally {
    rc.close();
  }
}

test('add n4 to a 3-node cluster under load: exact movement, exact final placement, nothing lost', async () => {
  const c = await LocalCluster.start({ basePort: 6532, tag: 'rebal', fsync: 'periodic' });
  try {
    const seedCl = c.client();
    const pre = Array.from({ length: 3000 }, (_, i) => `pre:${i}`);
    for (let i = 0; i < pre.length; i += 100) await Promise.all(pre.slice(i, i + 100).map((k) => seedCl.put(k, `v-${k}`)));
    const n4 = c.defineExtraNode('n4', 6535);
    await c.startNode('n4');

    // Load during the change: 4 writers of fresh keys and 4 readers of acknowledged keys.
    const acked = new Map<string, string>(pre.map((k) => [k, `v-${k}`]));
    const problems: string[] = [];
    let stop = false;
    let writes = 0;
    let reads = 0;
    const load = [
      ...Array.from({ length: 4 }, (_, w) => (async () => {
        const cl = c.client([['n1', 'n2', 'n3', 'n1'][w]]);
        for (let i = 0; !stop; i++) {
          const k = `live:${w}:${i}`;
          try {
            await cl.put(k, `v-${k}`);
            acked.set(k, `v-${k}`);
            writes++;
          } catch (e) {
            problems.push(`put ${k}: ${(e as Error).message}`);
          }
        }
      })()),
      ...Array.from({ length: 4 }, (_, r) => (async () => {
        const cl = c.client([['n2', 'n3', 'n1', 'n3'][r]]);
        while (!stop) {
          const keys = [...acked.keys()];
          const k = keys[Math.floor(Math.random() * keys.length)];
          try {
            const got = await cl.get(k);
            reads++;
            if (got.value !== acked.get(k)) problems.push(`get ${k} returned ${JSON.stringify(got.value)}`);
          } catch (e) {
            problems.push(`get ${k}: ${(e as Error).message}`);
          }
        }
      })()),
    ];
    await new Promise((r) => setTimeout(r, 300));
    const report = await addNode({ host: '127.0.0.1', port: 6532 }, n4);
    await new Promise((r) => setTimeout(r, 300));
    stop = true;
    await Promise.all(load);
    assert.deepEqual(problems, [], 'no errors and no wrong reads during the change');
    assert.ok(writes > 100 && reads > 100, `load ran: ${writes} writes, ${reads} reads`);

    const before = new Ring({ ...report.config, epoch: 1, nodes: report.config.nodes.slice(0, 3) });
    const after = new Ring(report.config);
    const allKeys = [...acked.keys()];
    const gaining = new Set(allKeys.filter((k) => !before.preferenceList(k).includes('n4') && after.preferenceList(k).includes('n4')));
    const gainingPre = pre.filter((k) => gaining.has(k)).length;
    // Movement: each old node sent n4 only keys whose list gained n4: at least all such keys that
    // existed before the change, at most all such keys including those written during it.
    for (const id of ['n1', 'n2', 'n3']) {
      const sent = report.streamed[id].sent;
      assert.deepEqual(Object.keys(sent), ['n4'], `${id} streamed only to n4`);
      assert.ok(sent.n4 >= gainingPre && sent.n4 <= gaining.size, `${id} sent ${sent.n4}, expected ${gainingPre}..${gaining.size}`);
    }
    // Placement: every node holds exactly the keys whose new list contains it.
    for (const id of ['n1', 'n2', 'n3', 'n4']) {
      const held = await keysOn(c, id);
      const expected = allKeys.filter((k) => after.preferenceList(k).includes(id));
      assert.equal(held.size, expected.length, `${id} holds ${held.size}, expected ${expected.length}`);
      for (const k of expected) assert.ok(held.has(k), `${id} is missing ${k}`);
    }
    for (const id of ['n1', 'n2', 'n3']) assert.ok(report.dropped[id] > 0, `${id} dropped keys it no longer replicates`);
    // Every acknowledged key reads back through the new node.
    const viaN4 = c.client(['n4']);
    for (const k of allKeys) assert.equal((await viaN4.get(k)).value, acked.get(k), k);
    // The ring change is persisted: a restarted node keeps epoch 2.
    await c.restart('n2');
    assert.equal((await getRing({ host: '127.0.0.1', port: 6533 })).current.epoch, 2);
  } finally {
    await c.stop();
  }
});

test('a ring change is refused while any node is down, and nothing changes', async () => {
  const c = await LocalCluster.start({ basePort: 6536, tag: 'rebal', fsync: 'periodic' });
  try {
    const n4 = c.defineExtraNode('n4', 6539);
    await c.startNode('n4');
    await c.kill('n3');
    await assert.rejects(addNode({ host: '127.0.0.1', port: 6536 }, n4), /n3: .*unreachable/);
    const r = await getRing({ host: '127.0.0.1', port: 6536 });
    assert.equal(r.phase, 'stable');
    assert.equal(r.current.epoch, 1);
  } finally {
    await c.stop();
  }
});
