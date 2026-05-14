// A network partition made by the fault proxies between nodes. INV-11: the minority side cannot
// reach a quorum and fails; the majority side keeps serving. INV-13: the recorded history passes the
// linearizability checker in atomic mode. Negative control: fast mode with R=W=1 under the same
// partition produces stale reads, and the checker reports them. INV-12: after healing, replicas
// converge.
import test from 'node:test';
import assert from 'node:assert/strict';
import { LocalCluster } from '../src/testkit/cluster.ts';
import { runWorkload } from '../src/testkit/workload.ts';
import { checkHistory } from '../src/check/linearizability.ts';
import { RpcClient } from '../src/net/rpc.ts';
import { sleep } from './helpers.ts';

async function digests(c: LocalCluster): Promise<string[]> {
  const out: string[] = [];
  for (const id of ['n1', 'n2', 'n3']) {
    const rc = new RpcClient('127.0.0.1', Number(c.addr(id).split(':')[1]));
    out.push(((await rc.call('admin.digest', {}, 10000)) as { digest: string }).digest);
    rc.close();
  }
  return out;
}

test('partition {n1} | {n2,n3}: majority serves, minority fails, history linearizable, heal converges', async () => {
  const c = await LocalCluster.start({ basePort: 6520, proxyBasePort: 6523, tag: 'part', fsync: 'periodic', replicaTimeoutMs: 300 });
  try {
    const partitionAt = 1500;
    const healAt = 4500;
    const faults = (async () => {
      await sleep(partitionAt);
      c.partition(['n1'], ['n2', 'n3']);
      await sleep(healAt - partitionAt);
      c.heal();
    })();
    const res = await runWorkload({ cluster: c, nodes: ['n1', 'n2', 'n3'], durationMs: 6500, keys: 6, keyPrefix: 'p' });
    await faults;
    // Windows well inside the partition (after the detector has settled on both sides).
    const inside = (h: { invoke: number; complete: number }) => h.invoke > partitionAt + 1200 && h.invoke < healAt - 100;
    const minority = res.history.filter((h) => h.node === 'n1' && inside(h));
    const majority = res.history.filter((h) => h.node !== 'n1' && inside(h));
    assert.ok(minority.length > 0 && minority.every((h) => h.status !== 'ok'), `minority ok ops: ${minority.filter((h) => h.status === 'ok').length}`);
    assert.ok(majority.filter((h) => h.status === 'ok').length > 100, 'majority kept serving');
    assert.ok(res.history.filter((h) => h.invoke > healAt + 1500 && h.node === 'n1' && h.status === 'ok').length > 0, 'n1 serves again after the heal');
    const check = checkHistory(res.checkable);
    assert.ok(check.ok, JSON.stringify(check.violations.slice(0, 1), null, 1));
    // Convergence: hints from both sides drain after the heal.
    let d = await digests(c);
    for (let i = 0; i < 50 && new Set(d).size > 1; i++) {
      await sleep(100);
      d = await digests(c);
    }
    assert.equal(new Set(d).size, 1, `digests ${d}`);
  } finally {
    await c.stop();
  }
});

test('negative control: fast mode with R=W=1 under the same partition is caught by the checker', async () => {
  const c = await LocalCluster.start({ basePort: 6520, proxyBasePort: 6523, tag: 'part', fsync: 'periodic', replicaTimeoutMs: 300 });
  try {
    const faults = (async () => {
      await sleep(800);
      c.partition(['n1'], ['n2', 'n3']);
      await sleep(2500);
      c.heal();
    })();
    const res = await runWorkload({ cluster: c, nodes: ['n1', 'n2', 'n3'], durationMs: 4000, keys: 4, keyPrefix: 'f', mode: 'fast', r: 1, w: 1 });
    await faults;
    const check = checkHistory(res.checkable);
    assert.equal(check.ok, false, 'fast R=W=1 across a partition must show violations');
    assert.ok(check.violations[0].witness!.length > 0);
  } finally {
    await c.stop();
  }
});
