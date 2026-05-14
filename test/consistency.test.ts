// INV-13: atomic mode is linearizable per key with R + W > N, a static ring, node kills and skewed
// clocks. The same checker, run on fast mode under the same skew, is the negative control (that
// row lives in the consistency drill, where 12 s runs make it reliable; a 6 s test would flake).
import test from 'node:test';
import assert from 'node:assert/strict';
import { LocalCluster } from '../src/testkit/cluster.ts';
import { runWorkload } from '../src/testkit/workload.ts';
import { checkHistory } from '../src/check/linearizability.ts';
import { sleep } from './helpers.ts';

// A machine that stalls for seconds (every core busy, or a node slow to restart) makes the clients time
// out and leaves many writes with unknown outcome, which can exhaust the checker's search budget. That
// is "not decided", never a pass: such an attempt is repeated on a fresh cluster. A decided violation
// fails at once, and three undecided attempts in a row fail with the numbers.
async function attempt(): Promise<{ decided: boolean; message: string }> {
  const c = await LocalCluster.start({
    basePort: 6560,
    proxyBasePort: 6563,
    tag: 'lin',
    fsync: 'periodic',
    replicaTimeoutMs: 300,
    nodeArgs: { n2: ['--clock-skew-ms', '2000'], n3: ['--clock-skew-ms', '-3000'] },
  });
  try {
    const killed: string[] = [];
    const faults = (async () => {
      for (const id of ['n1', 'n3', 'n2']) {
        await sleep(900);
        await c.kill(id, 'SIGKILL');
        killed.push(id);
        await sleep(600);
        await c.startNode(id);
      }
    })();
    const res = await runWorkload({ cluster: c, nodes: ['n1', 'n2', 'n3'], durationMs: 7500, keys: 6, keyPrefix: 'k', timeoutMs: 1500 });
    await faults;
    assert.deepEqual(killed, ['n1', 'n3', 'n2']);
    const unknown = res.history.filter((h) => h.kind !== 'get' && h.status === 'info').length;
    const check = checkHistory(res.checkable);
    const summary = `${res.history.length} operations (${res.ok} ok), ${unknown} writes with unknown outcome, ${JSON.stringify(check.violations.map((v) => ({ key: v.key, ops: v.ops, undecided: !!v.undecided, explored: v.explored })))}`;
    if (check.violations.some((v) => !v.undecided)) {
      assert.fail(`NOT linearizable: ${summary}; witness ${JSON.stringify(check.violations.find((v) => !v.undecided)?.witness?.slice(0, 8))}`);
    }
    if (check.ok && res.ok > 500) {
      assert.ok(res.history.some((h) => h.kind === 'put' && h.status === 'info'), 'the kills should leave some writes with unknown outcome');
      return { decided: true, message: summary };
    }
    return { decided: false, message: summary };
  } finally {
    await c.stop();
  }
}

test('atomic mode under kill -9 and restarts with clock skew (n2 +2 s, n3 -3 s) is linearizable', async () => {
  const seen: string[] = [];
  for (let i = 0; i < 3; i++) {
    const r = await attempt();
    if (r.decided) return;
    seen.push(r.message);
  }
  assert.fail(`three attempts were inconclusive (search budget exhausted or too few operations): ${seen.join(' | ')}`);
});
