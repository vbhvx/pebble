// Partition drill: fault proxies isolate n1 from n2 and n3 for 5 s while 2 clients per node run a
// recorded atomic-mode workload. Shows availability per side over time, the history check, and how
// long the replicas take to converge after the heal.
// Writes bench/results/drill-partition.{json,md}. Ports 6520-6531.
import { LocalCluster } from '../src/testkit/cluster.ts';
import { runWorkload } from '../src/testkit/workload.ts';
import { checkHistory } from '../src/check/linearizability.ts';
import { waitConverged } from './lib/digest.ts';
import { machine, table, writeResults } from './lib/results.ts';

const PART_AT = 2000;
const HEAL_AT = 7000;
const END = 10000;
const BUCKET = 500;
const c = await LocalCluster.start({ basePort: 6520, proxyBasePort: 6523, tag: 'partd', fsync: 'sync', replicaTimeoutMs: 300 });
let md = '';
try {
  let healedAt = 0;
  const faults = (async () => {
    await new Promise((r) => setTimeout(r, PART_AT));
    c.partition(['n1'], ['n2', 'n3']);
    await new Promise((r) => setTimeout(r, HEAL_AT - PART_AT));
    c.heal();
    healedAt = performance.now();
  })();
  const res = await runWorkload({ cluster: c, nodes: ['n1', 'n2', 'n3'], durationMs: END, keys: 10, keyPrefix: 'pd', timeoutMs: 1500 });
  await faults;
  const convergedMs = await waitConverged(c, ['n1', 'n2', 'n3']);
  const sinceHeal = Math.round(performance.now() - healedAt);
  const check = checkHistory(res.checkable);
  const rows: (string | number)[][] = [];
  for (let t = 0; t < END; t += BUCKET) {
    const inB = res.history.filter((h) => h.invoke >= t && h.invoke < t + BUCKET);
    const side = (nodes: string[]) => {
      const s = inB.filter((h) => nodes.includes(h.node));
      return `${s.filter((h) => h.status === 'ok').length} ok / ${s.filter((h) => h.status !== 'ok').length} failed`;
    };
    const phase = t < PART_AT ? 'healthy' : t < HEAL_AT ? 'partitioned' : 'healed';
    rows.push([`${t / 1000}-${(t + BUCKET) / 1000} s`, phase, side(['n1']), side(['n2', 'n3'])]);
  }
  md = `# Partition drill

A 3-node cluster (N=3, R=W=2, atomic mode, fsync sync, 300 ms replica timeout) with a fault proxy on
each node-to-node link. 2 clients are pinned to each node. At ${PART_AT / 1000} s the proxies between n1 and
{n2, n3} start holding all traffic (a black hole: connections stay open, nothing is delivered); at
${HEAL_AT / 1000} s they deliver what they held and pass traffic again. Clients reach their own node directly.

Operations by the time they started (ok / failed, per side):

${table(['Window', 'Network', 'Through n1 (minority)', 'Through n2, n3 (majority)'], rows)}

- History: ${res.history.length.toLocaleString('en-US')} operations, ${res.history.filter((h) => h.kind !== 'get' && h.status !== 'ok').length} writes with unknown outcome, checked per key: **${check.ok ? 'linearizable' : 'NOT linearizable'}** (${check.keys} keys, ${Math.round(check.ms)} ms).
- Errors by code: ${JSON.stringify(res.byCode)}.
- Convergence: the workload ran on for ${Math.round((END - HEAL_AT) / 1000)} s after the heal; ${convergedMs} ms after it stopped, all three nodes' digests were equal.

The minority side fails fast once n1's failure detector marks n2 and n3 down (1 s without an answer);
before that its requests wait for the 300 ms replica timeout. The majority side never loses a quorum.

Machine: ${JSON.stringify(machine())}
`;
  writeResults('drill-partition', { machine: machine(), partitionAt: PART_AT, healAt: HEAL_AT, ops: res.history.length, byCode: res.byCode, check: { ok: check.ok, keys: check.keys, ms: check.ms }, timeline: rows, convergedAfterHealMs: sinceHeal }, md);
} finally {
  await c.stop();
}
console.log(md);
