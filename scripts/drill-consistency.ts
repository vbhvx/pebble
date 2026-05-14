// Consistency drill: record histories under faults and check them for linearizability.
// Atomic mode must pass every scenario; the fast-mode rows are the negative control (they are
// expected to fail, which shows that the checker, fed by this workload, can fail).
// Writes bench/results/drill-consistency.{json,md}. Ports 6550-6561.
import { LocalCluster } from '../src/testkit/cluster.ts';
import { runWorkload } from '../src/testkit/workload.ts';
import { checkHistory } from '../src/check/linearizability.ts';
import { machine, table, writeResults } from './lib/results.ts';

const DURATION = Number(process.env.DURATION_MS ?? 12000);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

type Fault = (c: LocalCluster, stopAt: number) => Promise<string[]>;

const none: Fault = async () => [];
const kills: Fault = async (c, stopAt) => {
  const log: string[] = [];
  const t0 = Date.now();
  let i = 0;
  while (Date.now() - t0 < stopAt - 2500) {
    await sleep(1200);
    const id = ['n1', 'n2', 'n3'][i++ % 3];
    await c.kill(id, 'SIGKILL');
    log.push(`kill -9 ${id} at ${Date.now() - t0} ms`);
    await sleep(800);
    await c.startNode(id);
    log.push(`restart ${id} at ${Date.now() - t0} ms`);
  }
  return log;
};
const partitions: Fault = async (c, stopAt) => {
  const log: string[] = [];
  const t0 = Date.now();
  const all = ['n1', 'n2', 'n3'];
  let i = 0;
  while (Date.now() - t0 < stopAt - 3000) {
    await sleep(700);
    const lone = all[i++ % 3];
    c.partition([lone], all.filter((x) => x !== lone));
    log.push(`partition {${lone}} | rest at ${Date.now() - t0} ms`);
    await sleep(2000);
    c.heal();
    log.push(`heal at ${Date.now() - t0} ms`);
  }
  return log;
};

const skew = { n2: ['--clock-skew-ms', '2000'], n3: ['--clock-skew-ms', '-3000'] };

const scenarios: { name: string; mode: 'atomic' | 'fast'; r?: number; w?: number; fault: Fault; faultName: string; nodeArgs?: Record<string, string[]> }[] = [
  { name: 'atomic, no faults', mode: 'atomic', fault: none, faultName: 'none' },
  { name: 'atomic, kill -9 and restart', mode: 'atomic', fault: kills, faultName: 'kill -9 one node every 2 s' },
  { name: 'atomic, partitions', mode: 'atomic', fault: partitions, faultName: 'isolate one node for 2 s, rotating' },
  { name: 'atomic, partitions + clock skew', mode: 'atomic', fault: partitions, faultName: 'partitions; n2 +2 s, n3 -3 s', nodeArgs: skew },
  { name: 'fast R=W=2, no faults', mode: 'fast', fault: none, faultName: 'none' },
  { name: 'fast R=W=2, clock skew', mode: 'fast', fault: none, faultName: 'n2 +2 s, n3 -3 s', nodeArgs: skew },
  { name: 'fast R=W=1, partitions', mode: 'fast', r: 1, w: 1, fault: partitions, faultName: 'isolate one node for 2 s, rotating' },
];

const only = process.env.ONLY;
const results: Record<string, unknown>[] = [];
const rows: (string | number)[][] = [];
for (const s of scenarios) {
  if (only && !s.name.includes(only)) continue;
  const c = await LocalCluster.start({ basePort: 6550, proxyBasePort: 6553, tag: 'lin', fsync: 'periodic', replicaTimeoutMs: 300, nodeArgs: s.nodeArgs });
  try {
    const faultP = s.fault(c, DURATION);
    const res = await runWorkload({ cluster: c, nodes: ['n1', 'n2', 'n3'], durationMs: DURATION, keys: 10, keyPrefix: 'd', mode: s.mode, r: s.r, w: s.w, timeoutMs: 1500 });
    const faultLog = await faultP;
    c.heal();
    const check = checkHistory(res.checkable);
    const unknown = res.history.filter((h) => h.kind !== 'get' && h.status === 'info').length;
    const undecided = check.violations.filter((v) => v.undecided).length;
    const violated = check.violations.filter((v) => !v.undecided).length;
    const verdict = undecided ? 'UNDECIDED' : check.ok ? 'linearizable' : 'NOT linearizable';
    const ok = res.history.filter((h) => h.status === 'ok');
    rows.push([s.name, s.faultName, res.history.length, ok.length, unknown, res.history.filter((h) => h.kind === 'get' && h.status !== 'ok').length, `${violated} of ${check.keys}`, verdict, Math.round(check.ms)]);
    results.push({ scenario: s.name, mode: s.mode, r: s.r ?? 2, w: s.w ?? 2, faults: faultLog, ops: res.history.length, ok: ok.length, unknownWrites: unknown, errors: res.byCode, check: { ok: check.ok, keys: check.keys, explored: check.explored, ms: check.ms, violations: check.violations.map((v) => ({ key: v.key, ops: v.ops, undecided: !!v.undecided, witness: v.witness })) } });
    console.log(`${s.name}: ${res.history.length} ops (${ok.length} ok, ${unknown} unknown writes), ${verdict}${violated ? ` on ${violated}/${check.keys} keys` : ''}, checked in ${Math.round(check.ms)} ms`);
  } finally {
    await c.stop();
  }
}

const example = results.find((r) => !(r.check as { ok: boolean }).ok) as { scenario: string; check: { violations: { key: string; witness: unknown[] }[] } } | undefined;
const md = `# Consistency drill

Each row: a fresh 3-node cluster (N=3) with a fault proxy on every node-to-node link, 6 clients (2
pinned to each node, so every node coordinates), 10 keys, ${DURATION / 1000} s, half gets and half
puts/deletes of unique values. Every operation's invoke and completion time is recorded on one
clock. Puts that fail are "unknown outcome" (they may have reached some replicas), failed gets are
dropped (they observed nothing). The history is checked per key with the Wing-Gong-Lowe search
(\`src/check/linearizability.ts\`). Default R=W=2 unless stated.

${table(['Scenario', 'Faults', 'Ops', 'Completed', 'Writes with unknown outcome', 'Failed gets', 'Keys with a violation', 'Verdict', 'Check ms'], rows)}

Atomic mode is expected to be linearizable in every row. Fast mode is the negative control: it shows
the checker can fail on this workload, and what quorums alone (without ABD's read-before-write and
read write-back) do not guarantee.
${example ? `\nExample violation (${example.scenario}, key \`${example.check.violations[0].key}\`), the operations around the point where no ordering works:\n\n\`\`\`json\n${JSON.stringify(example.check.violations[0].witness?.slice(0, 8), null, 1)}\n\`\`\`\n` : ''}
Machine: ${JSON.stringify(machine())}
`;
if (!only) writeResults('drill-consistency', { machine: machine(), durationMs: DURATION, results }, md);
console.log(md);
