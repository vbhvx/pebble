// Rebalance drill: 3 -> 4 -> 5 nodes with 20,000 keys loaded and a recorded atomic-mode workload
// running through both changes. Checks: streamed counts against the ring's prediction, exact final
// placement, every key readable, and the recorded history against the linearizability checker.
// Writes bench/results/drill-rebalance.{json,md}. Ports 6580-6584.
import { LocalCluster } from '../src/testkit/cluster.ts';
import { runWorkload } from '../src/testkit/workload.ts';
import { checkHistory } from '../src/check/linearizability.ts';
import { addNode, type AddNodeReport } from '../src/client/admin.ts';
import { Ring, gainedReplicas, type RingConfig } from '../src/ring/ring.ts';
import { RpcClient } from '../src/net/rpc.ts';
import { machine, table, writeResults } from './lib/results.ts';

const KEYS = Number(process.env.KEYS ?? 20000);
const c = await LocalCluster.start({ basePort: 6580, tag: 'rebal', fsync: 'periodic' });
const rows: (string | number)[][] = [];
const reports: AddNodeReport[] = [];
const checks: Record<string, unknown>[] = [];
try {
  const cl = c.client();
  const pre = Array.from({ length: KEYS }, (_, i) => `user:${i}`);
  for (let i = 0; i < pre.length; i += 200) await Promise.all(pre.slice(i, i + 200).map((k) => cl.put(k, `profile-${k}`)));
  let cfg: RingConfig = c.config;
  for (const [id, port] of [['n4', 6583], ['n5', 6584]] as const) {
    const info = c.defineExtraNode(id, port);
    await c.startNode(id);
    const members = cfg.nodes.map((n) => n.id);
    // A recorded workload through the old members while the ring changes.
    const work = runWorkload({ cluster: c, nodes: members, clientsPerNode: 2, durationMs: 6000, keys: 10, keyPrefix: `rb-${id}` });
    await new Promise((r) => setTimeout(r, 1000));
    const report = await addNode({ host: '127.0.0.1', port: 6580 }, info, (p) => process.stdout.write(`  ${id}: ${p}\n`));
    reports.push(report);
    const res = await work;
    const check = checkHistory(res.checkable);
    const before = new Ring(cfg);
    const after = new Ring(report.config);
    const predicted = pre.filter((k) => gainedReplicas(before, after, k).includes(id)).length;
    const sentPerNode = Object.fromEntries(Object.entries(report.streamed).map(([n, s]) => [n, s.sent[id] ?? 0]));
    const others = Object.values(report.streamed).flatMap((s) => Object.keys(s.sent)).filter((t) => t !== id);
    // Placement: every node holds exactly the user:* keys whose new list includes it.
    let misplaced = 0;
    for (const n of report.config.nodes) {
      const rc = new RpcClient('127.0.0.1', n.port);
      const held = new Set(((await rc.call('admin.keys', {}, 60000)).keys as string[]).filter((k) => k.startsWith('user:')));
      rc.close();
      const expected = pre.filter((k) => after.preferenceList(k).includes(n.id));
      misplaced += Math.abs(held.size - expected.length) + expected.filter((k) => !held.has(k)).length;
    }
    let unreadable = 0;
    const reader = c.client([id]);
    for (let i = 0; i < pre.length; i += 200) {
      const got = await Promise.all(pre.slice(i, i + 200).map((k) => reader.get(k)));
      got.forEach((g, j) => {
        if (g.value !== `profile-${pre[i + j]}`) unreadable++;
      });
    }
    const errors = res.history.filter((h) => h.status !== 'ok').length;
    rows.push([
      `${cfg.nodes.length} -> ${report.config.nodes.length}`,
      predicted,
      `${(predicted / KEYS * 100).toFixed(1)}%`,
      Object.entries(sentPerNode).map(([n, v]) => `${n} ${v}`).join(', '),
      others.length ? `yes: ${others.join(',')}` : 'none',
      Object.entries(report.dropped).map(([n, v]) => `${n} ${v}`).join(', '),
      misplaced,
      unreadable,
      `${res.history.length} ops, ${errors} errors`,
      check.ok ? 'linearizable' : `NOT (${check.violations.length} keys)`,
      Object.entries(report.phaseMs).map(([p, ms]) => `${p} ${ms}`).join(', '),
    ]);
    checks.push({ change: `${cfg.nodes.length}->${report.config.nodes.length}`, predicted, sentPerNode, dropped: report.dropped, misplaced, unreadable, workload: { ops: res.history.length, ok: res.ok, failed: res.failed, byCode: res.byCode }, check: { ok: check.ok, keys: check.keys, ms: check.ms, violations: check.violations } });
    console.log(rows.at(-1)!.join(' | '));
    cfg = report.config;
  }
} finally {
  await c.stop();
}

const md = `# Rebalance drill

A 3-node cluster (N=3, R=W=2, 64 vnodes per node) is loaded with ${KEYS.toLocaleString('en-US')} keys, then grows to 4 and to 5
nodes with \`addNode\` (phases: check, prepare, stream, reads, commit, cleanup). During each change, 2
clients per existing node run a recorded atomic-mode workload (half gets, half puts/deletes) on 10
other keys, which is checked for linearizability afterwards.

"Predicted" is the number of loaded keys whose preference list gains the new node, computed from the
ring alone. Each old replica of such a key streams it (they hold the same keys, so each sends about
the same number; writes landing during the change add a few). "Misplaced" counts loaded keys missing
from a node that should hold them, or held by one that should not, after cleanup.

${table(['Change', 'Keys predicted to move', 'Share', 'Records streamed to the new node, per sender', 'Streamed anywhere else', 'Dropped by cleanup', 'Misplaced', 'Unreadable', 'Workload during the change', 'History', 'Phase ms'], rows)}

Machine: ${JSON.stringify(machine())}
`;
writeResults('drill-rebalance', { machine: machine(), keys: KEYS, reports, checks }, md);
console.log(md);
