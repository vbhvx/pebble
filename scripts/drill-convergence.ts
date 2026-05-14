// Convergence drill: a replica is down while writers keep going, then comes back. Measures how
// many hints were stored and how long until every replica's digest matches; then the same with hints
// disabled, where one anti-entropy repair pass has to do it.
// Writes bench/results/drill-convergence.{json,md}. Ports 6510-6512.
import { LocalCluster } from '../src/testkit/cluster.ts';
import { repairAll } from '../src/client/admin.ts';
import { digests, waitConverged } from './lib/digest.ts';
import { machine, table, writeResults } from './lib/results.ts';

const ids = ['n1', 'n2', 'n3'];
const rows: (string | number)[][] = [];
const data: Record<string, unknown>[] = [];
for (const [hints, downMs] of [[true, 1000], [true, 5000], [true, 15000], [false, 5000]] as const) {
  const c = await LocalCluster.start({ basePort: 6510, tag: 'convd', fsync: 'sync', hints });
  try {
    const cl = c.client(['n1', 'n2']);
    let stop = false;
    let writes = 0;
    let errors = 0;
    const writers = Array.from({ length: 8 }, async (_, w) => {
      for (let i = 0; !stop; i++) {
        try {
          await cl.put(`k:${w}:${i % 5000}`, `v${i}`);
          writes++;
        } catch {
          errors++;
        }
      }
    });
    await new Promise((r) => setTimeout(r, 500));
    await c.kill('n3');
    const writesBefore = writes;
    await new Promise((r) => setTimeout(r, downMs));
    const writesWhileDown = writes - writesBefore;
    stop = true;
    await Promise.all(writers);
    const st = await Promise.all(['n1', 'n2'].map((id) => c.client([id]).status()));
    const hintsStored = st.reduce((s, x) => s + (x.hints as { total: number }).total, 0);
    const t0 = performance.now();
    await c.startNode('n3');
    const startMs = Math.round(performance.now() - t0);
    let repairMs = 0;
    let convergedMs: number;
    if (hints) {
      convergedMs = await waitConverged(c, ids);
    } else {
      await c.waitHealthy();
      const t1 = performance.now();
      await repairAll({ host: '127.0.0.1', port: 6510 });
      repairMs = Math.round(performance.now() - t1);
      convergedMs = await waitConverged(c, ids, 1000);
    }
    const d = await digests(c, ids);
    rows.push([hints ? 'hints' : 'no hints, then one repair pass', `${downMs / 1000} s`, writesWhileDown, errors, hintsStored, startMs, hints ? `${convergedMs} ms after start` : `repair took ${repairMs} ms`, d.n3.count]);
    data.push({ hints, downMs, writesWhileDown, errors, hintsStored, startMs, convergedMs, repairMs, digests: d });
    console.log(rows.at(-1)!.join(' | '));
  } finally {
    await c.stop();
  }
}
const md = `# Convergence drill

A 3-node cluster (N=3, R=W=2, fsync sync). Eight writers keep writing (fresh keys) through n1 and n2
while n3 is killed with SIGKILL for the given time, then restarted. "Converged" is the moment all
three nodes' digests (an order-independent hash of every key and version they store) are equal.

${table(['Mechanism', 'n3 down for', 'Writes acknowledged while down', 'Write errors', 'Hints stored on n1+n2', 'n3 restart ms', 'Converged', 'Records on n3 after'], rows)}

With hints, n1 and n2 replay them as soon as their failure detector sees n3 answer again (pings
every 250 ms). Without hints, nothing reaches n3 until it is read (read repair) or repaired; the
last row runs \`repairAll\` (each node compares 256 bucket digests with each peer and exchanges only
differing buckets).

Machine: ${JSON.stringify(machine())}
`;
writeResults('drill-convergence', { machine: machine(), runs: data }, md);
console.log(md);
