// Benchmark matrix: get and put throughput and latency by client count and replication setting.
// Each setting gets a fresh local cluster (fresh /tmp directories). Writes bench/results/throughput.{json,md}.
// Ports 6570-6574.
import { LocalCluster } from '../src/testkit/cluster.ts';
import { runLoad, type LoadResult } from '../src/bench/loadgen.ts';
import { machine, table, writeResults } from '../scripts/lib/results.ts';

const DURATION = Number(process.env.DURATION_MS ?? 3000);
const CLIENTS = (process.env.CLIENTS ?? '1,8,32,128').split(',').map(Number);
const KEYS = 10000;
const SIZE = 100;

interface Setting {
  name: string;
  nodes: number;
  n: number;
  r: number;
  w: number;
  mode: 'atomic' | 'fast';
  fsync: 'sync' | 'periodic';
}
const settings: Setting[] = [
  { name: '1 node, N=1', nodes: 1, n: 1, r: 1, w: 1, mode: 'fast', fsync: 'sync' },
  { name: 'N=3, R=W=1, fast', nodes: 3, n: 3, r: 1, w: 1, mode: 'fast', fsync: 'sync' },
  { name: 'N=3, R=W=2, fast', nodes: 3, n: 3, r: 2, w: 2, mode: 'fast', fsync: 'sync' },
  { name: 'N=3, R=W=2, atomic (default)', nodes: 3, n: 3, r: 2, w: 2, mode: 'atomic', fsync: 'sync' },
  { name: 'N=3, R=W=2, atomic, fsync periodic', nodes: 3, n: 3, r: 2, w: 2, mode: 'atomic', fsync: 'periodic' },
];
const only = process.env.ONLY;
const results: (LoadResult & { setting: string; fsync: string })[] = [];
const rows: (string | number)[][] = [];
for (const s of settings) {
  if (only && !s.name.includes(only)) continue;
  const c = await LocalCluster.start({ basePort: 6570, nodes: s.nodes, n: s.n, r: s.r, w: s.w, mode: s.mode, fsync: s.fsync, tag: 'bench' });
  try {
    const addrs = c.config.nodes.map((n) => c.addr(n.id));
    const loader = c.client();
    for (let i = 0; i < KEYS; i += 250) await Promise.all(Array.from({ length: 250 }, (_, j) => loader.put(`bench:${i + j}`, 'x'.repeat(SIZE))));
    for (const op of ['put', 'get'] as const) {
      for (const clients of CLIENTS) {
        const r = await runLoad({ addrs, clients, op, durationMs: DURATION, keyspace: KEYS, valueSize: SIZE, prefix: 'bench' });
        results.push({ ...r, setting: s.name, fsync: s.fsync });
        rows.push([s.name, s.fsync, op, clients, r.opsPerSec, r.p50, r.p99, r.errors]);
        console.log(`${s.name} [${s.fsync}] ${op} c=${clients}: ${r.opsPerSec} ops/s p50 ${r.p50} p99 ${r.p99} errors ${r.errors}`);
      }
    }
  } finally {
    await c.stop();
  }
}
const m = machine();
const md = `# Throughput and latency

All processes on one machine: ${m.cpu}, ${m.cores} cores, ${m.memGB} GB, ${m.os}, Node ${m.node}; load average
at start ${(m.loadavg as number[]).join(' / ')} (the machine was shared with other work). Each setting runs a fresh
cluster of real \`pebble-node\` processes over loopback TCP, with data in fresh /tmp directories. The
load generator (\`src/bench/loadgen.ts\`) runs closed-loop clients (each sends one request and waits for
the reply) in 4 worker threads; client i talks to node i mod N, so every node coordinates. Values are
${SIZE} bytes; gets read ${KEYS.toLocaleString('en-US')} preloaded keys, puts write fresh keys. ${DURATION / 1000} s measured per row after 0.5 s
of warm-up; every latency is kept, so percentiles are exact. One run per row.

${table(['Setting', 'fsync', 'Op', 'Clients', 'ops/s', 'p50 ms', 'p99 ms', 'Errors'], rows)}

Machine: ${JSON.stringify(m)}
`;
if (!only) writeResults('throughput', { machine: m, durationMs: DURATION, keys: KEYS, valueSize: SIZE, results }, md);
console.log(md);
