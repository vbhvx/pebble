// Crash drill: repeated kill -9 rounds under write load, with and without a torn WAL tail and a
// simulated power cut, on one node and on the coordinator of a three-node cluster.
// Writes bench/results/drill-crash.{json,md}. Ports 6540-6544.
import { crashRound, type CrashRoundResult } from '../src/testkit/crash.ts';
import { machine, table, writeResults } from './lib/results.ts';

const ROUNDS = Number(process.env.ROUNDS ?? 5);
const scenarios: { name: string; nodes: 1 | 3; torn?: boolean; powerLoss?: boolean; fsync: 'sync' | 'periodic'; memtableBytes?: number }[] = [
  { name: 'kill -9', nodes: 1, fsync: 'sync' },
  { name: 'kill -9 + torn WAL tail', nodes: 1, torn: true, fsync: 'sync' },
  { name: 'kill -9 + power cut (WAL cut to last fsync)', nodes: 1, powerLoss: true, fsync: 'sync', memtableBytes: 4 << 20 },
  { name: 'kill -9 + power cut (WAL cut to last fsync)', nodes: 1, powerLoss: true, fsync: 'periodic', memtableBytes: 4 << 20 },
  { name: 'kill -9 of the coordinator, 3 nodes R=W=2', nodes: 3, fsync: 'sync' },
];

const all: (CrashRoundResult & { scenario: string })[] = [];
const rows: (string | number)[][] = [];
for (const s of scenarios) {
  const rs: CrashRoundResult[] = [];
  for (let i = 0; i < ROUNDS; i++) {
    const killAfterMs = 300 + Math.floor(Math.random() * 900);
    const r = await crashRound({ basePort: 6540, nodes: s.nodes, torn: s.torn, powerLoss: s.powerLoss, fsync: s.fsync, killAfterMs, memtableBytes: s.memtableBytes });
    rs.push(r);
    all.push({ ...r, scenario: s.name });
    console.log(`${s.name} [${s.fsync}] round ${i + 1}: acked ${r.acked}, lost ${r.lost}, wrong ${r.wrong}, in flight ${r.inFlightAtKill} (${r.inFlightFound} landed)${r.lost ? `, oldest lost write acked ${r.lossWindowMs} ms before the kill` : ''}`);
  }
  const sum = (f: (r: CrashRoundResult) => number) => rs.reduce((a, r) => a + f(r), 0);
  rows.push([
    s.name,
    s.fsync,
    rs.length,
    sum((r) => r.acked),
    sum((r) => r.lost),
    sum((r) => r.wrong),
    s.torn ? `${rs.filter((r) => r.recovery?.truncated).length}/${rs.length}` : '-',
    rs.some((r) => r.lost) ? `${Math.max(...rs.map((r) => r.lossWindowMs))} ms` : '-',
  ]);
}

const md = `# Crash drill

${ROUNDS} rounds per row. Eight writers put unique keys through the node that is killed (so it is the
coordinator and a replica of every key) and record each acknowledgement; SIGKILL lands 300-1200 ms in.
Kill rounds use a 256 KiB memtable so kills also land mid-flush; power-cut rounds use the default 4 MiB,
because every flush fsyncs and frequent flushes would shrink the loss window the drill is measuring.
"Power cut" also truncates the active WAL segment to the last offset the node had fsynced (recorded by
\`--debug-sync-marker\`), which is what losing the OS page cache does. Every acknowledged key is then read back.

${table(['Scenario', 'fsync', 'Rounds', 'Writes acknowledged', 'Acknowledged writes lost', 'Wrong values', 'Torn tail cut and reported', 'Loss window (oldest lost write, acked before the kill)'], rows)}

Machine: ${JSON.stringify(machine())}
`;
writeResults('drill-crash', { machine: machine(), rounds: all }, md);
console.log(md);
