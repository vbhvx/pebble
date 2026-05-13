// What an fsync costs on this machine, alone and with three processes syncing at once (three local
// "nodes" share one SSD, unlike three real machines). Explains the put latencies under fsync sync.
// Writes bench/results/fsync.{json,md}.
import fs from 'node:fs';
import { spawn } from 'node:child_process';
import { machine, table, writeResults } from '../scripts/lib/results.ts';

if (process.argv[2] === '--child') {
  const fd = fs.openSync(process.argv[3], 'a');
  const b = Buffer.alloc(150, 1);
  const n = 300;
  const t0 = performance.now();
  for (let i = 0; i < n; i++) {
    fs.writeSync(fd, b);
    fs.fdatasyncSync(fd);
  }
  process.stdout.write(String((performance.now() - t0) / n));
  process.exit(0);
}

const dir = fs.mkdtempSync('/tmp/pebble-fsync-');
const run = (k: number) =>
  Promise.all(
    Array.from({ length: k }, (_, i) =>
      new Promise<number>((resolve) => {
        let out = '';
        const p = spawn(process.execPath, [new URL(import.meta.url).pathname, '--child', `${dir}/f${k}-${i}`]);
        p.stdout.on('data', (d) => (out += d));
        p.on('exit', () => resolve(Number(out)));
      }),
    ),
  );
const rows: (string | number)[][] = [];
const data: Record<string, number[]> = {};
for (const k of [1, 2, 3]) {
  const ms = await run(k);
  data[k] = ms;
  rows.push([k, (ms.reduce((a, b) => a + b, 0) / ms.length).toFixed(2)]);
}
fs.rmSync(dir, { recursive: true, force: true });
const md = `# fsync cost

Each process appends 150 bytes and calls \`fdatasync\` 300 times in a row (Node's fdatasync on macOS
waits for the drive to flush its cache, which durability needs).

${table(['Processes syncing at once', 'ms per append + fdatasync'], rows)}

Three local nodes share one SSD, so their fsyncs queue behind each other. A put under \`fsync: sync\`
waits for W=2 replicas to fsync, which on this machine means waiting in that queue; on three real
machines each replica would sync its own disk in parallel.

Machine: ${JSON.stringify(machine())}
`;
writeResults('fsync', { machine: machine(), msPerSync: data }, md);
console.log(md);
