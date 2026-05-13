#!/usr/bin/env node
// pebble-bench: closed-loop load against a running cluster.
//   pebble-bench -h 127.0.0.1:6501,127.0.0.1:6502 -c 32 -d 5 -t put,get [--r 2 --w 2 --mode atomic] [--keys 10000] [--size 100]
import { runLoad } from '../src/bench/loadgen.ts';
import { PebbleClient } from '../src/client/client.ts';

const a = process.argv.slice(2);
const f = (n: string, d?: string) => {
  const i = a.indexOf(n);
  return i >= 0 ? a[i + 1] : d;
};
if (a.includes('--help')) {
  console.log('pebble-bench -h host:port[,host:port] -c clients -d seconds -t put,get [--r N --w N --mode atomic|fast --keys N --size bytes]');
  process.exit(0);
}
const addrs = (f('-h', '127.0.0.1:6501') as string).split(',');
const clients = Number(f('-c', '32'));
const seconds = Number(f('-d', '5'));
const keys = Number(f('--keys', '10000'));
const size = Number(f('--size', '100'));
const opts = { r: f('--r') ? Number(f('--r')) : undefined, w: f('--w') ? Number(f('--w')) : undefined, mode: f('--mode') as 'atomic' | 'fast' | undefined };
for (const op of (f('-t', 'put,get') as string).split(',') as ('get' | 'put')[]) {
  if (op === 'get') {
    const c = new PebbleClient({ nodes: addrs });
    for (let i = 0; i < keys; i += 200) await Promise.all(Array.from({ length: Math.min(200, keys - i) }, (_, j) => c.put(`bench:${i + j}`, 'x'.repeat(size))));
    c.close();
  }
  const r = await runLoad({ addrs, clients, op, durationMs: seconds * 1000, keyspace: keys, valueSize: size, ...opts });
  console.log(`${op.padEnd(4)} c=${clients}: ${r.opsPerSec.toLocaleString('en-US')} ops/s, p50 ${r.p50} ms, p99 ${r.p99} ms, p99.9 ${r.p999} ms, errors ${r.errors}`);
}
process.exit(0);
