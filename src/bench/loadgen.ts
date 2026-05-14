// Closed-loop load generator: C clients, each with its own connection, each sending one request and
// waiting for the reply before the next. Clients are spread over worker threads so the generator is
// not the bottleneck, and over the given nodes so every node coordinates. Every latency is kept, so
// percentiles are exact.
import { Worker, isMainThread, parentPort, workerData } from 'node:worker_threads';
import { PebbleClient } from '../client/client.ts';

export interface LoadSpec {
  addrs: string[];
  clients: number;
  op: 'get' | 'put';
  durationMs: number;
  warmupMs?: number;
  keyspace: number;
  valueSize: number;
  r?: number;
  w?: number;
  mode?: 'atomic' | 'fast';
  prefix?: string;
}

export interface LoadResult {
  op: string;
  clients: number;
  ops: number;
  errors: number;
  seconds: number;
  opsPerSec: number;
  p50: number;
  p99: number;
  p999: number;
  max: number;
}

interface Job extends LoadSpec {
  clientIds: number[];
}

async function runJob(job: Job): Promise<{ lat: Float64Array; errors: number; ms: number }> {
  const value = 'x'.repeat(job.valueSize);
  const clients = job.clientIds.map((i) => new PebbleClient({ nodes: [job.addrs[i % job.addrs.length]], timeoutMs: 10000 }));
  const lat: number[] = [];
  let errors = 0;
  const t0 = performance.now();
  const measureFrom = t0 + (job.warmupMs ?? 500);
  const end = measureFrom + job.durationMs;
  let started = 0;
  await Promise.all(
    clients.map(async (c, ci) => {
      let i = 0;
      const id = job.clientIds[ci];
      while (performance.now() < end) {
        const k = job.op === 'get' ? `${job.prefix ?? 'bench'}:${(id * 7919 + i * 104729) % job.keyspace}` : `${job.prefix ?? 'bench'}:${id}:${i}`;
        i++;
        const s = performance.now();
        try {
          if (job.op === 'get') await c.get(k, { r: job.r, w: job.w, mode: job.mode });
          else await c.put(k, value, { r: job.r, w: job.w, mode: job.mode });
          if (s >= measureFrom) lat.push(performance.now() - s);
        } catch {
          if (s >= measureFrom) errors++;
        }
        started++;
      }
    }),
  );
  for (const c of clients) c.close();
  return { lat: Float64Array.from(lat), errors, ms: Math.min(performance.now(), end) - measureFrom };
}

if (!isMainThread && workerData?.loadgen) {
  const res = await runJob(workerData.job as Job);
  parentPort!.postMessage(res, [res.lat.buffer as ArrayBuffer]);
}

export async function runLoad(spec: LoadSpec, threads = 4): Promise<LoadResult> {
  const n = Math.min(threads, spec.clients);
  const groups: number[][] = Array.from({ length: n }, () => []);
  for (let i = 0; i < spec.clients; i++) groups[i % n].push(i);
  const parts = await Promise.all(
    groups.map(
      (clientIds) =>
        new Promise<{ lat: Float64Array; errors: number; ms: number }>((resolve, reject) => {
          const w = new Worker(new URL(import.meta.url), { workerData: { loadgen: true, job: { ...spec, clientIds } } });
          w.once('message', resolve);
          w.once('error', reject);
        }),
    ),
  );
  const all = new Float64Array(parts.reduce((s, p) => s + p.lat.length, 0));
  let off = 0;
  for (const p of parts) {
    all.set(p.lat, off);
    off += p.lat.length;
  }
  all.sort();
  const q = (p: number) => (all.length ? all[Math.min(all.length - 1, Math.floor(p * all.length))] : 0);
  const seconds = Math.max(...parts.map((p) => p.ms)) / 1000;
  const r3 = (x: number) => Math.round(x * 1000) / 1000;
  return { op: spec.op, clients: spec.clients, ops: all.length, errors: parts.reduce((s, p) => s + p.errors, 0), seconds: r3(seconds), opsPerSec: Math.round(all.length / seconds), p50: r3(q(0.5)), p99: r3(q(0.99)), p999: r3(q(0.999)), max: r3(all.length ? all[all.length - 1] : 0) };
}
