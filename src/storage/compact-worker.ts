// Runs compactFiles off the event loop. Input and output are plain data; an ownership filter is
// rebuilt here from the ring config so the cleanup uses exactly the placement code nodes use.
import { parentPort, workerData } from 'node:worker_threads';
import { compactFiles } from './compaction.ts';
import { Ring, type RingConfig } from '../ring/ring.ts';

interface Job {
  inputs: { file: string; seq: number }[];
  output: string;
  seq: number;
  tombstoneCutoffTs?: number;
  durable: boolean;
  owner?: { ring: RingConfig; node: string };
}

const job = workerData as Job;
try {
  const ring = job.owner ? new Ring(job.owner.ring) : null;
  const keep = ring && job.owner ? (key: string) => ring.replicates(job.owner!.node, key) : undefined;
  const res = compactFiles(job.inputs, job.output, job.seq, { tombstoneCutoffTs: job.tombstoneCutoffTs, keep, durable: job.durable });
  parentPort!.postMessage({ ok: true, res });
} catch (e) {
  parentPort!.postMessage({ ok: false, error: (e as Error).message });
}
