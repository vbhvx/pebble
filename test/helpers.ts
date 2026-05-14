import fs from 'node:fs';
import { after } from 'node:test';

/** A fresh mktemp-style directory under /tmp, removed when the test file finishes. */
export function tmpDir(tag = 'test'): string {
  const dir = fs.mkdtempSync(`/tmp/pebble-${tag}-`);
  after(() => fs.rmSync(dir, { recursive: true, force: true }));
  return dir;
}

/** Deterministic PRNG (mulberry32) so a failing property run can be replayed from its seed. */
export function rng(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
