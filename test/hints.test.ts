// INV-12 depends on hints not being lost. Regression for a real bug the convergence drill found:
// replay used to close the writer, await, and only then rename the live file, so a hint added in the
// gap landed on a descriptor whose file was then renamed over or deleted. A write acknowledged by
// W=2 replicas never reached the third and nothing remembered it.
import test from 'node:test';
import assert from 'node:assert/strict';
import { HintStore } from '../src/node/hints.ts';
import { tmpDir } from './helpers.ts';

test('hints added while replays are failing and retrying are all delivered in the end', async () => {
  for (let trial = 0; trial < 10; trial++) {
    const dir = tmpDir('hints');
    const h = new HintStore(dir, 'none');
    let n = 0;
    let stop = false;
    const adds: Promise<void>[] = [];
    const adder = (async () => {
      while (!stop) {
        for (let q = 0; q < 3; q++) {
          const i = n++;
          adds.push(h.add('n3', { key: `k${i}`, value: 'v', ts: i + 1, node: 'n1' }));
        }
        await new Promise((r) => setTimeout(r, 1));
      }
      await Promise.all(adds);
    })();
    for (let j = 0; j < 6; j++) {
      await new Promise((r) => setTimeout(r, 5));
      await h.replay('n3', async () => {
        throw new Error('peer down');
      }).catch(() => {});
    }
    stop = true;
    await adder;
    const got = new Set<string>();
    const delivered = await h.replay('n3', async (recs) => {
      for (const r of recs) got.add(r.key);
    });
    assert.equal(got.size, n, `trial ${trial}: ${n} hints added, ${got.size} delivered`);
    assert.equal(delivered, n);
    assert.equal(h.total(), 0);
    await h.close();
  }
});

test('hints survive a restart of the holder and are counted again', async () => {
  const dir = tmpDir('hints-restart');
  const a = new HintStore(dir, 'sync');
  for (let i = 0; i < 20; i++) await a.add('n2', { key: `k${i}`, value: 'v', ts: i + 1, node: 'n1' });
  await a.replay('n2', async () => {
    throw new Error('down');
  }).catch(() => {});
  for (let i = 20; i < 30; i++) await a.add('n2', { key: `k${i}`, value: 'v', ts: i + 1, node: 'n1' });
  await a.close();
  const b = new HintStore(dir, 'sync');
  assert.equal(b.total(), 30);
  const keys: string[] = [];
  await b.replay("n2", async (recs) => { keys.push(...recs.map((r) => r.key)); });
  assert.equal(keys.length, 30);
  assert.equal(new Set(keys).size, 30);
});
