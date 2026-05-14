// INV-3: for random sequences of put, delete, flush, compaction, clean reopen and crash reopen, the
// engine answers every get and scan exactly like a last-writer-wins model. INV-10: applying records
// out of order or twice changes nothing.
import test from 'node:test';
import assert from 'node:assert/strict';
import { Engine } from '../src/storage/engine.ts';
import { type Rec, newer } from '../src/storage/record.ts';
import { tmpDir, rng } from './helpers.ts';

class Model {
  m = new Map<string, Rec>();
  apply(r: Rec) {
    if (newer(r, this.m.get(r.key))) this.m.set(r.key, r);
  }
}

function same(a: Rec | undefined, b: Rec | undefined): boolean {
  if (!a || !b) return a === b;
  return a.key === b.key && a.value === b.value && a.ts === b.ts && a.node === b.node;
}

async function run(seed: number, ops: number, worker: boolean) {
  const r = rng(seed);
  const dir = tmpDir('prop');
  const opts = { fsync: 'none' as const, memtableBytes: 3000, compactAt: 3, compactionWorker: worker, tombstoneGraceMs: Infinity };
  let e = await Engine.open(dir, opts);
  const model = new Model();
  const keys = Array.from({ length: 40 }, (_, i) => `key:${i}${i % 7 === 0 ? ':ünï' : ''}`);
  const nodes = ['n1', 'n2', 'n3'];
  let clock = 1000;
  const counts = { put: 0, del: 0, get: 0, scan: 0, flush: 0, compact: 0, reopen: 0, crash: 0, dup: 0 };
  const history: Rec[] = [];
  for (let i = 0; i < ops; i++) {
    const x = r();
    if (x < 0.45) {
      // Timestamps sometimes go backwards (a late replica write) and sometimes tie (node id decides).
      const ts = r() < 0.2 ? Math.max(1, clock - Math.floor(r() * 50)) : (clock += 1 + Math.floor(r() * 3));
      const rec: Rec = { key: keys[Math.floor(r() * keys.length)], value: `v${i}-${'x'.repeat(Math.floor(r() * 60))}`, ts, node: nodes[Math.floor(r() * 3)] };
      await e.apply(rec);
      model.apply(rec);
      history.push(rec);
      counts.put++;
    } else if (x < 0.55) {
      const rec: Rec = { key: keys[Math.floor(r() * keys.length)], value: null, ts: (clock += 1), node: nodes[Math.floor(r() * 3)] };
      await e.apply(rec);
      model.apply(rec);
      history.push(rec);
      counts.del++;
    } else if (x < 0.6 && history.length) {
      // Duplicate delivery of an old record (hint + repair + retry): must be a no-op.
      const rec = history[Math.floor(r() * history.length)];
      await e.apply(rec);
      model.apply(rec);
      counts.dup++;
    } else if (x < 0.8) {
      const k = keys[Math.floor(r() * keys.length)];
      assert.ok(same(e.get(k), model.m.get(k)), `seed ${seed} op ${i}: get ${k} = ${JSON.stringify(e.get(k))}, model ${JSON.stringify(model.m.get(k))}`);
      counts.get++;
    } else if (x < 0.85) {
      const got = [...e.scan()];
      const want = [...model.m.values()].sort((a, b) => (a.key < b.key ? -1 : 1));
      assert.equal(got.length, want.length, `seed ${seed} op ${i}: scan length`);
      for (let j = 0; j < got.length; j++) assert.ok(same(got[j], want[j]), `seed ${seed} op ${i}: scan[${j}]`);
      counts.scan++;
    } else if (x < 0.9) {
      await e.flush();
      counts.flush++;
    } else if (x < 0.94) {
      await e.compact();
      counts.compact++;
    } else if (x < 0.97) {
      await e.close();
      e = await Engine.open(dir, opts);
      counts.reopen++;
    } else {
      // Crash: abandon the engine without closing (every apply above was awaited, so it is in the
      // OS's hands, as after kill -9) and recover from the files.
      await e.crashForTest();
      e = await Engine.open(dir, opts);
      counts.crash++;
    }
  }
  for (const k of keys) assert.ok(same(e.get(k), model.m.get(k)), `seed ${seed} final ${k}`);
  await e.close();
  return counts;
}

test('engine matches the LWW model: 40 seeds x 400 ops (inline compaction)', async () => {
  const total: Record<string, number> = {};
  for (let seed = 1; seed <= 40; seed++) {
    const c = await run(seed, 400, false);
    for (const [k, v] of Object.entries(c)) total[k] = (total[k] ?? 0) + v;
  }
  assert.ok(total.flush > 100 && total.compact > 100 && total.crash > 100, JSON.stringify(total));
});

test('engine matches the LWW model with compaction in a worker thread: 5 seeds x 300 ops', async () => {
  for (let seed = 100; seed < 105; seed++) await run(seed, 300, true);
});
