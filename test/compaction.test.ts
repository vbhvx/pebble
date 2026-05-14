// INV-4 (compaction preserves visible state), INV-5 (the manifest is the commit point), tombstone
// grace, cleanup filters, and that a worker-thread compaction leaves the event loop free.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { Engine, readManifest } from '../src/storage/engine.ts';
import { Ring, type RingConfig } from '../src/ring/ring.ts';
import type { Rec } from '../src/storage/record.ts';
import { tmpDir, rng } from './helpers.ts';

const base = { fsync: 'none' as const, autoCompact: false, compactionWorker: false, tombstoneGraceMs: Infinity };

async function fill(e: Engine, seed: number, tables: number, perTable: number): Promise<void> {
  const r = rng(seed);
  let ts = 1;
  for (let t = 0; t < tables; t++) {
    for (let i = 0; i < perTable; i++) {
      const key = `k${Math.floor(r() * perTable * 2)}`;
      await e.apply({ key, value: r() < 0.15 ? null : `t${t}-${i}`, ts: r() < 0.1 ? Math.floor(r() * ts) + 1 : ++ts, node: r() < 0.5 ? 'a' : 'b' });
    }
    await e.flush();
  }
}

test('full compaction preserves every get and the scan (INV-4)', async () => {
  for (const seed of [1, 2, 3, 4, 5]) {
    const dir = tmpDir('compact');
    const e = await Engine.open(dir, base);
    await fill(e, seed, 6, 800);
    const before = [...e.scan()];
    assert.equal(e.stats().tables, 6);
    const res = await e.compact();
    assert.ok(res);
    assert.equal(e.stats().tables, 1);
    assert.ok(res.inputRecords > res.count, 'overwritten versions are gone');
    assert.deepEqual([...e.scan()], before);
    for (const r of before) assert.deepEqual(e.get(r.key), r);
    await e.close();
    const e2 = await Engine.open(dir, base);
    assert.deepEqual([...e2.scan()], before, 'and after reopening');
    await e2.close();
  }
});

test('tombstones survive compaction within the grace period and are dropped after it', async () => {
  const dir = tmpDir('compact');
  const now = Date.now() * 1024;
  const e = await Engine.open(dir, { ...base, tombstoneGraceMs: 60_000 });
  await e.apply({ key: 'old', value: 'v', ts: now - 3_600_000 * 1024, node: 'a' });
  await e.flush();
  await e.apply({ key: 'old', value: null, ts: now - 3_000_000 * 1024, node: 'a' }); // deleted 50 min ago
  await e.apply({ key: 'new', value: 'v', ts: now - 1000, node: 'a' });
  await e.flush();
  await e.apply({ key: 'new', value: null, ts: now, node: 'a' }); // deleted just now
  await e.flush();
  const res = await e.compact();
  assert.equal(res?.droppedTombstones, 1);
  assert.equal(e.get('old'), undefined, 'old tombstone and the value under it are gone');
  assert.equal(e.get('new')?.value, null, 'recent tombstone kept, so a stale replica cannot resurrect the value');
  await e.close();
});

test('crash before the manifest swap: the half-made output is deleted, data intact (INV-5)', async () => {
  const dir = tmpDir('compact');
  const e = await Engine.open(dir, base);
  await fill(e, 9, 3, 300);
  const before = [...e.scan()];
  const m = readManifest(dir)!;
  await e.close();
  // What a crash mid-compaction leaves: a partial output table with the next sequence number.
  const orphan = path.join(dir, `sst-${String(m.nextSeq + 5).padStart(8, '0')}.sst`);
  fs.writeFileSync(orphan, Buffer.alloc(1234, 7));
  fs.writeFileSync(path.join(dir, 'MANIFEST.tmp'), '{"half":');
  const e2 = await Engine.open(dir, base);
  assert.ok(!fs.existsSync(orphan));
  assert.ok(!fs.existsSync(path.join(dir, 'MANIFEST.tmp')));
  assert.deepEqual(e2.recovery.orphansDeleted.sort(), ['MANIFEST.tmp', path.basename(orphan)].sort());
  assert.deepEqual([...e2.scan()], before);
  await e2.close();
});

test('crash after the swap but before inputs were deleted: inputs are deleted on start', async () => {
  const dir = tmpDir('compact');
  const e = await Engine.open(dir, base);
  await fill(e, 11, 3, 300);
  const inputs = fs.readdirSync(dir).filter((f) => f.endsWith('.sst'));
  const copies = inputs.map((f) => [f, fs.readFileSync(path.join(dir, f))] as const);
  await e.compact();
  const before = [...e.scan()];
  await e.close();
  for (const [f, b] of copies) fs.writeFileSync(path.join(dir, f), b); // as if never deleted
  const e2 = await Engine.open(dir, base);
  for (const [f] of copies) assert.ok(!fs.existsSync(path.join(dir, f)), `${f} deleted`);
  assert.deepEqual([...e2.scan()], before);
  await e2.close();
});

test('cleanup compaction keeps exactly the keys this node replicates', async () => {
  const dir = tmpDir('compact');
  const e = await Engine.open(dir, base);
  for (let i = 0; i < 3000; i++) await e.apply({ key: `user:${i}`, value: 'x', ts: i + 1, node: 'a' });
  await e.flush();
  const cfg: RingConfig = { epoch: 2, n: 3, r: 2, w: 2, vnodes: 64, nodes: ['n1', 'n2', 'n3', 'n4'].map((id, i) => ({ id, host: '127.0.0.1', port: 6501 + i })) };
  const ring = new Ring(cfg);
  const expected = Array.from({ length: 3000 }, (_, i) => `user:${i}`).filter((k) => ring.replicates('n2', k));
  const res = await e.compact({ ring: cfg, node: 'n2' });
  assert.equal(res?.count, expected.length);
  assert.equal(res?.droppedNotOwned, 3000 - expected.length);
  assert.deepEqual([...e.scan()].map((r) => r.key).sort(), expected.sort());
  await e.close();
});

test('compaction in a worker keeps the event loop responsive', async () => {
  const dir = tmpDir('compact');
  const e = await Engine.open(dir, { ...base, compactionWorker: true });
  const big = 'v'.repeat(100);
  for (let t = 0; t < 4; t++) {
    const batch: Rec[] = [];
    for (let i = 0; i < 40000; i++) batch.push({ key: `key:${(i * 7919 + t) % 60000}`, value: big, ts: t * 100000 + i + 1, node: 'a' });
    await e.applyMany(batch);
    await e.flush();
  }
  let maxGap = 0;
  let last = performance.now();
  const timer = setInterval(() => {
    const now = performance.now();
    maxGap = Math.max(maxGap, now - last);
    last = now;
  }, 2);
  const t0 = performance.now();
  await e.compact();
  const ms = performance.now() - t0;
  clearInterval(timer);
  assert.ok(ms > 100, `compaction took ${ms.toFixed(0)} ms (needs to be long enough to measure)`);
  assert.ok(maxGap < 50, `largest event-loop gap during a ${ms.toFixed(0)} ms compaction: ${maxGap.toFixed(1)} ms`);
  await e.close();
});
