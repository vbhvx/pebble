// INV-2: recovery replays a prefix; a torn final record is cut, damage before it refuses to start.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { Engine, WalCorruptError } from '../src/storage/engine.ts';
import { scanFrames, frame } from '../src/storage/wal.ts';
import { encodeRecord, type Rec } from '../src/storage/record.ts';
import { tmpDir } from './helpers.ts';

const rec = (i: number): Rec => ({ key: `k${i}`, value: `value-${i}`, ts: 1000 + i, node: 'n1' });

function walFiles(dir: string): string[] {
  return fs.readdirSync(dir).filter((f) => f.startsWith('wal-')).sort();
}

/** Write records through a real engine, then return the dir and the single non-empty WAL file. */
async function makeWal(n: number): Promise<{ dir: string; file: string; bytes: Buffer }> {
  const dir = tmpDir('wal');
  const e = await Engine.open(dir, { fsync: 'none', autoCompact: false });
  for (let i = 0; i < n; i++) await e.apply(rec(i));
  await e.close();
  const files = walFiles(dir).map((f) => path.join(dir, f)).filter((f) => fs.statSync(f).size > 0);
  assert.equal(files.length, 1);
  return { dir, file: files[0], bytes: fs.readFileSync(files[0]) };
}

test('scanFrames: clean, torn and corrupt classification', () => {
  const a = frame(encodeRecord(rec(1)));
  const b = frame(encodeRecord(rec(2)));
  assert.equal(scanFrames(Buffer.concat([a, b])).status, 'clean');
  assert.equal(scanFrames(Buffer.concat([a, b.subarray(0, 5)])).status, 'torn');
  assert.equal(scanFrames(Buffer.concat([a, Buffer.alloc(100)])).status, 'torn', 'zero-filled tail is torn');
  const flipped = Buffer.from(a);
  flipped[flipped.length - 1] ^= 0xff;
  const mid = scanFrames(Buffer.concat([flipped, b]));
  assert.equal(mid.status, 'corrupt', 'bad frame followed by data is corrupt');
  assert.equal(mid.validEnd, 0);
});

test('WAL cut at every byte of the final record recovers all earlier records', async () => {
  const { dir, file, bytes } = await makeWal(5);
  const lastStart = scanFrames(bytes).payloads.slice(0, 4).reduce((s, p) => s + 8 + p.length, 0);
  for (let cut = lastStart; cut < bytes.length; cut++) {
    fs.writeFileSync(file, bytes.subarray(0, cut));
    for (const f of walFiles(dir)) if (path.join(dir, f) !== file) fs.rmSync(path.join(dir, f));
    const e = await Engine.open(dir, { fsync: 'none', autoCompact: false });
    for (let i = 0; i < 4; i++) assert.equal(e.get(`k${i}`)?.value, `value-${i}`, `cut ${cut}: k${i}`);
    assert.equal(e.get('k4'), undefined, `cut ${cut}: torn record must not appear`);
    if (cut > lastStart) {
      assert.ok(e.recovery.truncated, `cut ${cut}: truncation reported`);
      assert.equal(e.recovery.truncated.atOffset, lastStart);
    }
    await e.close();
    assert.equal(fs.statSync(file).size, lastStart, `cut ${cut}: file truncated to the last whole record`);
  }
});

test('a flipped byte anywhere in the final record is treated as torn', async () => {
  const { dir, file, bytes } = await makeWal(5);
  const lastStart = scanFrames(bytes).payloads.slice(0, 4).reduce((s, p) => s + 8 + p.length, 0);
  for (let i = lastStart; i < bytes.length; i++) {
    const b = Buffer.from(bytes);
    b[i] ^= 0x5a;
    fs.writeFileSync(file, b);
    for (const f of walFiles(dir)) if (path.join(dir, f) !== file) fs.rmSync(path.join(dir, f));
    const e = await Engine.open(dir, { fsync: 'none', autoCompact: false });
    assert.equal(e.get('k3')?.value, 'value-3');
    assert.equal(e.get('k4'), undefined, `byte ${i}`);
    await e.close();
  }
});

test('damage before the final record refuses to start with the offset', async () => {
  const { dir, file, bytes } = await makeWal(5);
  const b = Buffer.from(bytes);
  b[20] ^= 0xff; // inside the first record's payload
  fs.writeFileSync(file, b);
  await assert.rejects(Engine.open(dir, { fsync: 'none' }), (e: unknown) => e instanceof WalCorruptError && /offset 0/.test((e as Error).message));
});

test('group commit: concurrent applies share fsyncs, and every one is durable', async () => {
  const dir = tmpDir('wal');
  const e = await Engine.open(dir, { fsync: 'sync', autoCompact: false });
  await Promise.all(Array.from({ length: 500 }, (_, i) => e.apply(rec(i))));
  const s = e.stats();
  assert.ok(s.walSyncs < 50, `500 concurrent writes used ${s.walSyncs} fsyncs`);
  await e.close();
  const e2 = await Engine.open(dir, { fsync: 'none' });
  for (let i = 0; i < 500; i++) assert.equal(e2.get(`k${i}`)?.value, `value-${i}`);
  await e2.close();
});

test('a record is not visible until its WAL write is durable (INV-1)', async () => {
  const dir = tmpDir('wal');
  const e = await Engine.open(dir, { fsync: 'sync' });
  const p = e.apply(rec(1));
  assert.equal(e.get('k1'), undefined, 'not visible before the fsync completes');
  await p;
  assert.equal(e.get('k1')?.value, 'value-1');
  await e.close();
});
