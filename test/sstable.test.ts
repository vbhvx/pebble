// SSTable format: round trip, bloom filter quality, and INV-6 (checksums are always checked).
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { SSTable, writeTable, CorruptError, FOOTER } from '../src/storage/sstable.ts';
import type { Rec } from '../src/storage/record.ts';
import { tmpDir } from './helpers.ts';

function recs(n: number): Rec[] {
  const out: Rec[] = [];
  for (let i = 0; i < n; i++) out.push({ key: `user:${String(i).padStart(6, '0')}`, value: i % 10 === 0 ? null : `value ${i} ✓`, ts: 5000 + i, node: `n${i % 3}` });
  return out;
}

test('round trip: every record by get and in order by iterate', () => {
  const dir = tmpDir('sst');
  const file = path.join(dir, 't.sst');
  const input = recs(5000);
  const meta = writeTable(file, 1, input);
  assert.equal(meta.count, 5000);
  const t = new SSTable(file, 1);
  assert.ok(t.index.length > 10, 'several blocks');
  for (const r of input) assert.deepEqual(t.get(r.key), r);
  assert.deepEqual([...t.iterate()], input);
  assert.equal(t.get('user:'), undefined);
  assert.equal(t.get('zzz'), undefined);
  assert.equal(t.verify(), 5000);
  t.close();
});

test('bloom filter: no false negatives, false positives about 1%', () => {
  const dir = tmpDir('sst');
  const file = path.join(dir, 't.sst');
  writeTable(file, 1, recs(20000));
  const t = new SSTable(file, 1);
  for (let i = 0; i < 20000; i++) assert.ok(t.bloom.mayContain(`user:${String(i).padStart(6, '0')}`));
  let fp = 0;
  for (let i = 0; i < 20000; i++) if (t.bloom.mayContain(`other:${i}`)) fp++;
  assert.ok(fp / 20000 < 0.02, `false positive rate ${(fp / 200).toFixed(2)}%`);
  t.close();
});

test('a flipped byte in a data block is reported, never returned as data', () => {
  const dir = tmpDir('sst');
  const file = path.join(dir, 't.sst');
  writeTable(file, 1, recs(2000));
  const clean = fs.readFileSync(file);
  const t0 = new SSTable(file, 1);
  const { off, len } = t0.index[3];
  t0.close();
  let detected = 0;
  for (let i = off; i < off + len + 4; i += 37) {
    const b = Buffer.from(clean);
    b[i] ^= 0x01;
    fs.writeFileSync(file, b);
    const t = new SSTable(file, 1);
    assert.throws(() => t.block(3), CorruptError);
    assert.throws(() => t.verify(), CorruptError);
    t.close();
    detected++;
  }
  assert.ok(detected > 10);
});

test('damaged footer, index or bloom refuses to open', () => {
  const dir = tmpDir('sst');
  const file = path.join(dir, 't.sst');
  writeTable(file, 1, recs(500));
  const clean = fs.readFileSync(file);
  for (const pos of [clean.length - 1, clean.length - FOOTER + 2, clean.length - FOOTER - 10]) {
    const b = Buffer.from(clean);
    b[pos] ^= 0x10;
    fs.writeFileSync(file, b);
    assert.throws(() => new SSTable(file, 1), CorruptError, `byte ${pos}`);
  }
  fs.writeFileSync(file, clean.subarray(0, 30));
  assert.throws(() => new SSTable(file, 1), CorruptError);
});

test('writer rejects out-of-order keys', () => {
  const dir = tmpDir('sst');
  const input = recs(3);
  assert.throws(() => writeTable(path.join(dir, 'x.sst'), 1, [input[1], input[0]]), /out of order/);
  assert.ok(!fs.existsSync(path.join(dir, 'x.sst')), 'aborted table is removed');
});
