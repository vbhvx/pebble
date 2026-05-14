// The CLIs as a user runs them: pebble get/put/del/locate/status against a live node, and
// pebble check on healthy, torn and corrupt data directories.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { LocalCluster } from '../src/testkit/cluster.ts';
import { Engine } from '../src/storage/engine.ts';
import { tmpDir } from './helpers.ts';

const BIN = path.resolve(import.meta.dirname, '../bin/pebble.ts');
const run = (...args: string[]) => {
  const r = spawnSync(process.execPath, [BIN, ...args], { encoding: 'utf8' });
  return { code: r.status, out: r.stdout + r.stderr };
};

test('pebble get/put/del/locate/inspect/status against a live cluster', async () => {
  const c = await LocalCluster.start({ basePort: 6546, nodes: 1, tag: 'cli', fsync: 'periodic' });
  try {
    const h = ['-h', '127.0.0.1:6546'];
    assert.match(run(...h, 'put', 'city', 'Lisbon').out, /^OK \(version \d+@n1\)/);
    assert.equal(run(...h, 'get', 'city').out.trim(), 'Lisbon');
    assert.equal(JSON.parse(run(...h, '--json', 'get', 'city').out).value, 'Lisbon');
    assert.match(run(...h, 'locate', 'city').out, /preference list: n1/);
    assert.match(run(...h, 'inspect', 'city').out, /n1\s+"Lisbon"/);
    assert.match(run(...h, 'status').out, /n1\s+127\.0\.0\.1:6546\s+up\s+1 stable/);
    assert.match(run(...h, 'del', 'city').out, /tombstone/);
    const miss = run(...h, 'get', 'city');
    assert.equal(miss.code, 1);
    assert.match(miss.out, /not found/);
    const bad = run(...h, 'put', 'k');
    assert.equal(bad.code, 1);
    assert.match(bad.out, /BAD_REQUEST/);
    const down = run('-h', '127.0.0.1:6549', 'get', 'x');
    assert.equal(down.code, 1);
    assert.match(down.out, /UNAVAILABLE/);
  } finally {
    await c.stop();
  }
});

test('pebble check: clean, torn tail (exit 0, reported), corrupt middle (exit 1), --fix', async () => {
  const dir = tmpDir('check');
  const e = await Engine.open(dir, { fsync: 'none', memtableBytes: 2000 });
  for (let i = 0; i < 100; i++) await e.apply({ key: `k${i}`, value: 'v'.repeat(40), ts: i + 1, node: 'n1' });
  await e.close();
  const clean = run('check', dir);
  assert.equal(clean.code, 0, clean.out);
  assert.match(clean.out, /every block checksum verified/);
  const wal = fs.readdirSync(dir).filter((f) => f.startsWith('wal-')).sort().find((f) => fs.statSync(path.join(dir, f)).size > 0)!;
  const file = path.join(dir, wal);
  const bytes = fs.readFileSync(file);
  fs.writeFileSync(file, bytes.subarray(0, bytes.length - 5));
  const torn = run('check', dir);
  assert.equal(torn.code, 0);
  assert.match(torn.out, /TORN: .*recovery cuts this automatically/);
  const b = Buffer.from(bytes);
  b[12] ^= 0xff;
  fs.writeFileSync(file, b);
  const corrupt = run('check', dir);
  assert.equal(corrupt.code, 1);
  assert.match(corrupt.out, /CORRUPT: checksum mismatch at offset 0/);
  await assert.rejects(Engine.open(dir, { fsync: 'none' }), /corrupt write-ahead log/);
  const fixed = run('check', dir, '--fix');
  assert.match(fixed.out, /fixed: truncated to 0 bytes/);
  const e2 = await Engine.open(dir, { fsync: 'none' });
  await e2.close();
});
