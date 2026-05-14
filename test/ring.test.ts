// INV-7 (placement is a pure function of the ring) and INV-8 (minimal movement when a node is added).
import test from 'node:test';
import assert from 'node:assert/strict';
import { murmur3 } from '../src/ring/murmur3.ts';
import { Ring, gainedReplicas, lostReplicas, validateConfig, type RingConfig } from '../src/ring/ring.ts';

const cfg = (ids: string[], extra: Partial<RingConfig> = {}): RingConfig => ({
  epoch: 1, n: 3, r: 2, w: 2, vnodes: 64,
  nodes: ids.map((id, i) => ({ id, host: '127.0.0.1', port: 6501 + i })),
  ...extra,
});
const keys = Array.from({ length: 100_000 }, (_, i) => `user:${i}`);

test('murmur3 matches the reference vectors', () => {
  assert.equal(murmur3(''), 0);
  assert.equal(murmur3('', 1), 0x514e28b7);
  assert.equal(murmur3('hello'), 0x248bfa47);
  assert.equal(murmur3('The quick brown fox jumps over the lazy dog'), 0x2e4ff723);
  assert.equal(murmur3('ünïcode'), murmur3(new TextEncoder().encode('ünïcode')));
});

test('preference lists: N distinct nodes, deterministic across instances', () => {
  const a = new Ring(cfg(['n1', 'n2', 'n3', 'n4', 'n5']));
  const b = new Ring(JSON.parse(JSON.stringify(cfg(['n5', 'n4', 'n3', 'n2', 'n1']))));
  for (const k of keys.slice(0, 20000)) {
    const p = a.preferenceList(k);
    assert.equal(p.length, 3);
    assert.equal(new Set(p).size, 3);
    assert.deepEqual(b.preferenceList(k), p, 'node order in the config does not matter');
  }
});

test('balance: with 64 vnodes each of 4 nodes owns within 25% of an equal share', () => {
  const ring = new Ring(cfg(['n1', 'n2', 'n3', 'n4']));
  const own = ring.ownership();
  const total = [...own.values()].reduce((s, v) => s + v, 0);
  assert.ok(Math.abs(total - 3) < 1e-9, 'replica shares sum to N');
  for (const [id, share] of own) assert.ok(Math.abs(share - 0.75) / 0.75 < 0.25, `${id} holds ${share.toFixed(3)} of the token space`);
  // The key counts agree with the exact arc computation.
  const counts = new Map<string, number>();
  for (const k of keys) for (const id of ring.preferenceList(k)) counts.set(id, (counts.get(id) ?? 0) + 1);
  for (const [id, c] of counts) assert.ok(Math.abs(c / keys.length - own.get(id)!) < 0.01, `${id}: keys ${c} vs arcs ${own.get(id)}`);
});

test('adding a node moves only keys whose list gains it, and only to it (INV-8)', () => {
  const before = new Ring(cfg(['n1', 'n2', 'n3', 'n4']));
  const after = new Ring(cfg(['n1', 'n2', 'n3', 'n4', 'n5'], { epoch: 2 }));
  let moved = 0;
  for (const k of keys) {
    const gained = gainedReplicas(before, after, k);
    const lost = lostReplicas(before, after, k);
    assert.ok(gained.length <= 1 && (gained.length === 0 || gained[0] === 'n5'), `${k} gained ${gained}`);
    assert.equal(lost.length, gained.length, 'one replica handed over per gained one');
    if (gained.length) moved++;
  }
  const share = after.ownership().get('n5')!;
  assert.ok(Math.abs(moved / keys.length - share) < 0.01, `moved ${moved} keys, n5's share ${share.toFixed(3)}`);
  // Contrast: hash mod N would move about 80% of primary placements when going from 4 to 5 nodes.
  let modMoved = 0;
  for (const k of keys) if (murmur3(k) % 4 !== murmur3(k) % 5) modMoved++;
  assert.ok(modMoved / keys.length > 0.75);
});

test('3 -> 4 nodes with N=3: 75% of keys gain the new node, which is a quarter of stored replicas', () => {
  const before = new Ring(cfg(['n1', 'n2', 'n3']));
  const after = new Ring(cfg(['n1', 'n2', 'n3', 'n4'], { epoch: 2 }));
  const moved = keys.filter((k) => gainedReplicas(before, after, k).length > 0).length;
  assert.ok(Math.abs(moved / keys.length - after.ownership().get('n4')!) < 0.01);
});

test('config validation', () => {
  assert.deepEqual(validateConfig(cfg(['n1', 'n2', 'n3'])), []);
  assert.ok(validateConfig(cfg(['n1', 'n1', 'n2'])).some((e) => /duplicate/.test(e)));
  assert.ok(validateConfig(cfg(['n1', 'n2'])).some((e) => /n must be/.test(e)));
  assert.ok(validateConfig(cfg(['n1', 'n2', 'n3'], { r: 4 })).some((e) => /r must be/.test(e)));
  assert.ok(validateConfig(cfg(['N 1', 'n2', 'n3'])).some((e) => /bad node id/.test(e)));
});
