// INV-10 (versions only go up): record merging is last-writer-wins by (ts, node), so a replica's
// version for a key never decreases and the final state does not depend on the order or the number of
// times records arrive. This is the property that lets WAL replay, hints, read repair, repair and
// streaming all repeat and interleave safely.
import test from 'node:test';
import assert from 'node:assert/strict';
import { Engine } from '../src/storage/engine.ts';
import { type Rec, cmpVersion, maxRec } from '../src/storage/record.ts';
import { tmpDir } from './helpers.ts';

const recs: Rec[] = [
  { key: 'k', value: 'a', ts: 10, node: 'n1' },
  { key: 'k', value: 'b', ts: 10, node: 'n2' }, // ties on ts: node id decides
  { key: 'k', value: null, ts: 20, node: 'n1' }, // a delete
  { key: 'k', value: 'c', ts: 15, node: 'n3' },
  { key: 'k', value: 'd', ts: 20, node: 'n3' }, // beats the delete at the same ts by node id
];

function* permutations<T>(a: T[]): Generator<T[]> {
  if (a.length <= 1) return yield a;
  for (let i = 0; i < a.length; i++) for (const rest of permutations([...a.slice(0, i), ...a.slice(i + 1)])) yield [a[i], ...rest];
}

test('maxRec is commutative, associative and idempotent', () => {
  for (const a of recs) {
    assert.equal(maxRec(a, a), a);
    for (const b of recs) {
      assert.equal(cmpVersion(maxRec(a, b)!, maxRec(b, a)!), 0);
      for (const c of recs) assert.equal(cmpVersion(maxRec(maxRec(a, b), c)!, maxRec(a, maxRec(b, c))!), 0);
    }
  }
});

test('all 120 delivery orders, with every record delivered twice and a reopen in the middle, end at the same version, and the version never decreases', async () => {
  const top = recs.reduce((m, r) => (cmpVersion(r, m) > 0 ? r : m));
  assert.equal(top.value, 'd');
  let n = 0;
  for (const order of permutations(recs)) {
    const dir = tmpDir('inv10');
    let e = await Engine.open(dir, { fsync: 'none' });
    let seen = { ts: 0, node: '' };
    const deliveries = [...order, ...order];
    for (let i = 0; i < deliveries.length; i++) {
      if (i === 5) {
        await e.close();
        e = await Engine.open(dir, { fsync: 'none' });
      }
      await e.apply(deliveries[i]);
      const cur = e.get('k')!;
      assert.ok(cmpVersion(cur, seen) >= 0, `version went down after delivery ${i} of order ${n}`);
      seen = { ts: cur.ts, node: cur.node };
    }
    assert.deepEqual({ v: e.get('k')!.value, ts: e.get('k')!.ts, node: e.get('k')!.node }, { v: 'd', ts: 20, node: 'n3' });
    await e.close();
    n++;
  }
  assert.equal(n, 120);
});
