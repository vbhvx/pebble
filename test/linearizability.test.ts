// The checker itself must be right before it can vouch for the store: hand-made cases, and a
// cross-check against brute force (every ordering) on thousands of small random histories.
import test from 'node:test';
import assert from 'node:assert/strict';
import { checkKey, checkHistory, type HistoryOp } from '../src/check/linearizability.ts';
import { rng } from './helpers.ts';

let nextId = 0;
const op = (kind: HistoryOp['kind'], value: string | null, invoke: number, complete: number, status: HistoryOp['status'] = 'ok', key = 'x'): HistoryOp => ({ id: nextId++, client: 0, key, kind, value, invoke, complete, status });

test('sequential histories', () => {
  assert.ok(checkKey([op('put', 'a', 0, 1), op('get', 'a', 2, 3)]).ok);
  assert.ok(checkKey([op('get', null, 0, 1), op('put', 'a', 2, 3), op('del', null, 4, 5), op('get', null, 6, 7)]).ok);
  assert.ok(!checkKey([op('put', 'a', 0, 1), op('get', null, 2, 3)]).ok, 'stale read after a completed write');
  assert.ok(!checkKey([op('put', 'a', 0, 1), op('put', 'b', 2, 3), op('get', 'a', 4, 5)]).ok, 'read of an overwritten value');
  assert.ok(!checkKey([op('get', 'z', 0, 1)]).ok, 'read of a value never written');
  assert.ok(!checkKey([op('get', 'a', 0, 1), op('put', 'a', 2, 3)]).ok, 'read from the future');
});

test('concurrency and unknown outcomes', () => {
  // A read overlapping a write may see either value.
  assert.ok(checkKey([op('put', 'a', 0, 10), op('get', 'a', 1, 2)]).ok);
  assert.ok(checkKey([op('put', 'a', 0, 10), op('get', null, 1, 2)]).ok);
  // But once one read saw the new value, a later read may not go back (the classic quorum anomaly).
  assert.ok(!checkKey([op('put', 'a', 0, 10), op('get', 'a', 1, 2), op('get', null, 3, 4)]).ok);
  // A write with unknown outcome may appear late, or never.
  assert.ok(checkKey([op('put', 'a', 0, Infinity, 'info'), op('get', null, 5, 6), op('get', 'a', 7, 8)]).ok);
  assert.ok(checkKey([op('put', 'a', 0, Infinity, 'info'), op('get', null, 5, 6)]).ok);
  assert.ok(!checkKey([op('put', 'a', 0, Infinity, 'info'), op('get', 'a', 5, 6), op('get', null, 7, 8)]).ok, 'once seen it must stay');
  assert.ok(!checkKey([op('get', 'a', 0, 1), op('put', 'a', 2, Infinity, 'info')]).ok, 'not before it was invoked');
  // Lost update: two sequential writes, later read returns the first.
  const h = [op('put', 'a', 0, 1), op('put', 'b', 2, 3), op('get', 'a', 4, 5)];
  const r = checkHistory(h);
  assert.equal(r.ok, false);
  assert.ok(r.violations[0].witness!.length > 0);
});

/** Brute force: is there an order of a subset (all ok ops + any info ops) respecting real time? */
function brute(ops: HistoryOp[]): boolean {
  const n = ops.length;
  const used = new Array(n).fill(false);
  const rec = (state: string | null, count: number): boolean => {
    // Done when every ok op is placed (info ops may stay out).
    if (ops.every((o, i) => used[i] || o.status === 'info')) return true;
    for (let i = 0; i < n; i++) {
      if (used[i]) continue;
      // i can go next only if no unplaced op finished before i started.
      if (ops.some((o, j) => !used[j] && j !== i && o.complete < ops[i].invoke && o.status === 'ok')) continue;
      const o = ops[i];
      if (o.kind === 'get' && o.value !== state) continue;
      used[i] = true;
      const next = o.kind === 'get' ? state : o.kind === 'del' ? null : o.value;
      if (rec(next, count + 1)) return true;
      used[i] = false;
    }
    return false;
  };
  return rec(null, 0);
}

test('agrees with brute force on 3,000 random small histories', () => {
  const r = rng(42);
  let yes = 0;
  let no = 0;
  for (let t = 0; t < 3000; t++) {
    const n = 2 + Math.floor(r() * 5);
    const vals = ['a', 'b', 'c'];
    const ops: HistoryOp[] = [];
    for (let i = 0; i < n; i++) {
      const invoke = Math.floor(r() * 10);
      const dur = 1 + Math.floor(r() * 4);
      const x = r();
      const info = x < 0.15;
      const kind: HistoryOp['kind'] = x < 0.45 ? 'put' : x < 0.55 ? 'del' : 'get';
      const value = kind === 'del' ? null : kind === 'get' && r() < 0.3 ? null : vals[Math.floor(r() * 3)];
      ops.push(op(kind, value, invoke, kind !== 'get' && info ? Infinity : invoke + dur, kind !== 'get' && info ? 'info' : 'ok'));
    }
    const want = brute(ops);
    assert.equal(checkKey(ops).ok, want, JSON.stringify(ops));
    if (want) yes++;
    else no++;
  }
  assert.ok(yes > 300 && no > 300, `both outcomes exercised: ${yes} linearizable, ${no} not`);
});

test('scales to a busy key: 2,000 operations from 10 overlapping clients', () => {
  const ops: HistoryOp[] = [];
  let t = 0;
  let cur: string | null = null;
  // A real register: each write takes effect at its midpoint; reads return the value at theirs.
  const events: { at: number; o: HistoryOp }[] = [];
  const r = rng(7);
  for (let i = 0; i < 2000; i++) {
    t += r() * 2;
    const dur = 1 + r() * 20;
    const kind = r() < 0.5 ? 'put' : 'get';
    const o = op(kind, kind === 'put' ? `v${i}` : null, t, t + dur);
    events.push({ at: t + dur / 2, o });
    ops.push(o);
  }
  events.sort((a, b) => a.at - b.at);
  for (const e of events) {
    if (e.o.kind === 'put') cur = e.o.value;
    else e.o.value = cur;
  }
  const res = checkKey(ops);
  assert.ok(res.ok, `explored ${res.explored}`);
  assert.ok(res.ms < 5000, `${res.ms} ms`);
});
