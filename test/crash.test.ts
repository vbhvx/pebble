// INV-1 and INV-2 end to end: kill -9 a node while 8 writers are mid-write; every acknowledged write
// is there after restart, including when a torn record was left at the end of the WAL.
import test from 'node:test';
import assert from 'node:assert/strict';
import { crashRound } from '../src/testkit/crash.ts';

test('kill -9 mid-write on a single node: zero acknowledged writes lost', async () => {
  const r = await crashRound({ basePort: 6540, nodes: 1, killAfterMs: 700 });
  assert.ok(r.acked > 20, `only ${r.acked} writes acknowledged`);
  assert.equal(r.lost, 0);
  assert.equal(r.wrong, 0);
});

test('kill -9 plus a torn WAL tail: the tail is cut and reported, nothing acknowledged is lost', async () => {
  const r = await crashRound({ basePort: 6541, nodes: 1, killAfterMs: 500, torn: true });
  assert.equal(r.lost, 0);
  assert.equal(r.wrong, 0);
  const t = r.recovery?.truncated as { droppedBytes: number } | null;
  assert.ok(t, 'recovery reported a truncation');
  assert.equal(t.droppedBytes, r.tornBytesAppended);
});

test('kill -9 of the coordinator in a 3-node cluster (R=W=2): acknowledged writes survive', async () => {
  const r = await crashRound({ basePort: 6542, nodes: 3, killAfterMs: 700 });
  assert.ok(r.acked > 20, `only ${r.acked} writes acknowledged`);
  assert.equal(r.lost, 0);
  assert.equal(r.wrong, 0);
});

test('simulated power loss under fsync sync: the WAL is cut to its last fsync and still nothing acknowledged is lost', async () => {
  const r = await crashRound({ basePort: 6541, nodes: 1, killAfterMs: 1000, powerLoss: true });
  assert.ok(r.acked > 20, `only ${r.acked} writes acknowledged`);
  assert.equal(r.lost, 0);
  assert.equal(r.wrong, 0);
});
