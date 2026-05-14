// INV-14 and NFR-4: framing is independent of read boundaries, oversized or malformed frames are
// refused before buffering and close only the offending connection, and hostile input never crashes
// a node.
import test, { after, before } from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import { FrameReader, FrameError, encodeFrame } from '../src/net/frame.ts';
import { PebbleNode } from '../src/node/node.ts';
import { PebbleClient } from '../src/client/client.ts';
import { tmpDir, rng } from './helpers.ts';

test('frames parse the same however the bytes are split', () => {
  const r = rng(3);
  const msgs = Array.from({ length: 200 }, (_, i) => ({ id: i, op: 'put', key: `k${i}`, value: 'é'.repeat(Math.floor(r() * 300)) }));
  const wire = Buffer.concat(msgs.map((m) => encodeFrame(m)));
  for (let trial = 0; trial < 200; trial++) {
    const reader = new FrameReader();
    const got: unknown[] = [];
    let off = 0;
    while (off < wire.length) {
      const n = 1 + Math.floor(r() * (r() < 0.3 ? 3 : 700));
      got.push(...reader.push(wire.subarray(off, off + n)));
      off += n;
    }
    assert.deepEqual(got, msgs);
  }
});

test('an oversized length is refused from the header alone; bad JSON is refused', () => {
  const reader = new FrameReader(1024);
  const head = Buffer.alloc(4);
  head.writeUInt32BE(1 << 30, 0);
  assert.throws(() => reader.push(head), FrameError);
  const bad = Buffer.concat([Buffer.from([0, 0, 0, 3]), Buffer.from('{x}')]);
  assert.throws(() => new FrameReader().push(bad), FrameError);
  const arr = encodeFrame([1, 2]);
  assert.throws(() => new FrameReader().push(arr), FrameError);
});

let node: PebbleNode;
before(async () => {
  node = new PebbleNode({ id: 'n1', dir: tmpDir('net'), fsync: 'none', config: { epoch: 1, n: 1, r: 1, w: 1, vnodes: 8, nodes: [{ id: 'n1', host: '127.0.0.1', port: 6545 }] } });
  await node.start();
});
after(async () => {
  await node?.stop();
});

function raw(bytes: Buffer): Promise<{ closed: boolean; data: Buffer }> {
  return new Promise((resolve) => {
    const s = net.connect(6545, '127.0.0.1');
    const chunks: Buffer[] = [];
    let closed = false;
    s.on('data', (d) => chunks.push(d));
    s.on('close', () => {
      closed = true;
      resolve({ closed, data: Buffer.concat(chunks) });
    });
    s.on('error', () => {});
    s.on('connect', () => s.write(bytes));
    setTimeout(() => {
      s.destroy();
      resolve({ closed, data: Buffer.concat(chunks) });
    }, 300);
  });
}

test('a 1 GiB frame header closes that connection at once, without allocating', async () => {
  const before = process.memoryUsage().rss;
  const head = Buffer.alloc(4);
  head.writeUInt32BE(0x40000000, 0);
  const r = await raw(head);
  assert.ok(r.closed);
  assert.match(r.data.toString(), /BAD_REQUEST/);
  assert.ok(process.memoryUsage().rss - before < 50 * 1024 * 1024);
});

test('300 random and mutated frames: never a crash, and other clients are served throughout', async () => {
  const r = rng(11);
  const good = encodeFrame({ id: 1, op: 'put', key: 'a', value: 'b' });
  const client = new PebbleClient({ nodes: ['127.0.0.1:6545'] });
  const frames: Buffer[] = [];
  for (let i = 0; i < 300; i++) {
    let b: Buffer;
    if (i % 2 === 0) {
      b = Buffer.alloc(1 + Math.floor(r() * 64));
      for (let j = 0; j < b.length; j++) b[j] = Math.floor(r() * 256);
    } else {
      b = Buffer.from(good);
      for (let k = 0; k < 3; k++) b[Math.floor(r() * b.length)] = Math.floor(r() * 256);
    }
    frames.push(b);
  }
  for (let i = 0; i < frames.length; i += 30) {
    await Promise.all(frames.slice(i, i + 30).map(raw));
    await client.put(`alive:${i}`, 'yes');
  }
  // Well-formed requests with wrong shapes get errors, not crashes.
  for (const bad of [{ op: 'put' }, { op: 'put', key: 7, value: 'x' }, { op: 'r.write', rec: { key: '' } }, { op: 'r.batch', recs: 'nope' }, { op: 'admin.ring', action: 'prepare', next: {} }]) {
    const res = await raw(encodeFrame({ id: 9, ...bad }));
    assert.match(res.data.toString(), /"ok":false/);
  }
  assert.equal((await client.get('alive:270')).value, 'yes');
  client.close();
});

// A bug the convergence drill found: a late 'close' of the previous socket cleared the pending
// connection attempt of a newer socket, so when that attempt failed its callers (failure-detector
// pings, hint replay) waited forever and a restarted peer was never seen as up.
test('calls to a peer that was killed and refuses connections always settle', async () => {
  const { RpcClient, serve } = await import('../src/net/rpc.ts');
  for (let round = 0; round < 40; round++) {
    const server = serve(async () => ({}));
    await new Promise<void>((r) => server.listen(6599, '127.0.0.1', r));
    const c = new RpcClient('127.0.0.1', 6599, 300);
    await c.call('ping', {}, 1000);
    // Kill the server side the way SIGKILL does: sockets reset, listener gone.
    server.close();
    const calls: Promise<unknown>[] = [];
    for (let i = 0; i < 6; i++) {
      calls.push(
        Promise.race([
          c.call('ping', {}, 400).then(() => 'ok', () => 'rejected'),
          new Promise((r) => setTimeout(() => r('HUNG'), 1500)),
        ]),
      );
      await new Promise((r) => setImmediate(r));
    }
    const out = await Promise.all(calls);
    c.close();
    assert.ok(!out.includes('HUNG'), `round ${round}: a call never settled: ${out.join(',')}`);
  }
});
