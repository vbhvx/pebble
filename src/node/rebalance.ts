// Node side of a membership change. The admin (src/client/admin.ts) calls these actions on every
// node in order, moving to the next only after all nodes have acknowledged the current one:
//   prepare -> stream -> reads -> commit -> cleanup
// Each action is idempotent, so the admin can simply be re-run after a failure.
import { setImmediate as yieldLoop } from 'node:timers/promises';
import { PebbleError, type Request } from '../net/rpc.ts';
import { gainedReplicas, validateConfig, type RingConfig } from '../ring/ring.ts';
import type { Rec } from '../storage/record.ts';
import { encodedSize } from '../storage/record.ts';
import type { PebbleNode } from './node.ts';

const BATCH_BYTES = 1024 * 1024;

export async function handleRingAdmin(node: PebbleNode, req: Request): Promise<Record<string, unknown>> {
  const v = node.view;
  switch (req.action) {
    case 'prepare': {
      const next = req.next as RingConfig;
      const errs = validateConfig(next);
      if (errs.length) throw new PebbleError('BAD_REQUEST', `bad next ring: ${errs.join('; ')}`);
      if (v.phase !== 'stable' && v.next?.config.epoch === next.epoch) return { epoch: v.epoch, phase: v.phase, already: true };
      const current = req.current as RingConfig | undefined;
      if (current && v.phase === 'stable' && current.epoch > v.epoch && !v.current.nodeIds.includes(node.id)) {
        // A joining node started from an older config file. It holds nothing and owns nothing, so
        // it can safely adopt the cluster's current ring before the change.
        node.setRing({ format: 1, phase: 'stable', current, next: null });
        node.log('ring.adopted', { epoch: current.epoch });
        return handleRingAdmin(node, req);
      }
      if (v.phase !== 'stable' || next.epoch !== v.epoch + 1) {
        throw new PebbleError('WRONG_EPOCH', `cannot prepare epoch ${next.epoch}: this node is ${v.phase} at epoch ${v.epoch}`);
      }
      node.setRing({ format: 1, phase: 'joint', current: v.current.config, next });
      await node.drainOlderViews();
      node.log('ring.phase', { phase: 'joint', from: v.epoch, to: next.epoch });
      return { epoch: node.view.epoch, phase: node.view.phase };
    }
    case 'stream': {
      if (v.phase === 'stable' || !v.next) throw new PebbleError('WRONG_EPOCH', `nothing to stream: node is ${v.phase}`);
      return streamToNewReplicas(node);
    }
    case 'reads': {
      if (v.phase === 'joint-reads') return { epoch: v.epoch, phase: v.phase, already: true };
      if (v.phase !== 'joint' || !v.next) throw new PebbleError('WRONG_EPOCH', `cannot switch reads: node is ${v.phase}`);
      node.setRing({ format: 1, phase: 'joint-reads', current: v.current.config, next: v.next.config });
      await node.drainOlderViews();
      node.log('ring.phase', { phase: 'joint-reads' });
      return { epoch: node.view.epoch, phase: node.view.phase };
    }
    case 'commit': {
      const epoch = req.epoch as number;
      if (v.phase === 'stable' && v.epoch === epoch) return { epoch: v.epoch, phase: v.phase, already: true };
      if (v.phase !== 'joint-reads' || !v.next || v.next.config.epoch !== epoch) {
        throw new PebbleError('WRONG_EPOCH', `cannot commit epoch ${epoch}: node is ${v.phase} at epoch ${v.epoch}`);
      }
      node.setRing({ format: 1, phase: 'stable', current: v.next.config, next: null });
      await node.drainOlderViews();
      node.log('ring.phase', { phase: 'stable', epoch: node.view.epoch });
      return { epoch: node.view.epoch, phase: node.view.phase };
    }
    case 'cleanup': {
      if (v.phase !== 'stable') throw new PebbleError('WRONG_EPOCH', 'cleanup only runs on a stable ring');
      await node.engine.flush();
      const res = await node.engine.compact({ ring: v.current.config, node: node.id });
      node.log('ring.cleanup', { dropped: res?.droppedNotOwned ?? 0, kept: res?.count ?? 0 });
      return { dropped: res?.droppedNotOwned ?? 0, kept: res?.count ?? 0 };
    }
    default:
      throw new PebbleError('BAD_REQUEST', `unknown ring action ${JSON.stringify(req.action)}`);
  }
}

/** Push every key this node holds to the nodes that the next ring adds to its preference list. */
async function streamToNewReplicas(node: PebbleNode): Promise<Record<string, unknown>> {
  const cur = node.view.current;
  const next = node.view.next!;
  const batches = new Map<string, { recs: Rec[]; bytes: number }>();
  const sent: Record<string, number> = {};
  let scanned = 0;
  const send = async (id: string) => {
    const b = batches.get(id);
    if (!b || b.recs.length === 0) return;
    batches.set(id, { recs: [], bytes: 0 });
    await node.callReplica(id, 'r.batch', { recs: b.recs }, 30_000);
    sent[id] = (sent[id] ?? 0) + b.recs.length;
  };
  for (const rec of node.engine.scan()) {
    if (++scanned % 2000 === 0) await yieldLoop();
    for (const id of gainedReplicas(cur, next, rec.key)) {
      if (id === node.id) continue;
      let b = batches.get(id);
      if (!b) batches.set(id, (b = { recs: [], bytes: 0 }));
      b.recs.push(rec);
      b.bytes += encodedSize(rec) + 64;
      if (b.bytes >= BATCH_BYTES) await send(id);
    }
  }
  for (const id of batches.keys()) await send(id);
  node.counters.streamed += Object.values(sent).reduce((s, n) => s + n, 0);
  node.log('ring.streamed', { scanned, sent });
  return { scanned, sent };
}
