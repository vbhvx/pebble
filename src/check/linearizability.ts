// Linearizability checker for a key-value store, one register per key (linearizability is local, so
// checking each key separately is exact). The search is Wing & Gong's, with Lowe's memoisation of
// (set of linearized operations, register state), as in Knossos and Porcupine.
//
// History rules:
//  - an operation is invoked at `invoke` and completes at `complete` (same clock for all clients);
//  - a put/del whose outcome is unknown (error or timeout) gets complete = Infinity: it may take
//    effect at any point after its invocation, or never (placing it last is "never" for observers);
//  - a failed get is dropped: it observed nothing.

export type OpKind = 'put' | 'del' | 'get';

export interface HistoryOp {
  id: number;
  client: number;
  key: string;
  kind: OpKind;
  /** put: value written. get: value read (null = not found). del: null. */
  value: string | null;
  invoke: number;
  complete: number;
  /** ok: completed with this result. info: outcome unknown (writes only). */
  status: 'ok' | 'info';
}

export interface KeyResult {
  key: string;
  ops: number;
  ok: boolean;
  /** When not linearizable: operations around the point where every ordering failed. */
  witness?: HistoryOp[];
  /** The search hit its budget: neither proved nor refuted (reported, never counted as a pass). */
  undecided?: boolean;
  explored: number;
  ms: number;
}

export interface CheckResult {
  ok: boolean;
  keys: number;
  ops: number;
  violations: KeyResult[];
  explored: number;
  ms: number;
}

interface Entry {
  op: HistoryOp;
  isCall: boolean;
  match: Entry | null; // call -> its return
  prev: Entry | null;
  next: Entry | null;
  bit: number;
}

function step(state: string | null, op: HistoryOp): [boolean, string | null] {
  if (op.kind === 'get') return [op.value === state, state];
  return [true, op.kind === 'del' ? null : op.value];
}

/** Check one key's operations. initial is the register's value before the history (null = absent). */
export function checkKey(ops: HistoryOp[], initial: string | null = null, budget = 5_000_000): KeyResult {
  const t0 = performance.now();
  const key = ops[0]?.key ?? '';
  // Build the event list: calls and returns in time order; a call sorts before a return at the
  // same instant (so touching operations count as concurrent, the permissive reading).
  const events: { t: number; call: boolean; i: number }[] = [];
  ops.forEach((op, i) => {
    events.push({ t: op.invoke, call: true, i });
    events.push({ t: op.complete, call: false, i });
  });
  events.sort((a, b) => a.t - b.t || (a.call === b.call ? 0 : a.call ? -1 : 1));
  const head: Entry = { op: null as unknown as HistoryOp, isCall: false, match: null, prev: null, next: null, bit: -1 };
  const calls: Entry[] = new Array(ops.length);
  const rets: Entry[] = new Array(ops.length);
  let tail = head;
  for (const ev of events) {
    const e: Entry = { op: ops[ev.i], isCall: ev.call, match: null, prev: tail, next: null, bit: ev.i };
    tail.next = e;
    tail = e;
    if (ev.call) calls[ev.i] = e;
    else rets[ev.i] = e;
  }
  for (let i = 0; i < ops.length; i++) calls[i].match = rets[i];

  const lift = (e: Entry) => {
    e.prev!.next = e.next;
    if (e.next) e.next.prev = e.prev;
    const m = e.match!;
    m.prev!.next = m.next;
    if (m.next) m.next.prev = m.prev;
  };
  const unlift = (e: Entry) => {
    const m = e.match!;
    m.prev!.next = m;
    if (m.next) m.next.prev = m;
    e.prev!.next = e;
    if (e.next) e.next.prev = e;
  };

  const words = Math.ceil(ops.length / 32) || 1;
  const lin = new Uint32Array(words);
  const cache = new Set<string>();
  const stack: { e: Entry; state: string | null; forced: boolean }[] = [];
  let state = initial;
  let entry = head.next;
  let explored = 0;
  let deepest = 0;
  let stuckAt: Entry | null = null;
  const memo = (s: string | null) => `${lin.join(',')}|${s === null ? '\u0000' : 's' + s}`;

  while (head.next !== null) {
    if (++explored > budget) {
      return { key, ops: ops.length, ok: false, undecided: true, witness: [], explored, ms: performance.now() - t0 };
    }
    if (entry!.isCall) {
      const [ok, next] = step(state, entry!.op);
      if (ok) {
        const b = entry!.bit;
        lin[b >>> 5] |= 1 << (b & 31);
        const k = memo(next);
        if (!cache.has(k)) {
          cache.add(k);
          // A read whose value matches the state can always be linearized right now: it changes
          // nothing, and every operation that had to precede it is already placed. So if the
          // search fails with it placed here, it fails with it placed later too, and backtracking
          // skips the alternatives (a large saving with many overlapping reads).
          stack.push({ e: entry!, state, forced: entry!.op.kind === 'get' });
          state = next;
          lift(entry!);
          entry = head.next;
          if (stack.length > deepest) deepest = stack.length;
          continue;
        }
        lin[b >>> 5] &= ~(1 << (b & 31));
      }
      entry = entry!.next;
    } else {
      // A return whose call could not be linearized before it: backtrack.
      if (stack.length === deepest && !stuckAt) stuckAt = entry;
      if (stack.length === 0) {
        const at = stuckAt ?? entry!;
        const witness = ops.filter((o) => o.invoke <= at.op.complete && o.complete >= at.op.invoke).sort((a, b) => a.invoke - b.invoke);
        return { key, ops: ops.length, ok: false, witness: witness.slice(0, 20), explored, ms: performance.now() - t0 };
      }
      let top = stack.pop()!;
      for (;;) {
        state = top.state;
        const b = top.e.bit;
        lin[b >>> 5] &= ~(1 << (b & 31));
        unlift(top.e);
        if (!top.forced) break;
        if (stack.length === 0) {
          const at = stuckAt ?? entry!;
          const witness = ops.filter((o) => o.invoke <= at.op.complete && o.complete >= at.op.invoke).sort((a, b) => a.invoke - b.invoke);
          return { key, ops: ops.length, ok: false, witness: witness.slice(0, 20), explored, ms: performance.now() - t0 };
        }
        top = stack.pop()!;
      }
      entry = top.e.next;
    }
  }
  return { key, ops: ops.length, ok: true, explored, ms: performance.now() - t0 };
}

export function checkHistory(history: HistoryOp[], initial: Map<string, string | null> = new Map()): CheckResult {
  const t0 = performance.now();
  const byKey = new Map<string, HistoryOp[]>();
  for (const op of history) {
    let l = byKey.get(op.key);
    if (!l) byKey.set(op.key, (l = []));
    l.push(op);
  }
  const violations: KeyResult[] = [];
  let explored = 0;
  for (const [key, ops] of byKey) {
    const r = checkKey(ops, initial.get(key) ?? null);
    explored += r.explored;
    if (!r.ok) violations.push(r);
  }
  return { ok: violations.length === 0, keys: byKey.size, ops: history.length, violations, explored, ms: performance.now() - t0 };
}
