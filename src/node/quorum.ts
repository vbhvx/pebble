// Waiting for quorums. A call goes to every target; the wait ends as soon as every quorum set has
// `need` successes (counting nodes that already hold the value), or as soon as some set can no
// longer reach `need` because too many of its nodes failed. Only distinct replicas from the sets
// count (INV-11): an ack from a node outside every set is ignored.
import { PebbleError } from '../net/rpc.ts';
import type { QuorumSet } from './ringstate.ts';

export interface QuorumResult<T> {
  results: Map<string, T>;
  errors: Map<string, Error>;
  /** Settles when every call has finished (for read repair of late replies). */
  settled: Promise<{ results: Map<string, T>; errors: Map<string, Error> }>;
}

export function satisfied(sets: QuorumSet[], acks: Set<string>): boolean {
  return sets.every((s) => s.nodes.filter((id) => acks.has(id)).length >= s.need);
}

export function awaitQuorum<T>(targets: string[], call: (id: string) => Promise<T>, sets: QuorumSet[], preAcked: Iterable<string> = []): Promise<QuorumResult<T>> {
  const acks = new Set<string>(preAcked);
  const failed = new Set<string>();
  const results = new Map<string, T>();
  const errors = new Map<string, Error>();
  let settleAll!: () => void;
  const settled = new Promise<{ results: Map<string, T>; errors: Map<string, Error> }>((res) => {
    settleAll = () => res({ results, errors });
  });
  return new Promise((resolve, reject) => {
    let done = false;
    let outstanding = targets.length;
    const check = () => {
      if (done) return;
      if (satisfied(sets, acks)) {
        done = true;
        resolve({ results, errors, settled });
      } else if (sets.some((s) => s.nodes.length - s.nodes.filter((id) => failed.has(id)).length < s.need) || outstanding === 0) {
        done = true;
        const why = [...errors].map(([id, e]) => `${id}: ${(e as PebbleError).code ?? ''} ${e.message}`.trim());
        reject(
          new PebbleError('UNAVAILABLE', `quorum not reached: needed ${sets.map((s) => `${s.need} of [${s.nodes.join(',')}]`).join(' and ')}; ok [${[...acks].join(',')}]${why.length ? '; ' + why.join('; ') : ''}`, {
            ok: [...acks],
            failed: [...failed],
          }),
        );
      }
    };
    for (const id of targets) {
      call(id).then(
        (r) => {
          results.set(id, r);
          acks.add(id);
          outstanding--;
          check();
          if (outstanding === 0) settleAll();
        },
        (e: Error) => {
          errors.set(id, e);
          failed.add(id);
          outstanding--;
          check();
          if (outstanding === 0) settleAll();
        },
      );
    }
    if (targets.length === 0) settleAll();
    check();
  });
}
