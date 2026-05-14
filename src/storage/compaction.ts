// Merging sorted runs: the k-way merge used by scans and by compaction. Each source yields records in
// strictly increasing key order; for a key present in several sources the highest version wins.
import { type Rec, maxRec } from './record.ts';
import { SSTable, SSTableWriter, type TableMeta } from './sstable.ts';

export function* mergeSorted(sources: Iterator<Rec>[]): Generator<Rec> {
  const heads = sources.map((s) => s.next());
  for (;;) {
    let minKey: string | null = null;
    for (const h of heads) if (!h.done && (minKey === null || h.value.key < minKey)) minKey = h.value.key;
    if (minKey === null) return;
    let best: Rec | undefined;
    for (let i = 0; i < heads.length; i++) {
      const h = heads[i];
      if (!h.done && h.value.key === minKey) {
        best = maxRec(best, h.value);
        heads[i] = sources[i].next();
      }
    }
    yield best as Rec;
  }
}

export interface CompactOptions {
  /** Drop tombstones whose ts is below this (only pass it for a full compaction). */
  tombstoneCutoffTs?: number;
  /** Cleanup: keep only keys for which this returns true. */
  keep?: (key: string) => boolean;
  /** fsync the output (false only under fsync 'none'). */
  durable?: boolean;
}

export interface CompactResult extends TableMeta {
  inputRecords: number;
  droppedTombstones: number;
  droppedNotOwned: number;
}

/** Merge input tables into one output table. Synchronous; the engine runs it in a worker thread. */
export function compactFiles(inputs: { file: string; seq: number }[], output: string, seq: number, opts: CompactOptions = {}): CompactResult {
  const tables = inputs.map((t) => new SSTable(t.file, t.seq));
  const w = new SSTableWriter(output);
  let droppedTombstones = 0;
  let droppedNotOwned = 0;
  try {
    for (const rec of mergeSorted(tables.map((t) => t.iterate()))) {
      if (rec.value === null && opts.tombstoneCutoffTs !== undefined && rec.ts < opts.tombstoneCutoffTs) {
        droppedTombstones++;
        continue;
      }
      if (opts.keep && !opts.keep(rec.key)) {
        droppedNotOwned++;
        continue;
      }
      w.add(rec);
    }
    const meta = w.finish(seq, opts.durable ?? true);
    const inputRecords = tables.reduce((s, t) => s + t.count, 0);
    return { ...meta, inputRecords, droppedTombstones, droppedNotOwned };
  } catch (e) {
    w.abort();
    throw e;
  } finally {
    for (const t of tables) t.close();
  }
}
