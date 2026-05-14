// The memtable holds the highest version seen per key since the last flush. It is sorted lazily,
// when a flush or a scan needs order.
import { type Rec, newer, memSize } from './record.ts';

export class Memtable {
  private map = new Map<string, Rec>();
  private sortedCache: Rec[] | null = null;
  bytes = 0;
  maxTs = 0;

  get size(): number {
    return this.map.size;
  }

  /** Insert if newer than what is held; returns whether it changed anything. */
  put(rec: Rec): boolean {
    const old = this.map.get(rec.key);
    if (old && !newer(rec, old)) return false;
    if (old) this.bytes -= memSize(old);
    this.map.set(rec.key, rec);
    this.bytes += memSize(rec);
    if (rec.ts > this.maxTs) this.maxTs = rec.ts;
    this.sortedCache = null;
    return true;
  }

  get(key: string): Rec | undefined {
    return this.map.get(key);
  }

  sorted(): Rec[] {
    if (!this.sortedCache) {
      this.sortedCache = [...this.map.values()].sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
    }
    return this.sortedCache;
  }
}
