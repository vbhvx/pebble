// Sorted string table: immutable, sorted by key, one record per key.
//
//   [data block][crc32] ... [index block][crc32] [bloom block][crc32] [footer: 64 bytes]
//
// data block  = records back to back (record.ts encoding), about 4 KiB
// index block = [u32 blocks][u16 len][minKey][u16 len][maxKey] then per block [u16 len][firstKey][f64 offset][u32 length]
// bloom block = [u8 k][bits]
// footer      = 'PBLSST01' | f64 indexOff | u32 indexLen | f64 bloomOff | u32 bloomLen | f64 count
//               | f64 minTs | f64 maxTs | u32 reserved | u32 crc32(first 60 bytes)
// Every block's CRC is checked when it is read (INV-6).
import fs from 'node:fs';
import zlib from 'node:zlib';
import { Bloom } from './bloom.ts';
import { type Rec, decodeRecord, encodedSize, encodeInto } from './record.ts';
import { readAll, writeAll } from './fsutil.ts';

export const MAGIC = 'PBLSST01';
export const FOOTER = 64;
const BLOCK_TARGET = 4096;

export class CorruptError extends Error {
  constructor(file: string, what: string) {
    super(`${file}: ${what}`);
    this.name = 'CorruptError';
  }
}

export interface TableMeta {
  seq: number;
  count: number;
  minKey: string;
  maxKey: string;
  bytes: number;
}

export class SSTableWriter {
  private fd: number;
  private block: Buffer = Buffer.allocUnsafe(BLOCK_TARGET * 2);
  private blockLen = 0;
  private blockFirst = '';
  private offset = 0;
  private index: { key: string; off: number; len: number }[] = [];
  private hashes: string[] = [];
  private lastKey: string | null = null;
  private minTs = Infinity;
  private maxTs = 0;
  count = 0;

  readonly file: string;
  constructor(file: string) {
    this.file = file;
    this.fd = fs.openSync(file, 'w');
  }

  add(rec: Rec): void {
    if (this.lastKey !== null && rec.key <= this.lastKey) {
      throw new Error(`sstable keys out of order: ${JSON.stringify(rec.key)} after ${JSON.stringify(this.lastKey)}`);
    }
    this.lastKey = rec.key;
    const size = encodedSize(rec);
    if (this.blockLen > 0 && this.blockLen + size > BLOCK_TARGET) this.endBlock();
    if (this.blockLen === 0) this.blockFirst = rec.key;
    if (this.blockLen + size > this.block.length) {
      const bigger = Buffer.allocUnsafe(Math.max(this.block.length * 2, this.blockLen + size));
      this.block.copy(bigger, 0, 0, this.blockLen);
      this.block = bigger;
    }
    this.blockLen = encodeInto(rec, this.block, this.blockLen);
    this.hashes.push(rec.key);
    if (rec.ts < this.minTs) this.minTs = rec.ts;
    if (rec.ts > this.maxTs) this.maxTs = rec.ts;
    this.count++;
  }

  private endBlock(): void {
    const body = this.block.subarray(0, this.blockLen);
    const crc = Buffer.allocUnsafe(4);
    crc.writeUInt32BE(zlib.crc32(body), 0);
    writeAll(this.fd, body);
    writeAll(this.fd, crc);
    this.index.push({ key: this.blockFirst, off: this.offset, len: this.blockLen });
    this.offset += this.blockLen + 4;
    this.blockLen = 0;
  }

  private writeChecked(body: Buffer): { off: number; len: number } {
    const crc = Buffer.allocUnsafe(4);
    crc.writeUInt32BE(zlib.crc32(body), 0);
    const off = this.offset;
    writeAll(this.fd, body);
    writeAll(this.fd, crc);
    this.offset += body.length + 4;
    return { off, len: body.length };
  }

  /** Writes index, bloom and footer, fsyncs and closes. */
  finish(seq: number, durable = true): TableMeta {
    if (this.blockLen > 0) this.endBlock();
    const minKey = this.index.length ? this.index[0].key : '';
    const maxKey = this.lastKey ?? '';
    const parts: Buffer[] = [];
    const head = Buffer.allocUnsafe(4);
    head.writeUInt32BE(this.index.length, 0);
    parts.push(head, keyBuf(minKey), keyBuf(maxKey));
    for (const e of this.index) {
      const tail = Buffer.allocUnsafe(12);
      tail.writeDoubleBE(e.off, 0);
      tail.writeUInt32BE(e.len, 8);
      parts.push(keyBuf(e.key), tail);
    }
    const idx = this.writeChecked(Buffer.concat(parts));
    const bloom = Bloom.create(this.count);
    for (const k of this.hashes) bloom.add(k);
    const bl = this.writeChecked(Buffer.concat([Buffer.from([bloom.k]), Buffer.from(bloom.bits)]));
    const footer = Buffer.alloc(FOOTER);
    footer.write(MAGIC, 0, 'latin1');
    footer.writeDoubleBE(idx.off, 8);
    footer.writeUInt32BE(idx.len, 16);
    footer.writeDoubleBE(bl.off, 20);
    footer.writeUInt32BE(bl.len, 28);
    footer.writeDoubleBE(this.count, 32);
    footer.writeDoubleBE(this.count ? this.minTs : 0, 40);
    footer.writeDoubleBE(this.maxTs, 48);
    footer.writeUInt32BE(zlib.crc32(footer.subarray(0, 60)), 60);
    writeAll(this.fd, footer);
    this.offset += FOOTER;
    if (durable) fs.fsyncSync(this.fd);
    fs.closeSync(this.fd);
    return { seq, count: this.count, minKey, maxKey, bytes: this.offset };
  }

  abort(): void {
    try {
      fs.closeSync(this.fd);
    } catch {
      /* closed */
    }
    fs.rmSync(this.file, { force: true });
  }
}

function keyBuf(key: string): Buffer {
  const kb = Buffer.from(key, 'utf8');
  const out = Buffer.allocUnsafe(2 + kb.length);
  out.writeUInt16BE(kb.length, 0);
  kb.copy(out, 2);
  return out;
}

/** Small LRU of decoded blocks, shared by all tables of one engine. */
export class BlockCache {
  private map = new Map<string, Rec[]>();
  hits = 0;
  misses = 0;
  readonly capacity: number;
  constructor(capacity = 2048) {
    this.capacity = capacity;
  }
  get(id: string): Rec[] | undefined {
    const v = this.map.get(id);
    if (v) {
      this.map.delete(id);
      this.map.set(id, v);
      this.hits++;
    } else this.misses++;
    return v;
  }
  set(id: string, recs: Rec[]): void {
    this.map.set(id, recs);
    if (this.map.size > this.capacity) this.map.delete(this.map.keys().next().value as string);
  }
  dropPrefix(prefix: string): void {
    for (const k of this.map.keys()) if (k.startsWith(prefix)) this.map.delete(k);
  }
}

export class SSTable {
  private fd: number;
  readonly index: { key: string; off: number; len: number }[] = [];
  readonly bloom: Bloom;
  readonly count: number;
  readonly minKey: string;
  readonly maxKey: string;
  readonly minTs: number;
  readonly maxTs: number;
  readonly bytes: number;
  refs = 1;
  private closed = false;
  deleteOnClose = false;

  readonly file: string;
  readonly seq: number;
  private cache: BlockCache;

  constructor(file: string, seq: number, cache: BlockCache = new BlockCache(64)) {
    this.file = file;
    this.seq = seq;
    this.cache = cache;
    this.fd = fs.openSync(file, 'r');
    try {
      this.bytes = fs.fstatSync(this.fd).size;
      if (this.bytes < FOOTER) throw new CorruptError(file, `too short for a footer (${this.bytes} bytes)`);
      const footer = Buffer.allocUnsafe(FOOTER);
      readAll(this.fd, footer, this.bytes - FOOTER);
      if (footer.toString('latin1', 0, 8) !== MAGIC) throw new CorruptError(file, 'bad magic (not a Pebble table, or unknown format)');
      if (zlib.crc32(footer.subarray(0, 60)) !== footer.readUInt32BE(60)) throw new CorruptError(file, 'footer checksum mismatch');
      const idxOff = footer.readDoubleBE(8);
      const idxLen = footer.readUInt32BE(16);
      const blOff = footer.readDoubleBE(20);
      const blLen = footer.readUInt32BE(28);
      this.count = footer.readDoubleBE(32);
      this.minTs = footer.readDoubleBE(40);
      this.maxTs = footer.readDoubleBE(48);
      const idx = this.readChecked(idxOff, idxLen, 'index block');
      let o = 0;
      const blocks = idx.readUInt32BE(o);
      o += 4;
      const rk = (): string => {
        const l = idx.readUInt16BE(o);
        const s = idx.toString('utf8', o + 2, o + 2 + l);
        o += 2 + l;
        return s;
      };
      this.minKey = rk();
      this.maxKey = rk();
      for (let i = 0; i < blocks; i++) {
        const key = rk();
        this.index.push({ key, off: idx.readDoubleBE(o), len: idx.readUInt32BE(o + 8) });
        o += 12;
      }
      const bl = this.readChecked(blOff, blLen, 'bloom block');
      this.bloom = new Bloom(new Uint8Array(bl.subarray(1)), bl[0]);
    } catch (e) {
      fs.closeSync(this.fd);
      throw e;
    }
  }

  private readChecked(off: number, len: number, what: string): Buffer {
    if (off + len + 4 > this.bytes) throw new CorruptError(this.file, `${what} out of bounds`);
    const buf = Buffer.allocUnsafe(len + 4);
    readAll(this.fd, buf, off);
    const body = buf.subarray(0, len);
    if (zlib.crc32(body) !== buf.readUInt32BE(len)) throw new CorruptError(this.file, `${what} checksum mismatch at offset ${off}`);
    return body;
  }

  block(i: number): Rec[] {
    const id = `${this.file}:${i}`;
    const hit = this.cache.get(id);
    if (hit) return hit;
    const { off, len } = this.index[i];
    const body = this.readChecked(off, len, `data block ${i}`);
    const recs: Rec[] = [];
    let o = 0;
    try {
      while (o < body.length) {
        const d = decodeRecord(body, o);
        recs.push(d.rec);
        o = d.next;
      }
    } catch (e) {
      throw new CorruptError(this.file, `data block ${i} does not decode: ${(e as Error).message}`);
    }
    this.cache.set(id, recs);
    return recs;
  }

  get(key: string): Rec | undefined {
    if (this.count === 0 || key < this.minKey || key > this.maxKey) return undefined;
    if (!this.bloom.mayContain(key)) return undefined;
    let lo = 0;
    let hi = this.index.length - 1;
    while (lo < hi) {
      const mid = (lo + hi + 1) >>> 1;
      if (this.index[mid].key <= key) lo = mid;
      else hi = mid - 1;
    }
    const recs = this.block(lo);
    let a = 0;
    let b = recs.length - 1;
    while (a <= b) {
      const m = (a + b) >>> 1;
      const k = recs[m].key;
      if (k === key) return recs[m];
      if (k < key) a = m + 1;
      else b = m - 1;
    }
    return undefined;
  }

  *iterate(): Generator<Rec> {
    for (let i = 0; i < this.index.length; i++) yield* this.block(i);
  }

  /** Read and check every block (pebble check). Returns the number of records. */
  verify(): number {
    let n = 0;
    for (let i = 0; i < this.index.length; i++) n += this.block(i).length;
    if (n !== this.count) throw new CorruptError(this.file, `footer says ${this.count} records, blocks hold ${n}`);
    return n;
  }

  ref(): void {
    this.refs++;
  }

  unref(): void {
    if (--this.refs === 0) this.close();
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    fs.closeSync(this.fd);
    this.cache.dropPrefix(this.file + ':');
    if (this.deleteOnClose) fs.rmSync(this.file, { force: true });
  }
}

export function writeTable(file: string, seq: number, recs: Iterable<Rec>, durable = true): TableMeta {
  const w = new SSTableWriter(file);
  try {
    for (const r of recs) w.add(r);
    return w.finish(seq, durable);
  } catch (e) {
    w.abort();
    throw e;
  }
}
