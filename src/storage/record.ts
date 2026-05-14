// The record is the unit everywhere: WAL, memtable, SSTables, the wire, hints. A null value is a
// tombstone. Versions order by timestamp, then by node id, so every version is unique and every pair
// of records for a key has a winner (last writer wins).

export interface Rec {
  key: string;
  value: string | null;
  ts: number;
  node: string;
}

export interface Version {
  ts: number;
  node: string;
}

export function cmpVersion(a: Version, b: Version): number {
  if (a.ts !== b.ts) return a.ts < b.ts ? -1 : 1;
  if (a.node === b.node) return 0;
  return a.node < b.node ? -1 : 1;
}

/** True when a is strictly newer than b. */
export function newer(a: Version, b: Version | undefined | null): boolean {
  return !b || cmpVersion(a, b) > 0;
}

export function maxRec(a: Rec | undefined, b: Rec | undefined): Rec | undefined {
  if (!a) return b;
  if (!b) return a;
  return cmpVersion(a, b) >= 0 ? a : b;
}

const TOMBSTONE = 0xffffffff;

/** [f64 ts][u8 nodeLen][node][u16 keyLen][key][u32 valLen | 0xFFFFFFFF][value] */
export function encodedSize(r: Rec): number {
  return 8 + 1 + Buffer.byteLength(r.node) + 2 + Buffer.byteLength(r.key) + 4 + (r.value === null ? 0 : Buffer.byteLength(r.value));
}

export function encodeInto(r: Rec, buf: Buffer, off: number): number {
  buf.writeDoubleBE(r.ts, off);
  off += 8;
  const nl = buf.write(r.node, off + 1, 'utf8');
  buf[off] = nl;
  off += 1 + nl;
  const kl = buf.write(r.key, off + 2, 'utf8');
  buf.writeUInt16BE(kl, off);
  off += 2 + kl;
  if (r.value === null) {
    buf.writeUInt32BE(TOMBSTONE, off);
    off += 4;
  } else {
    const vl = buf.write(r.value, off + 4, 'utf8');
    buf.writeUInt32BE(vl, off);
    off += 4 + vl;
  }
  return off;
}

export function encodeRecord(r: Rec): Buffer {
  const buf = Buffer.allocUnsafe(encodedSize(r));
  encodeInto(r, buf, 0);
  return buf;
}

export class DecodeError extends Error {}

/** Decodes one record at off; throws DecodeError if it runs past end. */
export function decodeRecord(buf: Buffer, off: number, end = buf.length): { rec: Rec; next: number } {
  if (off + 8 + 1 > end) throw new DecodeError('record header past end');
  const ts = buf.readDoubleBE(off);
  off += 8;
  const nl = buf[off];
  off += 1;
  if (off + nl + 2 > end) throw new DecodeError('node id past end');
  const node = buf.toString('utf8', off, off + nl);
  off += nl;
  const kl = buf.readUInt16BE(off);
  off += 2;
  if (off + kl + 4 > end) throw new DecodeError('key past end');
  const key = buf.toString('utf8', off, off + kl);
  off += kl;
  const vl = buf.readUInt32BE(off);
  off += 4;
  let value: string | null = null;
  if (vl !== TOMBSTONE) {
    if (off + vl > end) throw new DecodeError('value past end');
    value = buf.toString('utf8', off, off + vl);
    off += vl;
  }
  if (!Number.isSafeInteger(ts) || ts < 0) throw new DecodeError('bad timestamp');
  return { rec: { key, value, ts, node }, next: off };
}

/** Approximate in-memory cost of a record, for memtable sizing. */
export function memSize(r: Rec): number {
  return 64 + r.key.length * 2 + (r.value === null ? 0 : r.value.length * 2) + r.node.length * 2;
}
