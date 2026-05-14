// Framing: [u32 big-endian length][UTF-8 JSON]. The length is checked before anything is buffered,
// so a hostile or broken peer cannot make us allocate more than MAX_FRAME (INV-14).

export const MAX_FRAME = 16 * 1024 * 1024;

export class FrameError extends Error {}

export function encodeFrame(msg: unknown): Buffer {
  const json = JSON.stringify(msg);
  const len = Buffer.byteLength(json);
  if (len > MAX_FRAME) throw new FrameError(`frame of ${len} bytes exceeds ${MAX_FRAME}`);
  const buf = Buffer.allocUnsafe(4 + len);
  buf.writeUInt32BE(len, 0);
  buf.write(json, 4, 'utf8');
  return buf;
}

export class FrameReader {
  private chunks: Buffer[] = [];
  private buffered = 0;
  private need = -1;
  readonly maxFrame: number;

  constructor(maxFrame = MAX_FRAME) {
    this.maxFrame = maxFrame;
  }

  /** Feed bytes; returns complete messages. Throws FrameError on a bad length or bad JSON. */
  push(chunk: Buffer): unknown[] {
    this.chunks.push(chunk);
    this.buffered += chunk.length;
    const out: unknown[] = [];
    for (;;) {
      if (this.need < 0) {
        if (this.buffered < 4) break;
        const head = this.take(4);
        const len = head.readUInt32BE(0);
        if (len > this.maxFrame) throw new FrameError(`frame length ${len} exceeds limit ${this.maxFrame}`);
        this.need = len;
      }
      if (this.buffered < this.need) break;
      const body = this.take(this.need);
      this.need = -1;
      let msg: unknown;
      try {
        msg = JSON.parse(body.toString('utf8'));
      } catch {
        throw new FrameError('frame is not valid JSON');
      }
      if (msg === null || typeof msg !== 'object' || Array.isArray(msg)) throw new FrameError('frame is not a JSON object');
      out.push(msg);
    }
    return out;
  }

  private take(n: number): Buffer {
    if (n === 0) return Buffer.alloc(0);
    let first = this.chunks[0];
    if (first.length < n) {
      first = Buffer.concat(this.chunks);
      this.chunks = [first];
    }
    const out = first.subarray(0, n);
    if (first.length === n) this.chunks.shift();
    else this.chunks[0] = first.subarray(n);
    this.buffered -= n;
    return out;
  }
}
