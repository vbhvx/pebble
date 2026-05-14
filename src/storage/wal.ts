// Write-ahead log: frames of [u32 length][u32 crc32(payload)][payload], appended with group commit.
//
// Group commit: append() queues a frame and returns a promise. Frames queued in one event-loop turn
// are written together; under fsync 'sync' the promise resolves only after an fdatasync covering
// them completes. While one fdatasync is in flight, new frames gather and go in the next batch, so
// many concurrent writers share each fsync (the pipeline that makes 'sync' affordable).
import fs from 'node:fs';
import zlib from 'node:zlib';
import { writeAll } from './fsutil.ts';

export type FsyncPolicy = 'sync' | 'periodic' | 'none';

export const FRAME_HEADER = 8;
/** A frame longer than this cannot be ours (values are capped at 1 MiB, batches at 16 MiB). */
export const MAX_FRAME = 64 * 1024 * 1024;
/** Smallest valid payload: one record with empty node and key and a tombstone. */
export const MIN_PAYLOAD = 1;

export function frame(payload: Buffer): Buffer {
  const out = Buffer.allocUnsafe(FRAME_HEADER + payload.length);
  out.writeUInt32BE(payload.length, 0);
  out.writeUInt32BE(zlib.crc32(payload), 4);
  payload.copy(out, FRAME_HEADER);
  return out;
}

export interface FrameScan {
  payloads: Buffer[];
  /** Offset just past the last valid frame. */
  validEnd: number;
  /** 'clean' = file ends exactly after a frame; 'torn' = a bad final frame (safe to cut at validEnd);
   *  'corrupt' = a bad frame with real data after it (refuse; do not guess). */
  status: 'clean' | 'torn' | 'corrupt';
  reason?: string;
}

function validFrameAt(buf: Buffer, off: number): boolean {
  if (buf.length - off < FRAME_HEADER) return false;
  const len = buf.readUInt32BE(off);
  if (len < MIN_PAYLOAD || len > MAX_FRAME || off + FRAME_HEADER + len > buf.length) return false;
  return zlib.crc32(buf.subarray(off + FRAME_HEADER, off + FRAME_HEADER + len)) === buf.readUInt32BE(off + 4);
}

/**
 * Parse frames from a whole file. When a frame is bad (short, impossible length, past the end, or
 * failing its CRC), look for any valid frame after it. None: the bad frame is a torn tail, which is
 * what a crash mid-append leaves (including a tail of zeros from a file system that extended the
 * file before the data landed), and it is safe to cut. Some: real data follows the damage, so the
 * log is corrupt and recovery must refuse rather than skip or guess.
 */
export function scanFrames(buf: Buffer): FrameScan {
  const payloads: Buffer[] = [];
  let off = 0;
  while (off < buf.length) {
    let reason: string | null = null;
    let end = off;
    if (buf.length - off < FRAME_HEADER) reason = 'short frame header';
    else {
      const len = buf.readUInt32BE(off);
      end = off + FRAME_HEADER + len;
      if (len < MIN_PAYLOAD || len > MAX_FRAME) reason = `impossible frame length ${len}`;
      else if (end > buf.length) reason = `frame of ${len} bytes runs past end of file`;
      else if (zlib.crc32(buf.subarray(off + FRAME_HEADER, end)) !== buf.readUInt32BE(off + 4)) reason = 'checksum mismatch';
    }
    if (reason !== null) {
      for (let p = off + 1; p + FRAME_HEADER <= buf.length; p++) {
        if (validFrameAt(buf, p)) {
          return { payloads, validEnd: off, status: 'corrupt', reason: `${reason} at offset ${off}, with a valid record at offset ${p} after it` };
        }
      }
      return { payloads, validEnd: off, status: 'torn', reason: `${reason} at offset ${off}` };
    }
    payloads.push(buf.subarray(off + FRAME_HEADER, end));
    off = end;
  }
  return { payloads, validEnd: off, status: 'clean' };
}

interface Waiter {
  resolve: () => void;
  reject: (e: Error) => void;
}

export class WalWriter {
  readonly path: string;
  private fd: number;
  size: number;
  private pending: Buffer[] = [];
  private waiters: Waiter[] = [];
  private inflight = false;
  private scheduled = false;
  private barriers: (() => void)[] = [];
  private timer: NodeJS.Timeout | null = null;
  private failed: Error | null = null;
  syncs = 0;
  batches = 0;
  /** Bytes known to be on stable storage (for drills that simulate power loss). */
  syncedSize: number;
  /** Drills only: told after every completed fsync (and rotation) how far the file is durable. */
  onSynced: ((file: string, bytes: number) => void) | null = null;

  readonly policy: FsyncPolicy;
  readonly periodMs: number;

  constructor(file: string, policy: FsyncPolicy, periodMs = 100) {
    this.policy = policy;
    this.periodMs = periodMs;
    this.path = file;
    this.fd = fs.openSync(file, 'a');
    this.size = fs.fstatSync(this.fd).size;
    this.syncedSize = this.size;
    if (policy === 'periodic') {
      this.timer = setInterval(() => this.periodicSync(), periodMs);
      this.timer.unref();
    }
  }

  append(payload: Buffer): Promise<void> {
    if (this.failed) return Promise.reject(this.failed);
    this.pending.push(frame(payload));
    return new Promise((resolve, reject) => {
      this.waiters.push({ resolve, reject });
      this.kick();
    });
  }

  private kick(): void {
    if (this.inflight || this.scheduled || this.barriers.length) return;
    this.scheduled = true;
    setImmediate(() => {
      this.scheduled = false;
      this.writeBatch();
    });
  }

  private writeBatch(): void {
    if (this.inflight || this.pending.length === 0 || this.barriers.length) return;
    const buf = this.pending.length === 1 ? this.pending[0] : Buffer.concat(this.pending);
    const waiters = this.waiters;
    this.pending = [];
    this.waiters = [];
    this.batches++;
    try {
      writeAll(this.fd, buf);
    } catch (e) {
      this.fail(e as Error, waiters);
      return;
    }
    this.size += buf.length;
    if (this.policy !== 'sync') {
      for (const w of waiters) w.resolve();
      return;
    }
    this.inflight = true;
    const target = this.size;
    fs.fdatasync(this.fd, (err) => {
      this.inflight = false;
      this.syncs++;
      if (err) {
        this.fail(err, waiters);
        return;
      }
      this.syncedSize = target;
      this.onSynced?.(this.path, target);
      for (const w of waiters) w.resolve();
      this.afterIdle();
    });
  }

  private afterIdle(): void {
    if (this.barriers.length) {
      // Let the resolved writers' continuations (memtable inserts) run first, then the barrier.
      setImmediate(() => this.runBarriers());
    } else if (this.pending.length) {
      this.writeBatch();
    }
  }

  private runBarriers(): void {
    if (this.inflight) return;
    const fns = this.barriers;
    this.barriers = [];
    for (const fn of fns) fn();
    if (this.pending.length) this.kick();
  }

  /**
   * Run fn when no write is in flight and every resolved append's continuation has run. New appends
   * wait (queued) until fn returns. Used to rotate the log at a flush.
   */
  barrier(fn: () => void): void {
    this.barriers.push(fn);
    if (!this.inflight && this.barriers.length === 1) setImmediate(() => this.runBarriers());
  }

  private periodicSync(): void {
    if (this.inflight || this.failed) return;
    const target = this.size;
    if (target === this.syncedSize) return;
    this.inflight = true;
    fs.fdatasync(this.fd, (err) => {
      this.inflight = false;
      this.syncs++;
      if (err) this.failed = err;
      else {
        this.syncedSize = target;
        this.onSynced?.(this.path, target);
      }
      this.afterIdle();
    });
  }

  private fail(e: Error, waiters: Waiter[]): void {
    this.failed = e;
    for (const w of waiters) w.reject(e);
    for (const w of this.waiters) w.reject(e);
    this.waiters = [];
    this.pending = [];
  }

  /** Switch to a new file. Call only from inside a barrier. */
  rotate(next: string): void {
    if (this.policy !== 'sync') fs.fdatasyncSync(this.fd);
    fs.closeSync(this.fd);
    (this as { path: string }).path = next;
    this.fd = fs.openSync(next, 'a');
    this.size = 0;
    this.syncedSize = 0;
    this.onSynced?.(next, 0);
  }

  /** Flush what is queued and close. */
  async close(): Promise<void> {
    if (this.timer) clearInterval(this.timer);
    if (this.pending.length) {
      await new Promise<void>((resolve) => {
        this.waiters.push({ resolve, reject: () => resolve() });
        this.kick();
      });
    }
    await new Promise<void>((resolve) => this.barrier(resolve));
    try {
      fs.fdatasyncSync(this.fd);
    } catch {
      /* already failed */
    }
    fs.closeSync(this.fd);
  }
}

export function readWalFile(file: string): FrameScan {
  return scanFrames(fs.readFileSync(file));
}
