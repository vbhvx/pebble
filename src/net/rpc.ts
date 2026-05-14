// Multiplexed request/response over one TCP connection: each request carries an id, replies come
// back in any order. Used by clients, by nodes talking to each other, and by the dashboard.
import net from 'node:net';
import { FrameReader, FrameError, encodeFrame } from './frame.ts';

export type ErrorCode = 'UNAVAILABLE' | 'TIMEOUT' | 'BAD_REQUEST' | 'TOO_LARGE' | 'WRONG_EPOCH' | 'NOT_READY' | 'INTERNAL' | 'CONNECTION';

export class PebbleError extends Error {
  readonly code: ErrorCode;
  readonly details?: Record<string, unknown>;
  constructor(code: ErrorCode, message: string, details?: Record<string, unknown>) {
    super(message);
    this.name = 'PebbleError';
    this.code = code;
    this.details = details;
  }
}

export interface Request {
  id: number;
  op: string;
  [k: string]: unknown;
}

type Reply = Record<string, unknown>;

interface Pending {
  resolve: (r: Reply) => void;
  reject: (e: Error) => void;
  timer: NodeJS.Timeout;
}

/** A lazily connected, auto-reconnecting RPC client for one address. */
export class RpcClient {
  readonly host: string;
  readonly port: number;
  private sock: net.Socket | null = null;
  private connecting: Promise<net.Socket> | null = null;
  private pending = new Map<number, Pending>();
  private nextId = 1;
  private closed = false;
  connectTimeoutMs: number;
  private connectingSock: net.Socket | null = null;

  constructor(host: string, port: number, connectTimeoutMs = 1000) {
    this.host = host;
    this.port = port;
    this.connectTimeoutMs = connectTimeoutMs;
  }

  private connect(): Promise<net.Socket> {
    if (this.sock) return Promise.resolve(this.sock);
    if (this.connecting) return this.connecting;
    this.connecting = new Promise<net.Socket>((resolve, reject) => {
      const s = net.connect({ host: this.host, port: this.port });
      // Each attempt settles its own promise exactly once. A late 'close' from an earlier socket must
      // not clear `this.connecting` of a newer attempt: that orphaned the newer promise, and every
      // caller waiting on it (pings, hint replay) hung forever when the attempt then failed.
      let attemptOpen = true;
      this.connectingSock = s;
      s.setNoDelay(true);
      const reader = new FrameReader();
      const timer = setTimeout(() => {
        attemptOpen = false;
        if (this.connectingSock === s) this.connecting = null;
        s.destroy();
        reject(new PebbleError('CONNECTION', `connect to ${this.host}:${this.port} timed out`));
      }, this.connectTimeoutMs);
      s.once('connect', () => {
        clearTimeout(timer);
        attemptOpen = false;
        this.sock = s;
        if (this.connectingSock === s) this.connecting = null;
        resolve(s);
      });
      s.on('data', (chunk) => {
        let msgs: unknown[];
        try {
          msgs = reader.push(chunk);
        } catch {
          s.destroy();
          return;
        }
        for (const m of msgs as Reply[]) {
          const p = this.pending.get(m.id as number);
          if (!p) continue; // a reply after its timeout
          this.pending.delete(m.id as number);
          clearTimeout(p.timer);
          if (m.ok) p.resolve(m);
          else p.reject(new PebbleError((m.code as ErrorCode) ?? 'INTERNAL', String(m.message ?? 'error'), m.details as Record<string, unknown> | undefined));
        }
      });
      const onGone = (err?: Error) => {
        clearTimeout(timer);
        if (this.sock === s) this.sock = null;
        if (attemptOpen) {
          attemptOpen = false;
          if (this.connectingSock === s) this.connecting = null;
          reject(new PebbleError('CONNECTION', `cannot connect to ${this.host}:${this.port}${err ? ': ' + err.message : ''}`));
        }
        for (const [id, p] of this.pending) {
          if ((p as Pending & { sock?: net.Socket }).sock !== s) continue;
          this.pending.delete(id);
          clearTimeout(p.timer);
          p.reject(new PebbleError('CONNECTION', `connection to ${this.host}:${this.port} lost`));
        }
      };
      s.on('error', onGone);
      s.on('close', () => onGone());
    });
    return this.connecting;
  }

  async call(op: string, args: Record<string, unknown> = {}, timeoutMs = 2000): Promise<Reply> {
    if (this.closed) throw new PebbleError('CONNECTION', 'client closed');
    const sock = await this.connect();
    const id = this.nextId++;
    return new Promise<Reply>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new PebbleError('TIMEOUT', `${op} to ${this.host}:${this.port} timed out after ${timeoutMs} ms`));
      }, timeoutMs);
      const p: Pending & { sock?: net.Socket } = { resolve, reject, timer, sock };
      this.pending.set(id, p);
      try {
        sock.write(encodeFrame({ ...args, id, op }));
      } catch (e) {
        this.pending.delete(id);
        clearTimeout(timer);
        reject(new PebbleError('TOO_LARGE', (e as Error).message));
      }
    });
  }

  get inflight(): number {
    return this.pending.size;
  }

  close(): void {
    this.closed = true;
    this.sock?.destroy();
    for (const p of this.pending.values()) {
      clearTimeout(p.timer);
      p.reject(new PebbleError('CONNECTION', 'client closed'));
    }
    this.pending.clear();
  }
}

export type Handler = (req: Request, conn: net.Socket) => Promise<Reply | void> | Reply | void;

/** Serves requests: each frame is dispatched to the handler, the reply carries the same id. */
export function serve(handler: Handler, onError?: (e: Error) => void): net.Server {
  const sockets = new Set<net.Socket>();
  const server = net.createServer((sock) => {
    sockets.add(sock);
    sock.setNoDelay(true);
    const reader = new FrameReader();
    sock.on('data', (chunk) => {
      let msgs: unknown[];
      try {
        msgs = reader.push(chunk);
      } catch (e) {
        // A framing error poisons the stream: answer once and close only this connection.
        if (!sock.destroyed) sock.end(encodeFrame({ id: 0, ok: false, code: 'BAD_REQUEST', message: (e as FrameError).message }));
        sock.destroy();
        return;
      }
      for (const m of msgs as Request[]) {
        const id = typeof m.id === 'number' ? m.id : 0;
        const send = (reply: Reply) => {
          if (sock.destroyed) return;
          try {
            sock.write(encodeFrame({ ...reply, id }));
          } catch (e) {
            sock.write(encodeFrame({ id, ok: false, code: 'TOO_LARGE', message: (e as Error).message }));
          }
        };
        let r: Promise<Reply | void> | Reply | void;
        try {
          r = handler(m, sock);
        } catch (e) {
          send(errorReply(e));
          continue;
        }
        Promise.resolve(r).then(
          (res) => send({ ok: true, ...(res ?? {}) }),
          (e) => {
            if (!(e instanceof PebbleError)) onError?.(e as Error);
            send(errorReply(e));
          },
        );
      }
    });
    sock.on('error', () => sock.destroy());
    sock.on('close', () => sockets.delete(sock));
  });
  const close = server.close.bind(server);
  server.close = (cb?: (err?: Error) => void) => {
    for (const s of sockets) s.destroy();
    return close(cb);
  };
  return server;
}

function errorReply(e: unknown): Reply {
  if (e instanceof PebbleError) return { ok: false, code: e.code, message: e.message, ...(e.details ? { details: e.details } : {}) };
  return { ok: false, code: 'INTERNAL', message: (e as Error)?.message ?? String(e) };
}
