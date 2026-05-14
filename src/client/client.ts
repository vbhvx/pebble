// The Pebble client library. Any node can coordinate any request; the client picks nodes in
// rotation and moves to the next one only when it cannot reach a node at all. It never retries an
// operation that reached a node and failed (UNAVAILABLE or TIMEOUT): such a put may or may not have
// happened, and only the caller can decide whether to repeat it.
import { RpcClient, PebbleError } from '../net/rpc.ts';
import type { Version } from '../storage/record.ts';

export { PebbleError };

export interface ClientOptions {
  /** Seed nodes as "host:port". */
  nodes: string[];
  /** Deadline per operation. */
  timeoutMs?: number;
}

export interface ReadOptions {
  r?: number;
  w?: number;
  mode?: 'atomic' | 'fast';
}

export interface WriteOptions {
  w?: number;
  r?: number;
  mode?: 'atomic' | 'fast';
}

export interface GetResult {
  found: boolean;
  value?: string;
  version: Version | null;
}

export function parseAddr(s: string): { host: string; port: number } {
  const i = s.lastIndexOf(':');
  if (i < 0) return { host: '127.0.0.1', port: Number(s) };
  return { host: s.slice(0, i) || '127.0.0.1', port: Number(s.slice(i + 1)) };
}

export class PebbleClient {
  private conns: RpcClient[];
  private next = 0;
  readonly timeoutMs: number;

  constructor(opts: ClientOptions) {
    if (!opts.nodes.length) throw new Error('at least one node address is needed');
    this.conns = opts.nodes.map((a) => {
      const { host, port } = parseAddr(a);
      return new RpcClient(host, port, 1000);
    });
    this.timeoutMs = opts.timeoutMs ?? 3000;
  }

  /** Send to the next node in rotation; on a connection failure, try the others once each. */
  async call(op: string, args: Record<string, unknown> = {}, timeoutMs = this.timeoutMs): Promise<Record<string, unknown>> {
    const start = this.next++ % this.conns.length;
    let last: Error | null = null;
    for (let i = 0; i < this.conns.length; i++) {
      const c = this.conns[(start + i) % this.conns.length];
      try {
        return await c.call(op, args, timeoutMs);
      } catch (e) {
        if ((e as PebbleError).code !== 'CONNECTION') throw e;
        last = e as Error;
      }
    }
    throw new PebbleError('UNAVAILABLE', `no node reachable: ${last?.message}`);
  }

  /** Send to one specific seed (by index), without failover. */
  callAt(index: number, op: string, args: Record<string, unknown> = {}, timeoutMs = this.timeoutMs): Promise<Record<string, unknown>> {
    return this.conns[index].call(op, args, timeoutMs);
  }

  async get(key: string, opts: ReadOptions = {}): Promise<GetResult> {
    const r = await this.call('get', { key, ...opts });
    return { found: r.found as boolean, value: r.found ? (r.value as string) : undefined, version: (r.version as Version) ?? null };
  }

  async put(key: string, value: string, opts: WriteOptions = {}): Promise<{ version: Version }> {
    const r = await this.call('put', { key, value, ...opts });
    return { version: r.version as Version };
  }

  async del(key: string, opts: WriteOptions = {}): Promise<{ version: Version }> {
    const r = await this.call('del', { key, ...opts });
    return { version: r.version as Version };
  }

  status(): Promise<Record<string, unknown>> {
    return this.call('status');
  }

  cluster(): Promise<Record<string, unknown>> {
    return this.call('cluster');
  }

  locate(key: string): Promise<Record<string, unknown>> {
    return this.call('locate', { key });
  }

  inspect(key: string): Promise<Record<string, unknown>> {
    return this.call('inspect', { key });
  }

  close(): void {
    for (const c of this.conns) c.close();
  }
}
