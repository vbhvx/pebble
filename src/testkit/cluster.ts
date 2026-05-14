// A local cluster of real pebble-node processes for tests, drills and benchmarks. Data lives in a
// fresh mktemp directory under /tmp that stop() deletes. With proxies on, every ordered pair of
// nodes talks through its own FaultProxy, so a test can cut any link.
import fs from 'node:fs';
import path from 'node:path';
import { spawn, type ChildProcess } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { RpcClient } from '../net/rpc.ts';
import { PebbleClient } from '../client/client.ts';
import type { RingConfig, NodeInfo } from '../ring/ring.ts';
import { FaultProxy } from './proxy.ts';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');
const NODE_BIN = path.join(ROOT, 'bin/pebble-node.ts');

export interface ClusterOptions {
  nodes?: number;
  basePort: number;
  n?: number;
  r?: number;
  w?: number;
  vnodes?: number;
  fsync?: 'sync' | 'periodic' | 'none';
  mode?: 'atomic' | 'fast';
  hints?: boolean;
  /** Put a FaultProxy on every node-to-node link, on ports from proxyBasePort. */
  proxyBasePort?: number;
  /** Extra flags per node id. */
  nodeArgs?: Record<string, string[]>;
  replicaTimeoutMs?: number;
  memtableBytes?: number;
  tag?: string;
  keep?: boolean;
}

export class LocalCluster {
  readonly dir: string;
  readonly opts: ClusterOptions;
  config: RingConfig;
  readonly configFile: string;
  readonly procs = new Map<string, ChildProcess>();
  readonly proxies = new Map<string, FaultProxy>();
  readonly extraNodes = new Map<string, NodeInfo>();
  private clients: PebbleClient[] = [];

  private constructor(opts: ClusterOptions) {
    this.opts = opts;
    this.dir = fs.mkdtempSync(`/tmp/pebble-${opts.tag ?? 'cluster'}-`);
    const count = opts.nodes ?? 3;
    this.config = {
      epoch: 1,
      n: opts.n ?? Math.min(3, count),
      r: opts.r ?? Math.min(2, count),
      w: opts.w ?? Math.min(2, count),
      vnodes: opts.vnodes ?? 64,
      nodes: Array.from({ length: count }, (_, i) => ({ id: `n${i + 1}`, host: '127.0.0.1', port: opts.basePort + i })),
    };
    this.configFile = path.join(this.dir, 'cluster.json');
    fs.writeFileSync(this.configFile, JSON.stringify(this.config, null, 2));
  }

  static async start(opts: ClusterOptions): Promise<LocalCluster> {
    const c = new LocalCluster(opts);
    try {
      if (opts.proxyBasePort !== undefined) await c.startProxies();
      await Promise.all(c.config.nodes.map((n) => c.startNode(n.id)));
      await c.waitHealthy();
    } catch (e) {
      await c.stop();
      throw e;
    }
    return c;
  }

  private allNodes(): NodeInfo[] {
    return [...this.config.nodes, ...this.extraNodes.values()];
  }

  /** Proxy for traffic from a to b. Ports are assigned in a fixed order of (from, to) pairs. */
  private proxyPort(a: number, b: number, count: number): number {
    return this.opts.proxyBasePort! + a * count + b;
  }

  private async startProxies(): Promise<void> {
    const nodes = this.config.nodes;
    for (let a = 0; a < nodes.length; a++) {
      for (let b = 0; b < nodes.length; b++) {
        if (a === b) continue;
        const p = new FaultProxy(this.proxyPort(a, b, nodes.length), nodes[b].port);
        await p.listen();
        this.proxies.set(`${nodes[a].id}->${nodes[b].id}`, p);
      }
    }
  }

  nodeDir(id: string): string {
    return path.join(this.dir, id);
  }

  addr(id: string): string {
    const n = this.allNodes().find((x) => x.id === id);
    if (!n) throw new Error(`no node ${id}`);
    return `127.0.0.1:${n.port}`;
  }

  async startNode(id: string, extra: string[] = [], configFile = this.configFile): Promise<void> {
    const info = this.allNodes().find((n) => n.id === id);
    if (!info) throw new Error(`no node ${id}`);
    const args = [NODE_BIN, '--config', configFile, '--id', id, '--dir', this.nodeDir(id), '--port', String(info.port)];
    if (this.opts.fsync) args.push('--fsync', this.opts.fsync);
    if (this.opts.mode) args.push('--mode', this.opts.mode);
    if (this.opts.hints === false) args.push('--no-hints');
    if (this.opts.replicaTimeoutMs) args.push('--replica-timeout-ms', String(this.opts.replicaTimeoutMs));
    if (this.opts.memtableBytes) args.push('--memtable-bytes', String(this.opts.memtableBytes));
    for (const [key, p] of this.proxies) {
      const [from, to] = key.split('->');
      if (from === id) args.push('--peer', `${to}=127.0.0.1:${p.listenPort}`);
    }
    args.push(...(this.opts.nodeArgs?.[id] ?? []), ...extra);
    fs.mkdirSync(this.nodeDir(id), { recursive: true });
    const log = fs.openSync(path.join(this.dir, `${id}.log`), 'a');
    const proc = spawn(process.execPath, args, { stdio: ['ignore', log, log] });
    fs.closeSync(log);
    this.procs.set(id, proc);
    await this.waitReady(id, proc);
  }

  private async waitReady(id: string, proc: ChildProcess, timeoutMs = 15000): Promise<void> {
    const { port } = this.allNodes().find((n) => n.id === id)!;
    const deadline = Date.now() + timeoutMs;
    let exited = false;
    proc.once('exit', () => (exited = true));
    while (Date.now() < deadline) {
      if (exited) throw new Error(`${id} exited during start; log:\n${this.logTail(id)}`);
      const c = new RpcClient('127.0.0.1', port, 200);
      try {
        await c.call('ping', {}, 300);
        return;
      } catch {
        await new Promise((r) => setTimeout(r, 50));
      } finally {
        c.close();
      }
    }
    throw new Error(`${id} did not become ready; log:\n${this.logTail(id)}`);
  }

  /** Wait until every running node sees every other running node as up. */
  async waitHealthy(timeoutMs = 10000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    const running = this.allNodes().filter((n) => this.isRunning(n.id));
    while (Date.now() < deadline) {
      let ok = true;
      for (const n of running) {
        const c = new RpcClient('127.0.0.1', n.port, 300);
        try {
          const st = await c.call('status', {}, 1000);
          const peers = st.peers as Record<string, { up: boolean }>;
          for (const m of running) if (m.id !== n.id && peers[m.id] && !peers[m.id].up) ok = false;
        } catch {
          ok = false;
        } finally {
          c.close();
        }
      }
      if (ok) return;
      await new Promise((r) => setTimeout(r, 50));
    }
    throw new Error('cluster did not become healthy');
  }

  logTail(id: string, lines = 30): string {
    try {
      return fs.readFileSync(path.join(this.dir, `${id}.log`), 'utf8').trim().split('\n').slice(-lines).join('\n');
    } catch {
      return '(no log)';
    }
  }

  pid(id: string): number | undefined {
    return this.procs.get(id)?.pid;
  }

  isRunning(id: string): boolean {
    const p = this.procs.get(id);
    return !!p && p.exitCode === null && p.signalCode === null;
  }

  /** Kill a node we started (by its PID) and wait for it to exit. */
  async kill(id: string, signal: NodeJS.Signals = 'SIGKILL'): Promise<void> {
    const p = this.procs.get(id);
    if (!p || p.exitCode !== null || p.signalCode !== null) return;
    const done = new Promise<void>((r) => p.once('exit', () => r()));
    p.kill(signal);
    // A node that ignores SIGTERM for 5 s is killed. Only PIDs started here are ever signalled.
    const force = signal === 'SIGKILL' ? null : setTimeout(() => p.kill('SIGKILL'), 5000);
    await done;
    if (force) clearTimeout(force);
  }

  async restart(id: string, extra: string[] = []): Promise<void> {
    await this.kill(id);
    await this.startNode(id, extra);
  }

  /** A client whose seeds are the given nodes (all by default). */
  client(ids: string[] = this.config.nodes.map((n) => n.id), timeoutMs = 3000): PebbleClient {
    const c = new PebbleClient({ nodes: ids.map((id) => this.addr(id)), timeoutMs });
    this.clients.push(c);
    return c;
  }

  /** Cut every link between group a and group b (both directions). */
  partition(a: string[], b: string[], mode: 'blackhole' | 'reset' = 'blackhole'): void {
    for (const x of a) {
      for (const y of b) {
        this.proxies.get(`${x}->${y}`)?.setMode(mode);
        this.proxies.get(`${y}->${x}`)?.setMode(mode);
      }
    }
  }

  heal(): void {
    for (const p of this.proxies.values()) p.setMode('pass');
  }

  /** After a ring change: record the new config so restarted nodes start from it. */
  adoptConfig(config: RingConfig): void {
    this.config = config;
    fs.writeFileSync(this.configFile, JSON.stringify(config, null, 2));
  }

  /** Register a node that is not in the config yet (it will be added by a ring change). */
  defineExtraNode(id: string, port: number): NodeInfo {
    const info = { id, host: '127.0.0.1', port };
    this.extraNodes.set(id, info);
    return info;
  }

  async stop(): Promise<void> {
    for (const c of this.clients) c.close();
    await Promise.all([...this.procs.keys()].map((id) => this.kill(id, 'SIGTERM')));
    for (const p of this.proxies.values()) await p.close();
    if (!this.opts.keep) fs.rmSync(this.dir, { recursive: true, force: true });
  }
}
