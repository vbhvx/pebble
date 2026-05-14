// A fault-injecting TCP proxy, placed between two nodes. Modes:
//   pass       forward both ways (optionally delayed)
//   blackhole  accept and keep connections but deliver nothing until healed; bytes are held, not
//              dropped, as TCP retransmission would hold them, so after a heal they arrive late
//              (which the protocol must tolerate) instead of corrupting the stream
//   reset      close every connection and refuse new ones
import net from 'node:net';

export type ProxyMode = 'pass' | 'blackhole' | 'reset';

interface Pipe {
  client: net.Socket;
  upstream: net.Socket;
  held: { dir: 'up' | 'down'; data: Buffer }[];
}

export class FaultProxy {
  readonly listenPort: number;
  readonly targetPort: number;
  readonly host = '127.0.0.1';
  private server: net.Server;
  private pipes = new Set<Pipe>();
  mode: ProxyMode = 'pass';
  delayMs = 0;
  bytes = { up: 0, down: 0, held: 0 };

  constructor(listenPort: number, targetPort: number) {
    this.listenPort = listenPort;
    this.targetPort = targetPort;
    this.server = net.createServer((client) => this.accept(client));
  }

  listen(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.server.once('error', reject);
      this.server.listen(this.listenPort, this.host, () => resolve());
    });
  }

  private accept(client: net.Socket): void {
    if (this.mode === 'reset') {
      client.destroy();
      return;
    }
    const upstream = net.connect({ host: this.host, port: this.targetPort });
    const pipe: Pipe = { client, upstream, held: [] };
    this.pipes.add(pipe);
    const forward = (dir: 'up' | 'down', data: Buffer) => {
      if (this.mode === 'blackhole') {
        pipe.held.push({ dir, data });
        this.bytes.held += data.length;
        return;
      }
      const to = dir === 'up' ? upstream : client;
      this.bytes[dir] += data.length;
      if (this.delayMs > 0) setTimeout(() => to.destroyed || to.write(data), this.delayMs);
      else to.write(data);
    };
    client.on('data', (d) => forward('up', d));
    upstream.on('data', (d) => forward('down', d));
    const close = () => {
      client.destroy();
      upstream.destroy();
      this.pipes.delete(pipe);
    };
    client.on('error', close);
    upstream.on('error', close);
    client.on('close', close);
    upstream.on('close', close);
  }

  setMode(mode: ProxyMode): void {
    const was = this.mode;
    this.mode = mode;
    if (mode === 'reset') {
      for (const p of this.pipes) {
        p.client.destroy();
        p.upstream.destroy();
      }
      this.pipes.clear();
    }
    if (mode === 'pass' && was === 'blackhole') {
      for (const p of this.pipes) {
        for (const h of p.held) (h.dir === 'up' ? p.upstream : p.client).write(h.data);
        p.held = [];
      }
    }
  }

  close(): Promise<void> {
    for (const p of this.pipes) {
      p.client.destroy();
      p.upstream.destroy();
    }
    return new Promise((r) => this.server.close(() => r()));
  }
}
