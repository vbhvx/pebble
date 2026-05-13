#!/usr/bin/env node
// pebble-dashboard: serves the static site in web/ and a read-only JSON view of a running cluster.
//   pebble-dashboard [--seeds 127.0.0.1:6501,127.0.0.1:6502,127.0.0.1:6503] [--port 6590]
//   /                 landing        /docs  /benchmarks  static pages
//   /dashboard        live view: ring, node health, storage, hints, latencies (polls /api/status)
//   /api/status       every node's status as the node reports it, plus the ring file
//   /api/locate?key=  the cluster's own answer for where a key lives (the page also computes it itself)
//   /src/ring/*.ts    the ring code, types stripped, so the browser computes the same placement (INV-7)
// Binds to 127.0.0.1 only. It never writes to the cluster.
import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { stripTypeScriptTypes } from 'node:module';
import { fileURLToPath } from 'node:url';
import { RpcClient } from '../src/net/rpc.ts';
import { parseAddr } from '../src/client/client.ts';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const WEB = path.join(ROOT, 'web');
const a = process.argv.slice(2);
const flag = (n: string, d: string) => {
  const i = a.indexOf(n);
  return i >= 0 ? a[i + 1] : d;
};
const seeds = flag('--seeds', '127.0.0.1:6501,127.0.0.1:6502,127.0.0.1:6503').split(',');
const port = Number(flag('--port', '6590'));

const conns = new Map<string, RpcClient>();
function conn(addr: string): RpcClient {
  let c = conns.get(addr);
  if (!c) {
    const { host, port } = parseAddr(addr);
    c = new RpcClient(host, port, 500);
    conns.set(addr, c);
  }
  return c;
}
const call = (addr: string, op: string, args: Record<string, unknown> = {}) => conn(addr).call(op, args, 1200);

async function ringFile(): Promise<Record<string, any> | null> {
  for (const s of seeds) {
    try {
      return (await call(s, 'cluster')) as Record<string, any>;
    } catch {
      /* try the next seed */
    }
  }
  return null;
}

async function status() {
  const cl = await ringFile();
  const nodes: { id: string; host: string; port: number }[] = cl?.ring?.current?.nodes ?? seeds.map((s, i) => ({ id: `seed${i + 1}`, ...parseAddr(s) }));
  const out = await Promise.all(
    nodes.map(async (n) => {
      const addr = `${n.host}:${n.port}`;
      try {
        return { id: n.id, addr, up: true, status: await call(addr, 'status') };
      } catch (e) {
        return { id: n.id, addr, up: false, error: (e as Error).message };
      }
    }),
  );
  return { time: Date.now(), ring: cl?.ring ?? null, nodes: out };
}

const types: Record<string, string> = { '.html': 'text/html; charset=utf-8', '.css': 'text/css', '.js': 'text/javascript', '.svg': 'image/svg+xml', '.png': 'image/png', '.json': 'application/json', '.woff2': 'font/woff2' };
const pages: Record<string, string> = { '/': 'index.html', '/docs': 'docs.html', '/dashboard': 'dashboard.html', '/benchmarks': 'benchmarks.html' };

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url ?? '/', 'http://127.0.0.1');
  const send = (code: number, type: string, body: string | Buffer) => {
    res.writeHead(code, { 'content-type': type, 'cache-control': 'no-store' });
    res.end(body);
  };
  try {
    if (url.pathname === '/api/status') return send(200, types['.json'], JSON.stringify(await status()));
    if (url.pathname === '/api/locate') {
      const key = url.searchParams.get('key') ?? '';
      for (const s of seeds) {
        try {
          return send(200, types['.json'], JSON.stringify(await call(s, 'locate', { key })));
        } catch (e) {
          if ((e as { code?: string }).code === 'BAD_REQUEST') return send(400, types['.json'], JSON.stringify({ error: (e as Error).message }));
        }
      }
      return send(503, types['.json'], JSON.stringify({ error: 'no node reachable' }));
    }
    if (/^\/src\/ring\/[a-z0-9]+\.ts$/.test(url.pathname)) {
      const file = path.join(ROOT, url.pathname);
      return send(200, types['.js'], stripTypeScriptTypes(fs.readFileSync(file, 'utf8')));
    }
    const rel = pages[url.pathname] ?? decodeURIComponent(url.pathname).replace(/^\/+/, '');
    const file = path.resolve(WEB, rel);
    if (!file.startsWith(WEB + path.sep) || !fs.existsSync(file) || !fs.statSync(file).isFile()) return send(404, 'text/plain', 'not found');
    return send(200, types[path.extname(file)] ?? 'application/octet-stream', fs.readFileSync(file));
  } catch (e) {
    send(500, 'text/plain', (e as Error).message);
  }
});
server.listen(port, '127.0.0.1', () => console.log(`pebble dashboard on http://127.0.0.1:${port}  (seeds ${seeds.join(', ')})`));
