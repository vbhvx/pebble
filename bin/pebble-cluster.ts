#!/usr/bin/env node
// pebble-cluster: start and stop a local cluster of pebble-node processes from a config file.
//   pebble-cluster start --config cluster.json --dir <dir> [--fsync sync|periodic]
//   pebble-cluster stop --dir <dir>
//   pebble-cluster demo            three nodes on 6501-6503 in a fresh /tmp directory, sample data
// PIDs are kept in <dir>/pids.json; stop signals only those PIDs.
import fs from 'node:fs';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { RpcClient } from '../src/net/rpc.ts';
import { PebbleClient } from '../src/client/client.ts';
import type { RingConfig } from '../src/ring/ring.ts';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const args = process.argv.slice(2);
const cmd = args[0];
const flag = (name: string) => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 ? args[i + 1] : undefined;
};

async function waitUp(port: number): Promise<void> {
  for (let i = 0; i < 200; i++) {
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
  throw new Error(`node on ${port} did not start`);
}

/** Wait until every node sees every other node as up (nodes that booted first saw the others refuse). */
async function waitHealthy(config: RingConfig): Promise<void> {
  for (let i = 0; i < 200; i++) {
    let ok = true;
    for (const n of config.nodes) {
      const c = new RpcClient('127.0.0.1', n.port, 300);
      try {
        const st = await c.call('status', {}, 1000);
        if (Object.values(st.peers as Record<string, { up: boolean }>).some((p) => !p.up)) ok = false;
      } catch {
        ok = false;
      } finally {
        c.close();
      }
    }
    if (ok) return;
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error('nodes started but do not all see each other');
}

async function start(configFile: string, dir: string, fsync: string): Promise<void> {
  const config = JSON.parse(fs.readFileSync(configFile, 'utf8')) as RingConfig;
  fs.mkdirSync(dir, { recursive: true });
  const pids: Record<string, number> = {};
  for (const n of config.nodes) {
    const log = fs.openSync(path.join(dir, `${n.id}.log`), 'a');
    const p = spawn(process.execPath, [path.join(ROOT, 'bin/pebble-node.ts'), '--config', path.resolve(configFile), '--id', n.id, '--dir', path.join(dir, n.id), '--fsync', fsync], { detached: true, stdio: ['ignore', log, log] });
    p.unref();
    pids[n.id] = p.pid!;
  }
  fs.writeFileSync(path.join(dir, 'pids.json'), JSON.stringify(pids, null, 2));
  for (const n of config.nodes) await waitUp(n.port);
  await waitHealthy(config);
  console.log(`started ${config.nodes.map((n) => `${n.id} (pid ${pids[n.id]}, port ${n.port})`).join(', ')}\ndata and logs: ${dir}\nstop with: node bin/pebble-cluster.ts stop --dir ${dir}`);
}

function stop(dir: string): void {
  const file = path.join(dir, 'pids.json');
  if (!fs.existsSync(file)) throw new Error(`no ${file}`);
  const pids = JSON.parse(fs.readFileSync(file, 'utf8')) as Record<string, number>;
  for (const [id, pid] of Object.entries(pids)) {
    try {
      process.kill(pid, 'SIGTERM');
      console.log(`stopped ${id} (pid ${pid})`);
    } catch {
      console.log(`${id} (pid ${pid}) was not running`);
    }
  }
  fs.rmSync(file);
}

try {
  if (cmd === 'start') {
    const config = flag('config');
    const dir = flag('dir');
    if (!config || !dir) throw new Error('usage: pebble-cluster start --config <file> --dir <dir>');
    await start(config, dir, flag('fsync') ?? 'sync');
  } else if (cmd === 'stop') {
    const dir = flag('dir');
    if (!dir) throw new Error('usage: pebble-cluster stop --dir <dir>');
    stop(dir);
    if (args.includes('--clean')) {
      await new Promise((r) => setTimeout(r, 500));
      fs.rmSync(dir, { recursive: true, force: true });
      console.log(`removed ${dir}`);
    }
  } else if (cmd === 'demo') {
    const dir = fs.mkdtempSync('/tmp/pebble-demo-');
    const config: RingConfig = { epoch: 1, n: 3, r: 2, w: 2, vnodes: 64, nodes: [1, 2, 3].map((i) => ({ id: `n${i}`, host: '127.0.0.1', port: 6500 + i })) };
    const file = path.join(dir, 'cluster.json');
    fs.writeFileSync(file, JSON.stringify(config, null, 2));
    await start(file, dir, 'sync');
    const c = new PebbleClient({ nodes: config.nodes.map((n) => `127.0.0.1:${n.port}`) });
    const names = ['Ada', 'Grace', 'Edsger', 'Barbara', 'Leslie', 'Margaret', 'Donald', 'Frances', 'Butler', 'Radia'];
    for (let i = 0; i < 1000; i += 50) await Promise.all(Array.from({ length: 50 }, (_, j) => c.put(`user:${i + j}`, JSON.stringify({ name: names[(i + j) % names.length], visits: (i + j) % 17 }))));
    c.close();
    console.log(`loaded 1,000 sample keys (user:0 .. user:999)\nconfig: ${file}\ntry: node bin/pebble.ts status   |   node bin/pebble.ts get user:7\nstop and delete: node bin/pebble-cluster.ts stop --dir ${dir} --clean`);
  } else {
    console.log('usage: pebble-cluster start --config <file> --dir <dir> [--fsync sync|periodic] | stop --dir <dir> [--clean] | demo');
    process.exitCode = cmd ? 2 : 0;
  }
} catch (e) {
  console.error(`error: ${(e as Error).message}`);
  process.exitCode = 1;
}
// Open client sockets must not keep a finished command alive.
process.exit(process.exitCode ?? 0);
