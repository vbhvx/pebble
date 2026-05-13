#!/usr/bin/env node
// pebble-node: run one Pebble node.
import fs from 'node:fs';
import { PebbleNode, type Mode } from '../src/node/node.ts';
import { parseAddr } from '../src/client/client.ts';
import type { RingConfig } from '../src/ring/ring.ts';
import type { FsyncPolicy } from '../src/storage/wal.ts';

const HELP = `pebble-node: run one node of a Pebble cluster

  --config <file>          cluster config (cluster.json)            required
  --id <id>                this node's id                            required
  --dir <dir>              data directory                            required
  --port <port>            listen port, if this node is not in the config yet (a node being added)
  --fsync sync|periodic|none   WAL durability (default sync: ack after fsync)
  --mode atomic|fast       default consistency mode (default atomic)
  --peer <id>=<host:port>  reach a peer at another address (repeatable; the fault proxy uses it)
  --no-hints               do not store hints for unreachable replicas
  --clock-skew-ms <ms>     shift this node's clock (drills only)
  --replica-timeout-ms <ms>   per-replica request timeout (default 500)
  --memtable-bytes <n>     flush threshold (default 4 MiB)
  --debug-sync-marker      record the fsynced WAL offset in data/.synced (power-loss drills)
  --quiet                  no log lines
`;

const args = process.argv.slice(2);
const opts: Record<string, string | boolean> = {};
const peers: Record<string, { host: string; port: number }> = {};
for (let i = 0; i < args.length; i++) {
  const a = args[i];
  if (a === '--help' || a === '-h') {
    process.stdout.write(HELP);
    process.exit(0);
  }
  if (a === '--no-hints' || a === '--quiet' || a === '--debug-sync-marker') opts[a.slice(2)] = true;
  else if (a === '--peer') {
    const [id, addr] = args[++i].split('=');
    peers[id] = parseAddr(addr);
  } else if (a.startsWith('--')) opts[a.slice(2)] = args[++i];
  else {
    console.error(`unexpected argument ${a}\n\n${HELP}`);
    process.exit(2);
  }
}
for (const req of ['config', 'id', 'dir']) {
  if (!opts[req]) {
    console.error(`--${req} is required\n\n${HELP}`);
    process.exit(2);
  }
}
const config = JSON.parse(fs.readFileSync(String(opts.config), 'utf8')) as RingConfig;
const node = new PebbleNode({
  id: String(opts.id),
  dir: String(opts.dir),
  config,
  port: opts.port ? Number(opts.port) : undefined,
  fsync: (opts.fsync as FsyncPolicy) ?? 'sync',
  mode: (opts.mode as Mode) ?? 'atomic',
  peerRoutes: peers,
  hints: !opts['no-hints'],
  clockSkewMs: opts['clock-skew-ms'] ? Number(opts['clock-skew-ms']) : 0,
  replicaTimeoutMs: opts['replica-timeout-ms'] ? Number(opts['replica-timeout-ms']) : undefined,
  memtableBytes: opts['memtable-bytes'] ? Number(opts['memtable-bytes']) : undefined,
  syncMarker: !!opts['debug-sync-marker'],
  log: opts.quiet ? undefined : (line) => process.stdout.write(line + '\n'),
});

let stopping = false;
const shutdown = async (sig: string) => {
  if (stopping) return;
  stopping = true;
  node.log('node.stopping', { signal: sig });
  await node.stop();
  process.exit(0);
};
process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));

try {
  await node.start();
} catch (e) {
  console.error(JSON.stringify({ t: new Date().toISOString(), node: opts.id, event: 'node.start_failed', error: (e as Error).message }));
  process.exit(1);
}
