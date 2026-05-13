#!/usr/bin/env node
// pebble: the command-line client and admin tool.
import fs from 'node:fs';
import path from 'node:path';
import { PebbleClient, parseAddr } from '../src/client/client.ts';
import { addNode, getRing, repairAll } from '../src/client/admin.ts';
import { RpcClient, PebbleError } from '../src/net/rpc.ts';
import { Ring, keyToken, type RingConfig } from '../src/ring/ring.ts';
import { readManifest } from '../src/storage/engine.ts';
import { SSTable } from '../src/storage/sstable.ts';
import { readWalFile } from '../src/storage/wal.ts';

const HELP = `pebble: client and admin tool for a Pebble cluster

usage: pebble [-h host:port]... [--json] <command>

  get <key> [--r N] [--mode atomic|fast]        read a key
  put <key> <value> [--w N] [--mode atomic|fast]
  del <key> [--w N]
  status                                        every node: health, storage, hints, latency
  ring                                          epoch, phase, nodes and the share each replicates
  locate <key>                                  token and preference list
  inspect <key>                                 the version each replica holds
  admin add-node --id <id> --port <port> [--config <cluster.json>]
                                                add a node (it must already be running); rewrites
                                                the config file when given
  admin repair                                  anti-entropy repair from every node
  admin flush | compact                         on every node
  admin hints on|off                            on every node
  check <node-or-data-dir> [--fix]              offline check of MANIFEST, tables, WAL and hints
  help

-h defaults to 127.0.0.1:6501 and may be repeated (the client fails over between them).
`;

const argv = process.argv.slice(2);
const seeds: string[] = [];
const flags: Record<string, string | boolean> = {};
const pos: string[] = [];
for (let i = 0; i < argv.length; i++) {
  const a = argv[i];
  if (a === '-h' || a === '--host') seeds.push(argv[++i]);
  else if (a === '--json' || a === '--fix') flags[a.slice(2)] = true;
  else if (a === '--help') pos.unshift('help');
  else if (a.startsWith('--')) flags[a.slice(2)] = argv[++i];
  else pos.push(a);
}
if (seeds.length === 0) seeds.push('127.0.0.1:6501');
const json = !!flags.json;
const out = (v: unknown, text: () => string) => console.log(json ? JSON.stringify(v, null, 2) : text());
const num = (v: unknown) => (v === undefined ? undefined : Number(v));
const mode = flags.mode as 'atomic' | 'fast' | undefined;

function pad(rows: string[][]): string {
  const w = rows[0].map((_, i) => Math.max(...rows.map((r) => (r[i] ?? '').length)));
  return rows.map((r) => r.map((c, i) => (c ?? '').padEnd(w[i])).join('  ').trimEnd()).join('\n');
}

function mb(n: number): string {
  return n >= 1 << 20 ? `${(n / (1 << 20)).toFixed(1)}M` : n >= 1024 ? `${(n / 1024).toFixed(0)}K` : `${n}`;
}

async function onEveryNode(op: string, args: Record<string, unknown> = {}, timeoutMs = 600_000): Promise<Record<string, unknown>> {
  const ring = await getRing(parseAddr(seeds[0]));
  const res: Record<string, unknown> = {};
  for (const n of ring.current.nodes) {
    const c = new RpcClient(n.host, n.port);
    try {
      res[n.id] = await c.call(op, args, timeoutMs);
    } catch (e) {
      res[n.id] = { error: (e as Error).message };
    } finally {
      c.close();
    }
  }
  return res;
}

async function status(): Promise<void> {
  const ring = await getRing(parseAddr(seeds[0]));
  const nodes = [...ring.current.nodes, ...(ring.next?.nodes.filter((n) => !ring.current.nodes.some((m) => m.id === n.id)) ?? [])];
  const rows: string[][] = [['NODE', 'ADDRESS', 'STATE', 'EPOCH', 'KEYS*', 'TABLES', 'MEMTABLE', 'WAL', 'HINTS', 'GET p50/p99 ms', 'PUT p50/p99 ms', 'PEERS DOWN']];
  const all: Record<string, unknown> = {};
  for (const n of nodes) {
    const c = new RpcClient(n.host, n.port, 500);
    try {
      const s = (await c.call('status', {}, 1500)) as Record<string, any>;
      all[n.id] = s;
      const down = Object.entries(s.peers as Record<string, { up: boolean }>).filter(([, p]) => !p.up).map(([id]) => id);
      rows.push([n.id, `${n.host}:${n.port}`, 'up', `${s.epoch} ${s.phase}`, String(s.storage.tableRecords + s.storage.memtableKeys), String(s.storage.tables), mb(s.storage.memtableBytes), mb(s.storage.walBytes), String(s.hints.total), `${s.ops.get.p50}/${s.ops.get.p99}`, `${s.ops.put.p50}/${s.ops.put.p99}`, down.join(',') || '-']);
    } catch (e) {
      all[n.id] = { error: (e as Error).message };
      rows.push([n.id, `${n.host}:${n.port}`, 'DOWN', '', '', '', '', '', '', '', '', '']);
    } finally {
      c.close();
    }
  }
  out(all, () => `${pad(rows)}\n\nring epoch ${ring.current.epoch} (${ring.phase}), N=${ring.current.n} R=${ring.current.r} W=${ring.current.w}, ${ring.current.vnodes} vnodes per node\n* keys = records in tables + memtable, an upper bound (overwritten versions and tombstones count until compaction)`);
}

function checkDir(dir: string, fix: boolean): boolean {
  const dataDir = fs.existsSync(path.join(dir, 'data', 'MANIFEST')) || fs.existsSync(path.join(dir, 'data')) ? path.join(dir, 'data') : dir;
  let ok = true;
  const say = (s: string) => console.log(s);
  const m = readManifest(dataDir);
  say(`${dataDir}`);
  say(m ? `  MANIFEST ok: ${m.tables.length} tables, WAL from segment ${m.walSeq}` : '  no MANIFEST (fresh or never flushed)');
  for (const t of m?.tables ?? []) {
    const file = path.join(dataDir, `sst-${String(t.seq).padStart(8, '0')}.sst`);
    try {
      const table = new SSTable(file, t.seq);
      const n = table.verify();
      table.close();
      say(`  ${path.basename(file)} ok: ${n} records, every block checksum verified`);
    } catch (e) {
      ok = false;
      say(`  ${path.basename(file)} BAD: ${(e as Error).message}`);
    }
  }
  const wals = fs.readdirSync(dataDir).filter((f) => /^wal-\d+\.log$/.test(f)).sort();
  wals.forEach((f, i) => {
    const file = path.join(dataDir, f);
    const scan = readWalFile(file);
    const size = fs.statSync(file).size;
    if (scan.status === 'clean') say(`  ${f} ok: ${scan.payloads.length} records`);
    else {
      const last = i === wals.length - 1;
      if (scan.status === 'corrupt' || !last) ok = false;
      say(`  ${f} ${scan.status.toUpperCase()}: ${scan.reason}; ${scan.payloads.length} good records, ${size - scan.validEnd} bytes after them${scan.status === 'torn' && last ? ' (recovery cuts this automatically)' : ''}`);
      if (fix) {
        fs.truncateSync(file, scan.validEnd);
        say(`    fixed: truncated to ${scan.validEnd} bytes`);
        if (scan.status === 'corrupt') say('    records after the damage were discarded');
      }
    }
  });
  const hintsDir = path.join(path.dirname(dataDir), 'hints');
  if (fs.existsSync(hintsDir)) {
    for (const f of fs.readdirSync(hintsDir)) {
      const scan = readWalFile(path.join(hintsDir, f));
      say(`  hints/${f}: ${scan.payloads.length} hints${scan.status === 'clean' ? '' : ` (${scan.status}: ${scan.reason})`}`);
    }
  }
  return ok || fix;
}

async function main(): Promise<number> {
  const [cmd, ...rest] = pos;
  const client = () => new PebbleClient({ nodes: seeds });
  switch (cmd) {
    case undefined:
    case 'help':
      process.stdout.write(HELP);
      return 0;
    case 'get': {
      const c = client();
      const r = await c.get(rest[0], { r: num(flags.r), mode });
      c.close();
      out(r, () => (r.found ? `${r.value}` : '(not found)'));
      return r.found ? 0 : 1;
    }
    case 'put': {
      if (rest.length < 2) throw new PebbleError('BAD_REQUEST', 'usage: pebble put <key> <value>');
      const c = client();
      const r = await c.put(rest[0], rest.slice(1).join(' '), { w: num(flags.w), mode });
      c.close();
      out(r, () => `OK (version ${r.version.ts}@${r.version.node})`);
      return 0;
    }
    case 'del': {
      const c = client();
      const r = await c.del(rest[0], { w: num(flags.w), mode });
      c.close();
      out(r, () => `OK (tombstone ${r.version.ts}@${r.version.node})`);
      return 0;
    }
    case 'status':
      await status();
      return 0;
    case 'ring': {
      const ringFile = await getRing(parseAddr(seeds[0]));
      const ring = new Ring(ringFile.current);
      const own = ring.ownership();
      out({ ...ringFile, ownership: Object.fromEntries(own) }, () =>
        [`epoch ${ringFile.current.epoch} (${ringFile.phase}${ringFile.next ? `, moving to epoch ${ringFile.next.epoch}` : ''}), N=${ring.n}, ${ringFile.current.vnodes} vnodes per node`, '', pad([['NODE', 'ADDRESS', 'SHARE OF KEYS REPLICATED'], ...ringFile.current.nodes.map((n) => [n.id, `${n.host}:${n.port}`, `${((own.get(n.id) ?? 0) * 100).toFixed(1)}%`])])].join('\n'),
      );
      return 0;
    }
    case 'locate': {
      const ringFile = await getRing(parseAddr(seeds[0]));
      const ring = new Ring(ringFile.current);
      const key = rest[0];
      const r = { key, token: keyToken(key), preferenceList: ring.preferenceList(key) };
      out(r, () => `token ${r.token} (0x${r.token.toString(16).padStart(8, '0')})\npreference list: ${r.preferenceList.join(' -> ')}`);
      return 0;
    }
    case 'inspect': {
      const c = client();
      const r = (await c.inspect(rest[0])) as { replicas: { node: string; rec?: { value: string | null; ts: number; node: string } | null; error?: string }[] };
      c.close();
      out(r, () => pad([['REPLICA', 'VALUE', 'VERSION'], ...r.replicas.map((x) => [x.node, x.error ? `(error: ${x.error})` : !x.rec ? '(none)' : x.rec.value === null ? '(tombstone)' : JSON.stringify(x.rec.value), x.rec ? `${x.rec.ts}@${x.rec.node}` : ''])]));
      return 0;
    }
    case 'admin': {
      const sub = rest[0];
      if (sub === 'add-node') {
        if (!flags.id || !flags.port) throw new PebbleError('BAD_REQUEST', 'usage: pebble admin add-node --id <id> --port <port>');
        const info = { id: String(flags.id), host: String(flags.host ?? '127.0.0.1'), port: Number(flags.port) };
        const report = await addNode(parseAddr(seeds[0]), info, (p) => json || console.error(`  ${p}`));
        if (flags.config) {
          fs.writeFileSync(String(flags.config), JSON.stringify(report.config satisfies RingConfig, null, 2) + '\n');
        }
        out(report, () => `ring epoch ${report.from} -> ${report.to}: ${info.id} added\nstreamed: ${Object.entries(report.streamed).map(([n, s]) => `${n} sent ${Object.values(s.sent).reduce((a, b) => a + b, 0)}`).join(', ')}\ndropped by cleanup: ${Object.entries(report.dropped).map(([n, d]) => `${n} ${d}`).join(', ')}${flags.config ? `\nwrote ${flags.config}` : ''}`);
        return 0;
      }
      if (sub === 'repair') {
        const r = await repairAll(parseAddr(seeds[0]));
        out(r, () => JSON.stringify(r, null, 2));
        return 0;
      }
      if (sub === 'flush' || sub === 'compact') {
        const r = await onEveryNode(`admin.${sub}`);
        out(r, () => Object.keys(r).map((id) => `${id}: ${(r[id] as { error?: string }).error ?? 'ok'}`).join('\n'));
        return 0;
      }
      if (sub === 'hints') {
        const r = await onEveryNode('admin.hints', { enabled: rest[1] === 'on' });
        out(r, () => JSON.stringify(r, null, 2));
        return 0;
      }
      throw new PebbleError('BAD_REQUEST', `unknown admin command ${sub}`);
    }
    case 'check':
      if (!rest[0]) throw new PebbleError('BAD_REQUEST', 'usage: pebble check <dir> [--fix]');
      return checkDir(rest[0], !!flags.fix) ? 0 : 1;
    default:
      process.stderr.write(`unknown command ${cmd}\n\n${HELP}`);
      return 2;
  }
}

try {
  process.exitCode = await main();
} catch (e) {
  const err = e as PebbleError;
  console.error(`error${err.code ? ` (${err.code})` : ''}: ${err.message}`);
  process.exitCode = 1;
}
process.exit(process.exitCode ?? 0);
