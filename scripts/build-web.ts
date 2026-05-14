// Generates web/docs.html (from README.md), web/benchmarks.html (from bench/results/*.md) and
// web/index.html (landing, numbers read from bench/results/*.json), so the site cannot drift from the
// repository. A deliberately small markdown renderer: headings, paragraphs, lists, tables, fences,
// block quotes, inline code, bold and links.
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const read = (f: string) => fs.readFileSync(path.join(root, f), 'utf8');
const esc = (s: string) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const slug = (s: string) => s.toLowerCase().replace(/<[^>]+>/g, '').replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '');

function inline(s: string): string {
  return esc(s)
    .replace(/`([^`]+)`/g, '<code>$1</code>')
    .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
    .replace(/\[([^\]]+)\]\(([^)]+)\)/g, (_m, text: string, href: string) => {
      if (href.startsWith('#')) return `<a href="${href}">${text}</a>`;
      if (href.startsWith('http')) return `<a href="${href}">${text}</a>`;
      return text; // repository-relative links have no target on the static site
    });
}

export function md(src: string, demote = 0): string {
  const lines = src.split('\n');
  const out: string[] = [];
  let i = 0;
  while (i < lines.length) {
    const l = lines[i];
    if (l.startsWith('```')) {
      const body: string[] = [];
      for (i++; i < lines.length && !lines[i].startsWith('```'); i++) body.push(lines[i]);
      out.push(`<pre><code>${esc(body.join('\n'))}</code></pre>`);
      i++;
    } else if (/^#{1,4} /.test(l)) {
      const level = Math.min(4, l.match(/^#+/)![0].length + demote);
      const text = l.replace(/^#+ /, '');
      out.push(`<h${level} id="${slug(text)}">${inline(text)}</h${level}>`);
      i++;
    } else if (l.startsWith('|')) {
      const rows: string[][] = [];
      for (; i < lines.length && lines[i].startsWith('|'); i++) rows.push(lines[i].trim().slice(1, -1).split('|').map((c) => c.trim()));
      const [head, align, ...body] = rows;
      const right = align.map((a) => a.endsWith(':'));
      out.push(
        '<div class="table-wrap"><table><thead><tr>' + head.map((h, k) => `<th${right[k] ? ' class="num"' : ''}>${inline(h)}</th>`).join('') + '</tr></thead><tbody>' +
          body.map((r) => '<tr>' + r.map((c, k) => `<td${right[k] ? ' class="num"' : ''}>${inline(c)}</td>`).join('') + '</tr>').join('') + '</tbody></table></div>',
      );
    } else if (/^\d+\. /.test(l)) {
      const items: string[] = [];
      while (i < lines.length && /^\d+\. /.test(lines[i])) {
        let item = lines[i].replace(/^\d+\. /, '');
        for (i++; i < lines.length && /^ {2,}\S/.test(lines[i]); i++) item += ' ' + lines[i].trim();
        items.push(item);
        while (i < lines.length && lines[i] === '' && /^\d+\. /.test(lines[i + 1] ?? '')) i++;
      }
      out.push('<ol>' + items.map((t) => `<li>${inline(t)}</li>`).join('') + '</ol>');
    } else if (l.startsWith('- ')) {
      const items: string[] = [];
      while (i < lines.length && lines[i].startsWith('- ')) {
        let item = lines[i].slice(2);
        for (i++; i < lines.length && /^ {2,}\S/.test(lines[i]); i++) item += ' ' + lines[i].trim();
        items.push(item);
      }
      out.push('<ul>' + items.map((t) => `<li>${inline(t)}</li>`).join('') + '</ul>');
    } else if (l.startsWith('>')) {
      const body: string[] = [];
      for (; i < lines.length && lines[i].startsWith('>'); i++) body.push(lines[i].replace(/^> ?/, ''));
      out.push(`<blockquote>${inline(body.join(' '))}</blockquote>`);
    } else if (l.trim() === '') i++;
    else {
      const body: string[] = [];
      for (; i < lines.length && lines[i].trim() !== '' && !/^(```|\||- |\d+\. |#{1,4} |>)/.test(lines[i]); i++) body.push(lines[i]);
      out.push(`<p>${inline(body.join(' '))}</p>`);
    }
  }
  return out.join('\n');
}

const head = (title: string, desc: string) => `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${title}</title>
<meta name="description" content="${desc}">
<meta name="theme-color" content="#f5f3ee">
<link rel="icon" href="favicon.svg" type="image/svg+xml">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Instrument+Sans:wght@400..700&family=JetBrains+Mono:wght@400;500&display=swap" rel="stylesheet">
<link rel="stylesheet" href="site.css">
</head>`;
const nav = (cur: string) => `<a class="skip-link" href="#main">Skip to content</a>
<header class="topbar"><div class="wrap">
  <a class="logo" href="/"><i aria-hidden="true"></i>Pebble</a>
  <nav aria-label="Main">${[['/dashboard', 'Dashboard'], ['/docs', 'Docs'], ['/benchmarks', 'Benchmarks']].map(([h, t]) => `<a href="${h}"${t === cur ? ' aria-current="page"' : ''}>${t}</a>`).join('')}</nav>
</div></header>`;
const foot = `<footer class="footer"><div class="wrap"><span>Pebble is a learning project (module 27 of 74). It runs on 127.0.0.1 and is not for production data. Inspired by the Dynamo paper, Cassandra and LevelDB; shares no code with them.</span><span><a href="/docs#what-i-got-wrong">What I got wrong</a></span></div></footer>`;

function docPage(file: string, title: string, desc: string, cur: string, h1: string, lead: string, body: string, toc: [string, string][]): void {
  const html = `${head(title, desc)}
<body>
<!-- generated by scripts/build-web.ts; do not edit by hand -->
${nav(cur)}
<main id="main" class="wrap doc">
  <div class="page-head"><h1>${h1}</h1><p class="lead">${lead}</p></div>
  <div class="doc-grid">
    <nav class="toc" aria-label="On this page">${toc.map(([id, t]) => `<a href="#${id}">${t}</a>`).join('')}</nav>
    <article class="prose">${body}</article>
  </div>
</main>
${foot}
</body>
</html>
`;
  fs.writeFileSync(path.join(root, 'web', file), html);
  console.log(`web/${file} ${(html.length / 1024).toFixed(1)} KB`);
}

// ---- docs: the README, split at its "## " headings; the title block is skipped
const readme = read('README.md');
const body = readme.slice(readme.indexOf('\n## ') + 1);
const h2s = [...body.matchAll(/^## (.+)$/gm)].map((m) => m[1]);
docPage('docs.html', 'Pebble docs: design, guarantees, drills and mistakes', 'How Pebble works, the consistency it claims and how it is checked, the invariant-to-test map, drill and benchmark results, limits, and what went wrong while building it.', 'Docs', 'Pebble documentation', 'The README, as a page. Every guarantee names the test or drill that proves it.', md(body), h2s.map((t) => [slug(t), esc(t)]));

// ---- benchmarks: the recorded result files
const results = ['throughput', 'fsync', 'drill-crash', 'drill-convergence', 'drill-partition', 'drill-rebalance', 'drill-consistency'];
const parts = results.filter((r) => fs.existsSync(path.join(root, `bench/results/${r}.md`))).map((r) => {
  const text = read(`bench/results/${r}.md`)
    .replace(/\nMachine: (\{.*\})\n?/, (_m, j: string) => {
      const m = JSON.parse(j);
      return `\nMachine: ${m.cpu}, ${m.cores} cores, ${m.memGB} GB, ${m.os}, Node ${m.node}, run ${String(m.date).slice(0, 10)}, load average at start ${m.loadavg.join(' / ')}.\n`;
    });
  return md(text, 1);
});
docPage(
  'benchmarks.html',
  'Pebble benchmarks and drill results',
  'Measured throughput and latency by client count and quorum setting, and the recorded results of every failure drill, each with its setup.',
  'Benchmarks',
  'Benchmarks and drills',
  'Every number here was measured on one laptop, with every node and the load generator sharing it. The setup is printed above each table.',
  parts.join('\n'),
  results.filter((r) => fs.existsSync(path.join(root, `bench/results/${r}.md`))).map((r) => [slug(read(`bench/results/${r}.md`).split('\n')[0].replace(/^# /, '')), esc(read(`bench/results/${r}.md`).split('\n')[0].replace(/^# /, ''))] as [string, string]),
);

// ---- landing page: every number is read from the recorded results
function tableRows(file: string): string[][] {
  return read(`bench/results/${file}.md`).split('\n').filter((l) => l.startsWith('|')).slice(2).map((l) => l.trim().slice(1, -1).split('|').map((c) => c.trim()));
}
const thr = fs.existsSync(path.join(root, 'bench/results/throughput.json')) ? (JSON.parse(read('bench/results/throughput.json')).results as { setting: string; op: string; clients: number; opsPerSec: number; p50: number; p99: number }[]) : [];
const pick = (setting: string, op: string, clients: number) => thr.find((r) => r.setting === setting && r.op === op && r.clients === clients);
const fmt = (n: number) => n.toLocaleString('en-US');
const dflt = 'N=3, R=W=2, atomic (default)';
const getRow = pick(dflt, 'get', 32);
const putRow = pick(dflt, 'put', 32);
const crash = tableRows('drill-crash');
const lostSync = crash.filter((r) => r[1] === 'sync').reduce((s, r) => s + Number(r[4].replace(/,/g, '')), 0);
const ackSync = crash.filter((r) => r[1] === 'sync').reduce((s, r) => s + Number(r[3].replace(/,/g, '')), 0);
const cons = tableRows('drill-consistency');
const atomicRows = cons.filter((r) => r[0].startsWith('atomic'));
const fastRows = cons.filter((r) => r[0].startsWith('fast'));

const session = fs.existsSync(path.join(root, 'web/sample-session.txt')) ? read('web/sample-session.txt') : '';
const sessionHtml = esc(session).replace(/^(\$ .*)$/gm, '<span class="ok">$1</span>').replace(/(UNAVAILABLE[^\n]*)/g, '<span class="bad">$1</span>');

const landing = `${head('Pebble: a distributed key-value store, tested to failure', 'A distributed key-value store written from scratch: LSM storage, consistent hashing, quorum replication, read repair, hinted handoff and rebalancing, with a linearizability checker and a drill for every failure it claims to survive.')}
<body>
<!-- generated by scripts/build-web.ts from bench/results; do not edit by hand -->
${nav('')}
<main id="main">
<section class="hero"><div class="wrap">
  <div data-enter>
    <p class="eyebrow">Systems from scratch, module 27</p>
    <h1>A distributed key-value store you can kill and watch recover</h1>
    <p class="lead">Pebble partitions keys over a hash ring, keeps three copies behind quorums, and survives a killed process, a torn log and a split network. Each claim names the test or drill that tries to break it.</p>
    <div class="actions"><a class="btn primary" href="/dashboard">Open the dashboard</a><a class="btn secondary" href="/docs">Read the docs</a></div>
    <p class="fact">${fmt(ackSync)} acknowledged writes, ${fmt(lostSync)} lost, across the kill -9, torn-tail and power-cut drills with fsync on.</p>
  </div>
  <div class="frame" data-enter><div class="bar"><b></b><b></b><b></b><span>pebble, three local nodes</span></div><pre>${sessionHtml}</pre></div>
</div></section>

<section class="sec" id="guarantees"><div class="wrap">
  <div class="head"><p class="eyebrow">What it guarantees</p><h2>Three promises, each with a drill</h2><p class="lead">A write is acknowledged only when it is on disk on a quorum of replicas. After that, these hold.</p></div>
  <div class="grid3">
    <a class="card" href="/benchmarks#crash-drill"><span class="tag">INV-1, INV-2</span><h3>A killed node loses nothing it acknowledged</h3><p>Every acknowledged put survives kill -9, a torn final log record and a simulated power cut. A torn tail is cut and reported, never replayed.</p></a>
    <a class="card" href="/benchmarks#partition-drill"><span class="tag">INV-11, INV-13</span><h3>The minority side says no instead of guessing</h3><p>Cut a node off and it answers UNAVAILABLE. The two nodes that can still talk keep serving, and every node agrees again after the heal.</p></a>
    <a class="card" href="/benchmarks#rebalance-drill"><span class="tag">INV-8, INV-9</span><h3>Adding a node moves exactly the keys it should</h3><p>Grow from three to five nodes under load: the predicted keys move, nothing is misplaced, nothing is unreadable, and the history checks out.</p></a>
  </div>
</div></section>

<section class="sec dark" id="consistency"><div class="wrap">
  <div class="head"><p class="eyebrow">The consistency model</p><h2>Linearizable per key in atomic mode. Not in fast mode, and we show it.</h2><p class="lead">Quorums with R + W > N are not linearizable by themselves. Atomic mode adds the two steps of the ABD algorithm and is checked with a Wing-Gong-Lowe search over recorded histories. Fast mode skips them, and the same checker finds the violations.</p></div>
  <div class="table-wrap" style="background:#1b2226;border-color:#2a3236"><table style="color:#e8eceb"><thead><tr><th>Scenario</th><th>Faults</th><th class="num">Operations</th><th>Verdict</th></tr></thead><tbody>
  ${[...atomicRows, ...fastRows].map((r) => `<tr${r[7].startsWith('NOT') ? ' class="bad-row" style="color:#ef8b7f"' : ''}><td>${esc(r[0])}</td><td>${esc(r[1])}</td><td class="num">${esc(r[2])}</td><td>${esc(r[7] === 'linearizable' && r[0].startsWith('fast') ? 'linearizable in this run; not guaranteed' : r[7])}</td></tr>`).join('')}
  </tbody></table></div>
</div></section>

<section class="sec" id="numbers"><div class="wrap">
  <div class="head"><p class="eyebrow">Measured on one laptop</p><h2>What it costs</h2><p class="lead">Three real node processes and the load generator share one machine and one SSD, with every write fsynced on two replicas. Read the setup before comparing.</p></div>
  <div class="grid3">
    <div class="card"><div class="stat" style="color:var(--ink)">${getRow ? fmt(getRow.opsPerSec) : '-'}<small style="color:var(--muted)">gets per second, 32 clients, p50 ${getRow?.p50} ms, p99 ${getRow?.p99} ms</small></div></div>
    <div class="card"><div class="stat" style="color:var(--ink)">${putRow ? fmt(putRow.opsPerSec) : '-'}<small style="color:var(--muted)">puts per second, 32 clients, p50 ${putRow?.p50} ms, p99 ${putRow?.p99} ms</small></div></div>
    <a class="card" href="/benchmarks"><h3>The whole matrix</h3><p>Get and put at 1 to 128 clients, for five replication and quorum settings, plus an fsync cost table that explains the put numbers.</p></a>
  </div>
</div></section>

<section class="sec dark" id="mistakes"><div class="wrap">
  <div class="head"><p class="eyebrow">Written first</p><h2>What I got wrong</h2><p class="lead">The log of mistakes comes before the results. The hint store lost acknowledged-but-unreplicated writes under a race that only the convergence drill hit, and a drill once flattered the weaker fsync mode.</p></div>
  <div class="actions" style="display:flex;gap:12px;flex-wrap:wrap"><a class="btn primary" href="/docs#what-i-got-wrong">Read what I got wrong</a></div>
</div></section>

<section class="sec cta" id="start"><div class="wrap">
  <div class="head"><h2>Run it and break it</h2><p class="lead">Node 23.6 or later, no dependencies to install. <code>npm run demo</code> starts three nodes with sample data; the dashboard shows them live.</p></div>
  <div class="actions"><a class="btn primary" href="/dashboard">Open the dashboard</a><a class="btn secondary" href="/docs#quick-start">Read the quick start</a></div>
</div></section>
</main>
${foot}
</body>
</html>
`;
fs.writeFileSync(path.join(root, 'web/index.html'), landing);
console.log(`web/index.html ${(landing.length / 1024).toFixed(1)} KB`);
