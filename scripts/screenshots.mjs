// Screenshot every page of the site, one image per screen, at 1440, 768 and 390, and fail on page
// errors or sideways overflow. The dashboard is checked against a running cluster (npm run demo):
// it must list the nodes and the key locator must agree with the cluster's own answer.
// Playwright is not a dependency of this repo; point at an install:
//   PLAYWRIGHT=/path/to/node_modules/playwright/index.mjs node scripts/screenshots.mjs [outDir]
// The site must be served first: npm run web (http://127.0.0.1:6590).
import fs from 'node:fs';

const pw = await import(process.env.PLAYWRIGHT ?? '/Users/vaibhavsaini/Desktop/Projects/Built/39_Shipshape/node_modules/playwright/index.mjs');
const base = process.env.SITE ?? 'http://127.0.0.1:6590';
const out = process.argv[2] ?? 'web/shots';
fs.mkdirSync(out, { recursive: true });
const browser = await pw.chromium.launch();
let failures = 0;
for (const [name, route] of [['landing', '/'], ['dashboard', '/dashboard'], ['docs', '/docs'], ['benchmarks', '/benchmarks']]) {
  for (const [w, h] of [[1440, 900], [768, 1024], [390, 844]]) {
    const page = await browser.newPage({ viewport: { width: w, height: h } });
    const errors = [];
    page.on('pageerror', (e) => errors.push(String(e)));
    page.on('console', (m) => m.type() === 'error' && errors.push(m.text()));
    await page.goto(base + route, { waitUntil: 'networkidle' });
    if (name === 'dashboard') {
      await page.waitForSelector('.node', { timeout: 5000 }).catch(() => errors.push('no node cards'));
      await page.fill('#loc-key', 'user:7');
      await page.press('#loc-key', 'Enter');
      await page.waitForTimeout(800);
      const txt = await page.textContent('#loc-out');
      if (!/\(same\)/.test(txt ?? '')) errors.push(`locator does not agree with the cluster: ${txt}`);
    }
    await page.waitForTimeout(1200);
    const H = await page.evaluate(() => document.documentElement.scrollHeight);
    const W = await page.evaluate(() => document.documentElement.scrollWidth);
    if (W > w) errors.push(`horizontal overflow: ${W}px at ${w}px`);
    for (let y = 0, i = 0; y < H && i < 8; y += h, i++) {
      await page.evaluate((y) => window.scrollTo(0, y), y);
      await page.waitForTimeout(400);
      await page.screenshot({ path: `${out}/${name}-${w}-${i}.png` });
    }
    console.log(`${name} ${w}: ${Math.round(H / h * 10) / 10} screens${errors.length ? ', ERRORS: ' + errors.join('; ') : ', ok'}`);
    failures += errors.length;
    await page.close();
  }
}
await browser.close();
process.exit(failures ? 1 : 0);
