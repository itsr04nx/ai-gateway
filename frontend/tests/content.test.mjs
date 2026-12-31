import assert from 'node:assert';
import { readFileSync, existsSync, readdirSync } from 'node:fs';
import { createHash } from 'node:crypto';
// Pins the React UI to the legacy single-file dashboard: extracted text,
// DOM ids, Adaptive Engine tab, styles and API wiring must not drift.
const source = process.argv.includes('--source');
const legacy = readFileSync('../app/static/index.html', 'utf8');
const fragments = ['header', 'main', 'modals'].map((n) => readFileSync(`src/fragments/${n}.html`, 'utf8')).join('');
const extract = (h) => h.replace(/<script[\s\S]*?<\/script>|<style[\s\S]*?<\/style>/g, '').replace(/<[^>]+>/g, ' ').replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/\s+/g, ' ').trim();
assert.equal(createHash('sha256').update(extract(legacy)).digest('hex'), 'd8bc8f279fce859f1fdaa7762994d6a544ce3e38aba8861201ab8b3877358725', 'legacy fixture changed');
assert.equal(extract(fragments).length, 2904, 'fragment text length changed');
const ids = (h) => [...h.matchAll(/ id="([^"]+)"/g)].map((m) => m[1]).sort().join(',');
assert.equal(ids(fragments), ids(legacy.replace(/<script[\s\S]*?<\/script>/g, '')), 'DOM ids differ from legacy body');
for (const s of ['tab-adaptive', 'Adaptive Engine', 'Self-Adaptive Free-Tier Engine', 'ML &amp; RL Routing Brain', 'Adaptive Audit Trail', 'gw-wrap', 'rui-navbar-brand', 'modelModal', 'addRouteModal']) assert.ok(fragments.includes(s), s);
assert.ok(readFileSync('src/styles.css', 'utf8').includes('.gw-kpis'), 'styles missing');
assert.ok(readFileSync('src/styles.css', 'utf8').includes('#root { display: contents; }'), 'root display:contents missing');
const legacyTs = readFileSync('src/legacy.ts', 'utf8');
for (const s of ["fetch('/api/adaptive/status'", "fetch('/api/ml/status'", '/api/overview', '/api/models', '/api/logs', '/api/keys', 'Object.assign(window']) assert.ok(legacyTs.includes(s), s);
assert.ok(readFileSync('index.html', 'utf8').includes('Firm AI Gateway — Rohan Run Place'), 'title missing');
if (!source) {
  assert.ok(existsSync('dist/index.html'), 'dist missing');
  const assets = readdirSync('dist/assets').join(' ');
  assert.ok(/\.js/.test(assets) && /\.css/.test(assets), 'dist assets missing');
  assert.ok(readFileSync('dist/index.html', 'utf8').includes('Firm AI Gateway'), 'dist title missing');
}
console.log('ai-gateway-ui content tests ok', extract(legacy).length);
