import test from 'node:test';
import assert from 'node:assert/strict';
import {Worker} from 'node:worker_threads';
import {writeFile} from 'node:fs/promises';
import {crc32} from '../zip.js';
import {downloadItems, normalize} from '../core.js';
async function run(t, options = {}) {
  const w = new Worker(new URL('./offscreen-harness.js', import.meta.url), {workerData: options}); t.after(() => w.terminate());
  let seq = 0, ready, done; const pending = new Map(), boot = new Promise((resolve, reject) => {ready = resolve; w.on('error', reject);}), finish = new Promise(resolve => {done = resolve;});
  w.on('message', m => {if (m.ready) return ready(); if (m.event && ['zip-ready', 'pack-error'].includes(m.event.type)) return done(m.event); const p = pending.get(m.id); if (p) {pending.delete(m.id); m.error ? p.reject(new Error(m.error)) : p.resolve(m.result);}});
  await boot;
  const rpc = (command, args = {}) => new Promise((resolve, reject) => {const id = ++seq; pending.set(id, {resolve, reject}); w.postMessage({id, command, ...args});});
  const job = {id: 'test-job', name: 'fixture', createdAt: '2026-10-29', scope: {url: 'https://www.pinterest.com/search/pins/?q=fixture'}, items: [{pinId: '123456', href: 'https://www.pinterest.com/pin/123456/', candidates: ['https://i.pinimg.com/originals/a/b/c/a.png', 'https://i.pinimg.com/736x/a/b/c/a.png'], state: 'pending', reaction: options.reaction}]};
  if (options.genericFixture) {job.scope.url = 'https://www.pinterest.com/custom-scene/'; job.items = [normalize({imageOnly: true, href: job.scope.url, src: 'https://i.pinimg.com/originals/a/b/c/a.png'})];}
  if (options.thresholdFixture) {
    job.reactionMinimum = 100;
    const original = job.items[0];
    job.items = downloadItems([{...original, pinId: '999999', href: 'https://www.pinterest.com/pin/999999/', reaction: {status: 'read', value: 99, raw: '99'}}, {...original, reaction: {status: 'read', value: 100, raw: '100'}}], 100);
  }
  const r = await rpc('send', {message: {type: 'run', job}}); assert.equal(r.ok, true);
  let timer; const outcome = await Promise.race([finish, new Promise((_, reject) => {timer = setTimeout(() => reject(new Error('offscreen timeout')), 5000);})]); clearTimeout(timer);
  // Drain cleanup following pack-error.
  await new Promise(resolve => setTimeout(resolve, 10));
  return {rpc, outcome, state: await rpc('inspect')};
}
function entries(bytes) {
  const data = new Uint8Array(bytes), v = new DataView(data.buffer), out = []; let pos = 0;
  while (v.getUint32(pos, true) === 0x04034b50) {
    const crc = v.getUint32(pos + 14, true), size = v.getUint32(pos + 18, true), nl = v.getUint16(pos + 26, true), el = v.getUint16(pos + 28, true), payloadAt = pos + 30 + nl + el;
    const name = new TextDecoder().decode(data.slice(pos + 30, pos + 30 + nl)), payload = data.slice(payloadAt, payloadAt + size); assert.equal(crc32(payload), crc); out.push({name, payload}); pos = payloadAt + size;
  }
  assert.equal(v.getUint32(pos, true), 0x02014b50); return out;
}
test('actual offscreen streams into valid ZIP, preserves payload CRC, and releases temporary files after save', async t => {
  const r = await run(t, {noSenderURL: true}); assert.equal(r.outcome.type, 'zip-ready'); const e = entries(r.state.archive);
  assert.equal(e.length, 2); assert.equal(e[0].name, 'images/00001_123456.png'); assert.equal(e[1].name, '下载报告.md');
  assert.match(new TextDecoder().decode(e[1].payload), /736×1020/); assert.equal(r.state.files.length, 1); assert.match(r.state.files[0], /archive.zip/);
  assert.equal(r.state.requests[0].credentials, 'omit'); assert.equal(r.state.requests[0].redirect, 'error');
  if (process.env.PINTEREST_FIXTURE_ZIP) await writeFile(process.env.PINTEREST_FIXTURE_ZIP, new Uint8Array(r.state.archive));
  await r.rpc('send', {message: {type: 'release', id: 'test-job'}}); assert.deepEqual((await r.rpc('inspect')).files, []);
});
test('original 404 falls back only to another supplied URL and records downgrade', async t => {
  const r = await run(t, {original404: true}); assert.equal(r.outcome.type, 'zip-ready'); assert.equal(r.state.requests.length, 2);
  const result = r.state.messages.find(m => m.type === 'item').result; assert.equal(result.fallback, true); assert.match(result.actualUrl, /736x/); assert.match(result.attempts[0], /404/);
});
test('HTML responses, failed decode, wrong lengths and disk errors never produce a corrupted or empty ZIP', async t => {
  for (const options of [{allFail: true}, {decodeFail: true}, {wrongLength: true}, {diskFail: true}]) {
    const r = await run(t, options); assert.equal(r.outcome.type, 'pack-error'); assert.equal(r.state.archive, null); assert.deepEqual(r.state.files, []);
  }
});

test('actual ZIP report preserves observed reactions and timestamp', async t => {
  const reaction = {status: 'read', value: 50, raw: '50', approximate: false, observedAt: '2026-10-30T05:00:00Z'};
  const r = await run(t, {reaction}); const e = entries(r.state.archive);
  const text = new TextDecoder().decode(e.find(e => e.name === '下载报告.md').payload);
  assert.match(text, /50\|已读取\|2026-10-30T05:00:00Z/);
});

test('real downloader never fetches low-like image; ZIP keeps the passing file and all exclusion rows', async t => {
  const r = await run(t, {thresholdFixture: true}); const e = entries(r.state.archive);
  assert.equal(r.state.requests.length, 1); assert.equal(e.length, 2); assert.equal(e[0].name, 'images/00002_123456.png');
  const text = new TextDecoder().decode(e[1].payload); assert.match(text, /999999/); assert.match(text, /99 < 100/); assert.match(text, /100 ≥ 100/);
});
test('image without Pin ID downloads into a CRC-valid ZIP with its real page source', async t => {
  const r = await run(t, {genericFixture: true}); assert.equal(r.outcome.type, 'zip-ready'); const e = entries(r.state.archive);
  assert.match(e[0].name, /^images\/00001_img_[a-f0-9]{16}\.png$/);
  const text = new TextDecoder().decode(e[1].payload); assert.match(text, /custom-scene/); assert.doesNotMatch(text, /\/pin\/img_/);
});
