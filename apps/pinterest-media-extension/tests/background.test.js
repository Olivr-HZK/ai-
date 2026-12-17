import test from 'node:test';
import assert from 'node:assert/strict';
import {Worker} from 'node:worker_threads';
import {normalize} from '../core.js';
async function harness(t, init = {}) {
  const worker = new Worker(new URL('./worker-harness.js', import.meta.url), {workerData: init}); t.after(() => worker.terminate());
  let seq = 0, ready; const pending = new Map(), boot = new Promise((resolve, reject) => {ready = resolve; worker.on('error', reject);});
  worker.on('message', m => { if (m.ready) return ready(); const p = pending.get(m.id); if (p) {pending.delete(m.id); clearTimeout(p.timer); m.error ? p.reject(new Error(m.error)) : p.resolve(m.result);} });
  await boot;
  const rpc = (command, data = {}) => new Promise((resolve, reject) => {const id = ++seq; const timer = setTimeout(() => reject(new Error('harness timeout')), 5000); pending.set(id, {resolve, reject, timer}); worker.postMessage({id, command, ...data});});
  return {rpc, send: (message, sender) => rpc('send', {message, sender}), state: () => rpc('inspect')};
}
const start = (h, mode = 'scroll', extra = {}) => h.send({type: 'start', mode, tabId: 1, max: 10, maxSteps: 20, ...extra});
const sender = {id: 'test', url: 'https://www.pinterest.com/search/pins/?q=日韩男', tab: {id: 1}};
const scope = {url: sender.url, filters: []};
const raw = (id = '123456', path = 'a/b/c/a.jpg') => ({pinId: id, href: `/pin/${id}/`, src: `https://i.pinimg.com/originals/${path}`});
test('any-page plain image survives collection, persistence, restart, report and download task handoff', async t => {
  const h = await harness(t), scope = {url: 'https://www.pinterest.com/arbitrary/new-layout/', filters: [], feed: 'page-images'};
  const image = {imageOnly: true, href: scope.url, src: 'https://i.pinimg.com/originals/a/b/c/plain.png'};
  await h.rpc('configure', {patch: {scope, items: [image]}});
  const start = await h.send({type: 'start', mode: 'loaded', tabId: 1, max: 100, minimum: 0}); assert.equal(start.ok, true, start.error); assert.match(start.job.items[0].pinId, /^img_/);
  const restarted = await harness(t, {storage: (await h.state()).storage}); const saved = await restarted.send({type: 'state'}); assert.equal(saved.job.items[0].href, scope.url);
  const result = await restarted.send({type: 'download', id: saved.job.id}); assert.equal(result.ok, true, result.error); assert.equal((await restarted.state()).sim.runs[0].items[0].imageOnly, true);
  const report = await restarted.send({type: 'report', id: saved.job.id}); assert.match(report.text, /arbitrary\/new-layout/); assert.doesNotMatch(report.text, /\/pin\/img_/);
});
test('generic automatic mode checks actual page images, excludes low/unknown and stops at eligible image target', async t => {
  const h = await harness(t), scope = {url: 'https://www.pinterest.com/a-board/', filters: [], feed: 'page-images'};
  const images = ['low', 'pass'].map(name => ({imageOnly: true, href: scope.url, src: `https://i.pinimg.com/originals/a/b/c/${name}.jpg`}));
  const ids = images.map(v => normalize(v).pinId);
  const lookupResults = Object.fromEntries(ids.map((id, i) => [id, {reaction: {status: 'read', metric: 'heart', value: i ? 5000 : 4999, raw: String(i ? 5000 : 4999)}}]));
  await h.rpc('configure', {patch: {scope, items: images, lookupResults}});
  const started = await h.send({type: 'start-fast', tabId: 1, max: 1, maxChecks: 10, minimum: 5000}); assert.equal(started.ok, true, started.error);
  const j = started.job, sender = {id: 'test', url: scope.url, tab: {id: 1}};
  const tick = await h.send({type: 'feed-tick', id: j.id, token: j.token, scope, pageItems: images, items: [], frontier: ids}, sender); assert.equal(tick.continue, false);
  const done = await h.send({type: 'state'}); assert.equal(done.job.phase, 'ready'); assert.equal(done.job.qualifiedIndex, 2);
  await h.send({type: 'download', id: j.id}); const rows = (await h.state()).sim.runs[0].items; assert.equal(rows[0].state, 'excluded'); assert.equal(rows[1].state, 'pending');
});
test('fast actual background saves batches before scrolling acknowledgement and stops at exact qualified target', async t => {
  const h = await harness(t), home = {url: 'https://www.pinterest.com/', filters: []};
  await h.rpc('configure', {patch: {scope: home}});
  const r = await h.send({type: 'start-fast', tabId: 1, max: 2, minimum: 5000, maxChecks: 100, maxSteps: 100});
  assert.equal(r.ok, true, r.error); const j = r.job, source = {...sender, url: home.url};
  const rows = [4999, 5000, 9000, 10000].map((n, i) => ({...raw(String(222220 + i), `a/b/c/${i}.jpg`), counts: {'1': n}, observedAt: '2026-10-30T00:00:00Z'}));
  assert.equal((await h.send({type: 'feed-tick', id: j.id, token: 'stale', scope: home, items: rows}, source)).continue, false);
  await h.rpc('configure', {patch: {failSave: true}});
  assert.equal((await h.send({type: 'feed-tick', id: j.id, token: j.token, scope: home, items: rows}, source)).ok, false);
  assert.equal((await h.send({type: 'state'})).job.items.length, 0);
  assert.equal((await h.send({type: 'feed-tick', id: j.id, token: j.token, scope: home, items: rows, batches: 1}, source)).continue, false);
  const done = await h.send({type: 'state'}); assert.equal(done.job.phase, 'ready'); assert.equal(done.job.items.length, 3); assert.equal(done.job.feedBatches, 1);
  await h.send({type: 'download', id: j.id}); const saved = await h.state(); assert.equal(saved.sim.runs[0].items.filter(r => r.state === 'pending').length, 2);
  assert.equal(saved.sim.detailCreated.length, 0);
});
test('fast restart pauses existing progress and only same nearby home feed can resume', async t => {
  const h = await harness(t), home = {url: 'https://www.pinterest.com/', filters: []};
  await h.rpc('configure', {patch: {scope: home}});
  const {job: j} = await h.send({type: 'start-fast', tabId: 1, max: 2, minimum: 5000, maxChecks: 100, maxSteps: 100});
  await h.send({type: 'feed-tick', id: j.id, token: j.token, scope: home, frontier: ['123456'], items: [{...raw(), counts: {'1': 9000}, observedAt: '2026-10-30T00:00:00Z'}]}, {...sender, url: home.url});
  const restarted = await harness(t, {storage: (await h.state()).storage});
  const state = await restarted.send({type: 'state'}); assert.equal(state.job.phase, 'paused'); assert.equal(state.job.items[0].reaction.value, 9000);
  const resume = {type: 'start-fast', resume: true, id: j.id, tabId: 1, max: 2, minimum: 5000, maxChecks: 100, maxSteps: 100};
  assert.equal((await restarted.send(resume)).ok, false);
  await restarted.rpc('configure', {patch: {scope: home}});
  const r = await restarted.send(resume); assert.equal(r.ok, true, r.error); assert.equal(r.job.items.length, 1); assert.equal(r.job.phase, 'collecting'); assert.notEqual(r.job.token, j.token);
});
test('old slow collectors and pending intents are retired without losing addresses/counts or replaying actions', async t => {
  const item = {...raw(), candidates: ['https://i.pinimg.com/originals/a/b/c/a.jpg'], imageKey: 'a', reaction: {status: 'read', value: 6000, raw: '6000'}};
  const h = await harness(t, {storage: {pinterestStateV1: {jobs: [{id: 'old', phase: 'qualifying', items: [item], scope}], selectedId: 'old', pendingReactions: {sourceId: 'old'}, pendingQualified: {request: {id: 'old'}}}}});
  const r = await h.send({type: 'state'}); assert.equal(r.job.phase, 'archived'); assert.equal(r.busy, null); assert.equal(r.job.items[0].reaction.value, 6000);
  for (const type of ['prepare-reactions', 'prepare-qualified', 'pause-reactions']) assert.equal((await h.send({type, id: 'old'})).ok, false);
  const saved = await h.state(); assert.equal(saved.storage.pinterestStateV1.pendingReactions, undefined); assert.equal(saved.storage.pinterestStateV1.pendingQualified, undefined); assert.equal(saved.sim.detailCreated.length, 0);
  assert.equal((await h.send({type: 'filter-reactions', id: 'old', minimum: 5000})).ok, true);
});
test('loaded candidates with a minimum reuse provided counts and download only passing rows', async t => {
  const h = await harness(t);
  await h.rpc('configure', {patch: {items: [raw(), raw('999999', 'd/e/f/b.jpg')], lookupResults: {'123456': {reaction: {status: 'read', value: 4999, raw: '4999', metric: 'heart'}}, '999999': {reaction: {status: 'read', value: 5000, raw: '5000', metric: 'heart'}}}}});
  const s = await start(h, 'loaded', {minimum: 5000}); assert.equal(s.job.phase, 'checking');
  let r;
  for (let n = 0; n < 100; n++) {r = await h.send({type: 'state'}); if (r.job.phase === 'ready') break; await new Promise(resolve => setTimeout(resolve, 5));}
  assert.equal(r.job.phase, 'ready'); assert.equal(r.job.lookupIndex, 2);
  await h.send({type: 'download', id: r.job.id}); const saved = await h.state(); assert.equal(saved.sim.runs[0].items.filter(v => v.state === 'pending').length, 1); assert.equal(saved.sim.detailCreated.length, 0);
});
test('search continuous collection uses batch counts, with no slow detail fallback', async t => {
  const h = await harness(t); const s = await h.send({type: 'start-fast', tabId: 1, max: 1, minimum: 5000}); assert.equal(s.ok, true, s.error);
  const r = await h.send({type: 'feed-tick', id: s.job.id, token: s.job.token, scope, items: [{...raw(), feedSource: 'BaseSearchResource/get', counts: {'1': 5000}, observedAt: '2026-10-30T00:00:00Z'}]}, sender);
  assert.equal(r.continue, false); const done = await h.send({type: 'state'}); assert.equal(done.job.phase, 'ready'); assert.equal(done.job.items[0].reaction.source, 'BaseSearchResource/get');
});
test('actual worker preserves paused addresses on restart and requires matching scope to resume', async t => {
  const h = await harness(t), s = await start(h); assert.equal(s.ok, true, s.error); const id = s.selectedId;
  assert.equal((await h.send({type: 'pause', id})).ok, true);
  const {storage} = await h.state(), restarted = await harness(t, {storage});
  let r = await restarted.send({type: 'state'}); assert.equal(r.job.phase, 'paused'); assert.equal(r.job.items.length, 1);
  await restarted.rpc('configure', {patch: {scope: {...scope, filters: ['减少 AI']}}});
  r = await restarted.send({type: 'resume', id, tabId: 1}); assert.equal(r.ok, false);
  await restarted.rpc('configure', {patch: {scope}}); r = await restarted.send({type: 'resume', id, tabId: 1}); assert.equal(r.job.phase, 'collecting');
});
test('collection budget ends exactly at unique limit and does not start downloading', async t => {
  const h = await harness(t), s = await start(h, 'scroll', {max: 2});
  const j = s.job, r = await h.send({type: 'tick', id: j.id, token: j.token, scope, items: [raw(), raw('999999', 'b/b/b/b.png')], position: {y: 500}}, sender);
  assert.equal(r.continue, false); const v = await h.send({type: 'state'}); assert.equal(v.job.phase, 'ready'); assert.equal(v.job.items.length, 2); assert.equal((await h.state()).sim.runs.length, 0);
});
test('stale tokens, wrong tabs, and page messages cannot mutate download controls', async t => {
  const h = await harness(t), {job: j} = await start(h);
  assert.equal((await h.send({type: 'tick', id: j.id, token: 'old', scope, items: [raw('999999')]}, sender)).continue, false);
  assert.equal((await h.send({type: 'tick', id: j.id, token: j.token, scope, items: [raw('999999')]}, {...sender, tab: {id: 2}})).continue, false);
  assert.equal((await h.send({type: 'download', id: j.id}, sender)).ok, false);
  assert.equal((await h.send({type: 'state'})).job.items.length, 1);
});
test('idle search pauses rather than claiming a full result set', async t => {
  const h = await harness(t), {job: j} = await start(h);
  for (let i = 0; i < 12; i++) await h.send({type: 'tick', id: j.id, token: j.token, scope, items: [raw()], position: {y: i * 500}}, sender);
  const r = await h.send({type: 'state'}); assert.equal(r.job.phase, 'paused'); assert.match(r.job.reason, /不代表.*末尾/);
});
test('failed durable save returns no acknowledgement and keeps original checkpoint', async t => {
  const h = await harness(t), {job: j} = await start(h);
  await h.rpc('configure', {patch: {failSave: true}});
  const r = await h.send({type: 'tick', id: j.id, token: j.token, scope, items: [raw('999999', 'b/c/d/b.png')]}, sender);
  assert.equal(r.ok, false); assert.equal((await h.send({type: 'state'})).job.items.length, 1);
});
test('same-source point selections survive rerender, primary removal repairs duplicate mapping', async t => {
  const h = await harness(t);
  for (const id of ['123456', '999999', '123456']) assert.equal((await h.send({type: 'pick', scope, raw: raw(id)}, sender)).ok, true);
  const s = await start(h, 'selected'); assert.equal(s.job.items.length, 1); assert.equal(s.job.items[0].pinId, '999999'); assert.equal(s.job.items[0].duplicateOf, undefined);
});
test('download uses independent task, only complete Chrome save counts as delivery, retry skips saved successes', async t => {
  const h = await harness(t); const initial = await start(h, 'loaded'); const download = await h.send({type: 'download', id: initial.job.id});
  assert.equal(download.ok, true, download.error); const id = download.job.id; assert.notEqual(id, initial.job.id);
  const offSender = {id: 'test', url: 'chrome-extension://test/offscreen.html'};
  assert.equal((await h.send({type: 'item', id, pinId: '123456', result: {state: 'success', bytes: 99, filename: 'x.jpg'}}, offSender)).ok, true);
  await h.send({type: 'zip-ready', id, bytes: 999, url: 'blob:chrome-extension://test/abc'}, offSender);
  assert.equal((await h.send({type: 'state'})).job.phase, 'saving');
  await h.rpc('configure', {patch: {downloadState: 'complete'}});
  assert.equal((await h.send({type: 'state'})).job.phase, 'complete');
  const retry = await h.send({type: 'retry', id}); assert.equal(retry.ok, false); assert.match(retry.error, /没有需要/);
  const state = await h.state(); assert.equal(state.storage.pinterestStateV1.jobs.find(j => j.id === initial.job.id).phase, 'ready');
});
test('stop is final for that collector and later ticks cannot revive it', async t => {
  const h = await harness(t), {job: j} = await start(h);
  await h.send({type: 'stop', id: j.id}); assert.equal((await h.send({type: 'resume', id: j.id, tabId: 1})).ok, false);
  assert.equal((await h.send({type: 'tick', id: j.id, token: j.token, scope, items: [raw()]}, sender)).continue, false);
  assert.equal((await h.send({type: 'state'})).job.phase, 'stopped');
});


test('fixed-task report tab accepts its ID query and reads the intended original report', async t => {
  const h = await harness(t), {job: j} = await start(h, 'loaded');
  const r = await h.send({type: 'report', id: j.id}, {id: 'test', tab: {id: 99}, url: 'chrome-extension://test/report.html?id=' + j.id});
  assert.equal(r.ok, true, r.error); assert.match(r.text, new RegExp(j.id));
});


test('permission grant starts the durable download even after popup closure and worker restart', async t => {
  const h = await harness(t), {job: j} = await start(h, 'loaded');
  await h.rpc('configure', {patch: {permission: false}});
  const intentId = 'permission-first-download';
  assert.equal((await h.send({type: 'prepare-download', operation: 'download', id: j.id, intentId})).ok, true);
  const saved = await h.state(); assert.equal(saved.sim.runs.length, 0); assert.equal(saved.storage.pinterestStateV1.pendingDownload.sourceId, j.id);
  const restarted = await harness(t, {storage: saved.storage});
  await restarted.rpc('configure', {patch: {permission: false}});
  const result = await restarted.rpc('grant'); assert.equal(result.job.phase, 'downloading');
  assert.equal((await restarted.state()).sim.runs.length, 1);
  await restarted.send({type: 'commit-download-intent', intentId});
  assert.equal((await restarted.state()).sim.runs.length, 1);
});
test('already-granted permissions and duplicate grant/commit events start exactly one download', async t => {
  const h = await harness(t), {job: j} = await start(h, 'loaded'); const intentId = 'already-granted';
  assert.equal((await h.send({type: 'prepare-download', operation: 'download', id: j.id, intentId})).job.phase, 'downloading');
  await h.rpc('grant'); await h.send({type: 'commit-download-intent', intentId});
  assert.equal((await h.state()).sim.runs.length, 1);
});
test('denied or cancelled permission intent never downloads later', async t => {
  const h = await harness(t), {job: j} = await start(h, 'loaded'); const intentId = 'cancelled-permission';
  await h.rpc('configure', {patch: {permission: false}});
  await h.send({type: 'prepare-download', operation: 'download', id: j.id, intentId});
  await h.send({type: 'cancel-download-intent', intentId}); await h.rpc('grant');
  assert.equal((await h.state()).sim.runs.length, 0);
});

test('homepage loaded/selected modes persist real Pin sources without a keyword', async t => {
  const h = await harness(t), home = {url: 'https://www.pinterest.com/', filters: ['全部'], kind: 'home', feed: 'homefeed-feed'};
  await h.rpc('configure', {patch: {scope: home}});
  const loaded = await start(h, 'loaded', {name: ''}); assert.equal(loaded.ok, true, loaded.error); assert.equal(loaded.job.name, 'Pinterest首页推荐');
  const senderHome = {id: 'test', url: home.url, tab: {id: 1}};
  const picked = await h.send({type: 'pick', scope: home, raw: raw()}, senderHome); assert.equal(picked.ok, true, picked.error);
  const chosen = await start(h, 'selected'); assert.equal(chosen.ok, true); assert.equal(chosen.job.scope.feed, 'homefeed-feed');
  assert.equal((await h.send({type: 'download', id: loaded.job.id})).ok, true);
});
