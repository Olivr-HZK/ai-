import test from 'node:test';
import assert from 'node:assert/strict';
import vm from 'node:vm';
import {readFile} from 'node:fs/promises';
import {parseHTML} from 'linkedom';
import {normalize} from '../core.js';
const source = await readFile(new URL('../page.js', import.meta.url), 'utf8');
const images = await readFile(new URL('../images.js', import.meta.url), 'utf8');
function element(patch = {}) {
  const attrs = patch.attrs || {};
  return {tagName: 'IFRAME', parentElement: null, hidden: false, inert: false, style: {display: 'block', visibility: 'visible', opacity: '1'}, getAttribute: key => attrs[key] ?? null, closest: () => null, getBoundingClientRect: () => ({width: 300, height: 100, left: 0, top: 0, right: 300, bottom: 100}), ...patch};
}
const img = '<img src="https://i.pinimg.com/236x/e9/7b/48/e97b487f2c82eb48669411b7aa633896.jpg" srcset="https://i.pinimg.com/originals/e9/7b/48/e97b487f2c82eb48669411b7aa633896.jpg 4x">';
function fixture({url = 'https://www.pinterest.com/search/pins/?q=日韩男', online = true, blocked = false, blockers = null, feed = true, filters = [], html = null, ack = {ok: true, continue: false}} = {}) {
  const {document, Event} = parseHTML('<html><body>' + (html ?? (feed ? `<div data-test-id="search-feed"><div data-test-id="pin" data-test-pin-id="280278776802016633"><a href="https://www.pinterest.com/pin/280278776802016633/">${img}</a></div></div>` : img)) + '</body></html>');
  const query = document.querySelectorAll.bind(document), listeners = [], sent = [], scrolls = [];
  document.querySelectorAll = selector => selector.includes('password') ? (blockers || (blocked ? [element()] : [])) : selector.includes('aria-selected') ? filters : query(selector);
  document.visibilityState = 'visible'; document.scrollingElement = document.documentElement;
  for (const el of document.querySelectorAll('*')) el.getBoundingClientRect = () => ({width: 300, height: 100, left: 0, top: 0, right: 300, bottom: 100});
  const styles = el => ({display: el.style.display || 'block', visibility: el.style.visibility || 'visible', opacity: el.style.opacity || '1', contentVisibility: el.style.contentVisibility, backgroundImage: el.style.backgroundImage, overflowY: el.style.overflowY});
  const ctx = vm.createContext({URL, document, location: new URL(url), navigator: {onLine: online}, MutationObserver: class {observe(){}}, chrome: {runtime: {id: 'test', onMessage: {addListener(f){listeners.push(f);}}, async sendMessage(m){sent.push(m); return m.type === 'pick' ? {ok: true, draft: {items: [m.raw]}} : ack;}}}, scrollX: 0, scrollY: 1234, innerHeight: 800, innerWidth: 1200, getComputedStyle: styles, setTimeout, requestAnimationFrame(){}, window: {addEventListener(){}, postMessage(){}, scrollBy(o){scrolls.push(o);}}, console});
  vm.runInContext(images, ctx); vm.runInContext(source, ctx);
  const message = m => new Promise(resolve => listeners[0]({target: 'page', ...m}, {id: 'test'}, resolve));
  return {message, sent, scrolls, ctx, listeners, document, Event};
}
test('generic image scanner preserves actual Pin links, image identity, candidates and position', async () => {
  const f = fixture(), r = await f.message({action: 'scan'});
  assert.equal(r.ok, true, r.error); assert.equal(r.items[0].linkedPinId, '280278776802016633'); assert.match(r.items[0].pinId, /^img_/); assert.match(r.items[0].srcset, /originals/); assert.equal(r.position.y, 1234);
  assert.ok(normalize(r.items[0])); vm.runInContext(source, f.ctx); assert.equal(f.listeners.length, 1);
});
test('offline, visible login/verification and non-Pinterest pages remain blocked', async () => {
  for (const config of [{online: false}, {blocked: true}, {url: 'https://example.com/'}]) assert.equal((await fixture(config).message({action: 'scan'})).ok, false);
});
test('all Pinterest routes work without any named feed or Pin card container', async () => {
  for (const url of ['https://www.pinterest.com/', 'https://www.pinterest.com/search/pins/', 'https://www.pinterest.com/pin/123456/', 'https://www.pinterest.com/oliver/board/', 'https://www.pinterest.com/oliver/', 'https://www.pinterest.com/new-layout/anything/']) {
    const r = await fixture({url, feed: false}).message({action: 'scan'});
    assert.equal(r.ok, true, r.error); assert.equal(r.items.length, 1); assert.equal(r.items[0].href, url); assert.equal(r.items[0].linkedPinId, null); assert.ok(normalize(r.items[0]));
  }
  const empty = await fixture({html: ''}).message({action: 'scan'}); assert.equal(empty.ok, true); assert.equal(empty.items.length, 0);
});
test('actual collector never scrolls before durable acknowledgement or after stopping', async () => {
  for (const ack of [{ok: false, error: 'save failed'}, {ok: true, continue: false}]) {
    const f = fixture({ack}); await f.message({action: 'run', id: 'j', token: 't'}); await new Promise(resolve => setImmediate(resolve));
    assert.equal(f.sent.length, 1); assert.equal(f.sent[0].type, 'tick'); assert.equal(f.scrolls.length, 0);
  }
});
test('hidden or passive reCAPTCHA badges do not block, visible challenge still blocks', async () => {
  const hidden = element({parentElement: element({style: {visibility: 'hidden', opacity: '1'}})});
  const passive = element({attrs: {src: 'https://www.recaptcha.net/recaptcha/enterprise/anchor?size=invisible'}});
  for (const blockers of [[hidden], [passive], [element({closest: s => s === '.grecaptcha-badge' ? {} : null})]]) assert.equal((await fixture({blockers}).message({action: 'scan'})).ok, true);
  assert.equal((await fixture({blockers: [element({attrs: {src: 'https://www.recaptcha.net/recaptcha/enterprise/bframe'}})]}).message({action: 'scan'})).ok, false);
});
test('hidden/inert/transparent/offscreen verification controls are not open challenges', async () => {
  const nodes = [element({hidden: true}), element({inert: true}), element({attrs: {'aria-hidden': 'true'}}), element({parentElement: element({style: {opacity: '0'}})}), element({getBoundingClientRect: () => ({width: 1, height: 1, left: -10000, right: -9999, top: 0, bottom: 1})})];
  assert.equal((await fixture({blockers: nodes}).message({action: 'scan'})).ok, true);
});
test('plain pictures can be picked without navigating or requiring Pin IDs', async () => {
  const f = fixture({feed: false, url: 'https://www.pinterest.com/any-page/'});
  await f.message({action: 'pick-mode', ids: []}); const event = new f.Event('click', {bubbles: true, cancelable: true}); f.document.querySelector('img').dispatchEvent(event); await new Promise(resolve => setImmediate(resolve));
  assert.equal(f.sent[0].type, 'pick'); assert.equal(f.sent[0].raw.linkedPinId, null); assert.equal(event.defaultPrevented, true); assert.ok(normalize(f.sent[0].raw));
});
test('carousel images under one Pin retain distinct image identities; hidden/foreign images are skipped', async () => {
  const f = fixture({html: `<a href="https://www.pinterest.com/pin/123456/">${img}<img src="https://i.pinimg.com/originals/a/b/c/other.jpg"></a><img style="display:none" src="https://i.pinimg.com/a.jpg"><img src="https://evil.test/a.jpg">`});
  const r = await f.message({action: 'scan'}); assert.equal(r.items.length, 2); assert.notEqual(r.items[0].pinId, r.items[1].pinId); assert.equal(r.items[0].linkedPinId, r.items[1].linkedPinId);
});
test('inline background and video poster images use the same route-independent scanner', async () => {
  const f = fixture({html: '<div style="background-image:url(https://i.pinimg.com/originals/a.jpg)"></div><video poster="https://i.pinimg.com/originals/b.png"></video>'});
  const r = await f.message({action: 'scan'}); assert.equal(r.items.length, 2); assert.ok(r.items.every(v => normalize(v)));
});
test('nested image scroll container is detected and recorded without a route adapter', async () => {
  const f = fixture({html: `<div id="pane" style="overflow-y:auto">${img}</div>`}); const pane = f.document.getElementById('pane'); Object.assign(pane, {scrollHeight: 3000, clientHeight: 400, scrollTop: 120});
  pane.scrollBy = options => f.scrolls.push({nested: true, ...options});
  const r = await f.message({action: 'scan'}); assert.equal(r.position.container, 'nested'); assert.equal(r.position.y, 120);
  f.ctx.__pinterestImagesV1.scroll(); assert.equal(f.scrolls[0].nested, true);
});
test('home shelf hiding preserves selected scope while new visible shelf is detected', async () => {
  const filters = [element({tagName: 'BUTTON', textContent: '全部'})], f = fixture({url: 'https://www.pinterest.com/', filters});
  assert.deepEqual(Array.from((await f.message({action: 'scan'})).scope.filters), ['全部']); filters.splice(0);
  assert.deepEqual(Array.from((await f.message({action: 'scan'})).scope.filters), ['全部']); filters.push(element({tagName: 'BUTTON', textContent: '动漫'}));
  assert.deepEqual(Array.from((await f.message({action: 'scan'})).scope.filters), ['动漫']);
});
