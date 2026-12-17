import test from 'node:test';
import assert from 'node:assert/strict';
import {candidates, normalize, mergeRecords, imageKey, imageId, imageExtension, searchURL, sameScope, report, safeName, pageContext} from '../core.js';
const path = 'e9/7b/48/e97b487f2c82eb48669411b7aa633896.jpg';
const raw = (id = '280278776802016633', tail = path) => ({pinId: id, href: `/pin/${id}/`, src: `https://i.pinimg.com/236x/${tail}`, srcset: `https://i.pinimg.com/236x/${tail} 1x, https://i.pinimg.com/474x/${tail} 2x, https://i.pinimg.com/736x/${tail} 3x, https://i.pinimg.com/originals/${tail} 4x`, title: '卡片|标题'});
test('observed real Pinterest card selects supplied originals before lower resolutions', () => {
  assert.deepEqual(candidates(raw()), ['originals', '736x', '474x', '236x'].map(s => `https://i.pinimg.com/${s}/${path}`));
  const r = normalize(raw()); assert.equal(r.href, 'https://www.pinterest.com/pin/280278776802016633/');
});
test('does not construct an original URL when srcset has none', () => {
  assert.deepEqual(candidates({src: `https://i.pinimg.com/236x/${path}`}), [`https://i.pinimg.com/236x/${path}`]);
});
test('rejects other hosts, credentials, scripts, fake IDs, foreign and conflicting Pin links', () => {
  for (const url of ['https://i.pinimg.com.evil.com/a.jpg', 'javascript:alert(1)', 'http://i.pinimg.com/a.jpg', 'https://user@i.pinimg.com/a.jpg', 'https://i.pinimg.com:8080/a.jpg', 'https://i.pinimg.com/a.svg']) assert.deepEqual(candidates({src: url}), []);
  for (const patch of [{pinId: 'oops'}, {href: '/pin/999999/'}, {href: 'https://evil.com/pin/280278776802016633/'}]) assert.equal(normalize({...raw(), ...patch}), null);
});
test('deduplicates sizes and Pins, upgrades observed quality, and preserves result fields', () => {
  const one = normalize({...raw(), srcset: ''}); one.state = 'success'; one.filename = 'saved.jpg';
  const rows = mergeRecords([one], [raw(), raw('999999')]);
  assert.equal(rows.length, 2); assert.equal(rows[1].duplicateOf, one.pinId); assert.match(rows[0].candidates[0], /originals/); assert.equal(rows[0].filename, 'saved.jpg'); assert.equal(rows[0].state, 'success');
  assert.equal(mergeRecords(rows.slice(1), [])[0].duplicateOf, undefined);
  assert.equal(imageKey(`https://i.pinimg.com/736x/${path}?x=1`), imageKey(`https://i.pinimg.com/originals/${path}`));
});
test('unique image budget bounds collection without mixing sources', () => {
  const rows = mergeRecords([], [raw(), raw('999999'), raw('888888', 'a/b/c/another.png')], 1);
  assert.equal(rows.length, 1);
  assert.equal(searchURL('https://pinterest.com/search/pins/?rs=typed&q=日韩男#x'), searchURL('https://www.pinterest.com/search/pins/?q=日韩男&rs=typed'));
  const s = {url: 'https://www.pinterest.com/search/pins/?q=日韩男', filters: []};
  assert.equal(sameScope(s, {...s, filters: ['减少 AI']}), false);
  assert.throws(() => searchURL('https://www.pinterest.com/pin/123456/'));
});
test('image sniffing rejects HTML and supports expected original byte formats', () => {
  assert.equal(imageExtension(Uint8Array.of(255,216,255)), 'jpg');
  assert.equal(imageExtension(Uint8Array.of(137,80,78,71,13,10,26,10)), 'png');
  assert.equal(imageExtension(new TextEncoder().encode('GIF89a')), 'gif');
  assert.equal(imageExtension(new TextEncoder().encode('RIFF0000WEBP')), 'webp');
  assert.equal(imageExtension(new TextEncoder().encode('0000ftypavif')), 'avif');
  assert.throws(() => imageExtension(new TextEncoder().encode('<html>login')));
});
test('report preserves each Pin source, duplicate reference and resolution downgrade', () => {
  const rows = mergeRecords([], [raw(), raw('999999')]);
  Object.assign(rows[0], {state: 'success', actualUrl: rows[0].candidates[1], fallback: true, width: 736, height: 1020, bytes: 1000, filename: 'images/x.jpg'});
  const text = report({id: 'test', name: '日韩男', scope: {url: 'https://www.pinterest.com/search/pins/?q=x'}, items: rows, createdAt: '2026-10-29'});
  assert.match(text, /已降级/); assert.match(text, /重复，参见 280278776802016633/); assert.match(text, /736×1020/); assert.match(text, /未进行男性主体/); assert.match(text, /卡片\\\|标题/);
  assert.equal(safeName('../../x:test'), '_.._x_test');
});

test('minimum reactions include equality, exclude missing counts and repair shared-image primary after filtering', async () => {
  const {reactionDecision, reactionMinimum, downloadItems, eligibleCount} = await import('../core.js');
  const rows = mergeRecords([], [raw(), raw('999999'), raw('888888', 'a/b/c/other.jpg')]);
  rows[0].reaction = {status: 'read', value: 99, raw: '99'};
  rows[1].reaction = {status: 'read', value: 100, raw: '100'};
  const items = downloadItems(rows, 100);
  assert.equal(items[0].state, 'excluded'); assert.equal(items[1].state, 'pending'); assert.equal(items[1].duplicateOf, undefined);
  assert.equal(items[2].state, 'excluded'); assert.match(items[2].filterReason, /未确认/); assert.equal(eligibleCount({items, reactionMinimum: 100}), 1);
  assert.equal(reactionDecision({reaction: {status: 'read', value: 0}}, 0).eligible, true);
  assert.equal(reactionDecision({reaction: {status: 'read', value: 12000, approximate: true}}, 10000).eligible, true);
  assert.equal(downloadItems(items, 0).filter(r => r.state === 'excluded').length, 0);
  for (const n of [-1, 1.2, 'bad', Infinity]) assert.throws(() => reactionMinimum(n));
});
test('image-only records have stable size-independent identities, real provenance and no fabricated Pin links', () => {
  const base = {imageOnly: true, href: 'https://www.pinterest.com/oliver/board/', src: `https://i.pinimg.com/236x/${path}`};
  const a = normalize(base), b = normalize({...base, src: `https://i.pinimg.com/originals/${path}`});
  assert.equal(a.pinId, b.pinId); assert.equal(a.pinId, imageId(imageKey(base.src))); assert.equal(a.linkedPinId, null);
  assert.equal(mergeRecords([], [base, {...base, src: `https://i.pinimg.com/originals/${path}`}]).length, 1);
  assert.equal(normalize({...base, href: 'https://evil.test/'}), null); assert.equal(normalize({...base, pinId: 'img_deadbeefdeadbeef'}), null);
  const text = report({id: 'generic', name: 'board', scope: {url: base.href}, items: [a]}); assert.match(text, /oliver\/board/); assert.doesNotMatch(text, /\/pin\/img_/);
});
test('arbitrary Pinterest routes remain source-bound without per-scene registration', () => {
  for (const path of ['/pin/123456/', '/someone/', '/someone/board/section/', '/ideas/new-layout/', '/search/pins/', '/new-route/%broken/']) {
    const url = 'https://www.pinterest.com' + path; assert.equal(pageContext(url).kind, 'page');
    assert.equal(sameScope({url, filters: []}, {url, filters: []}), true);
    assert.equal(sameScope({url, filters: []}, {url: 'https://www.pinterest.com/another/', filters: []}), false);
  }
});

test('homepage collection needs no search query and remains isolated from search/unsupported routes', async () => {
  const {collectionURL, pageContext} = await import('../core.js');
  assert.equal(collectionURL('https://pinterest.com/#x'), 'https://www.pinterest.com/');
  assert.equal(pageContext('https://www.pinterest.com/').label, '首页推荐流');
  const home = {url: 'https://www.pinterest.com/', filters: ['全部'], feed: 'homefeed-feed'};
  assert.equal(sameScope(home, {...home}), true); assert.equal(sameScope(home, {...home, filters: ['动漫']}), false);
  assert.equal(sameScope(home, {url: 'https://www.pinterest.com/search/pins/?q=x', filters: ['全部']}), false);
  assert.equal(sameScope(home, {...home, feed: 'search-feed'}), false);
  for (const url of ['https://evil.test/', 'http://www.pinterest.com/', 'https://user@www.pinterest.com/', 'https://www.pinterest.com:8080/']) assert.throws(() => collectionURL(url));
  const old = {url: 'https://www.pinterest.com/search/pins/?q=x', filters: []};
  assert.equal(sameScope(old, {...old, kind: 'search', feed: 'search-feed'}), true);
});
