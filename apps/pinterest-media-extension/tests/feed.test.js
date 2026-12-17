import test from 'node:test';
import assert from 'node:assert/strict';
import vm from 'node:vm';
import {projectFeed, mergeFeed, observeFeed} from '../feed.js';
import {eligibleCount, downloadItems, report} from '../core.js';
const pin = (id, n, image = id) => ({type: 'pin', privacy: 'public', id, title: '公开图片', reaction_counts: {'1': n, '5': 1}, images: {orig: {url: `https://i.pinimg.com/originals/a/b/c/${image}.jpg`, width: 900}}, account_secret: 'must-not-cross'});
const packet = pins => ({resource_response: {status: 'success', data: pins}, client_context: {secret: 'must-not-cross'}});
const job = () => ({id: 'test', name: '批量测试', mode: 'fast', scope: {url: 'https://www.pinterest.com/'}, items: [], reactionMinimum: 5000, qualifiedTarget: 2, maxChecks: 100, maxSteps: 100});
test('projects public feed Pins only, preserves heart and total counts, never exports account context', () => {
  const rows = projectFeed(packet([pin('111111', 10869), {...pin('222222', 9000), privacy: 'secret'}, {...pin('333333', 9000), reaction_counts: null}]));
  assert.equal(rows.length, 1); assert.equal(rows[0].counts['1'], 10869); assert.equal(rows[0].counts['5'], 1);
  assert.doesNotMatch(JSON.stringify(rows), /must-not-cross|client_context|account_secret/);
  assert.deepEqual(projectFeed({resource_response: {status: 'error', data: [pin('111111', 9000)]}}), []);
});
test('observed search results shape retains source across page-independent Pin parsing', () => {
  const packet = {resource_response: {status: 'success', endpoint_name: 'v3_search_pins', data: {results: [pin('449515606581233028', 5000)], clientTrackingParams: 'never-save'}}};
  const rows = projectFeed(packet); assert.equal(rows[0].feedSource, 'BaseSearchResource/get'); assert.doesNotMatch(JSON.stringify(rows), /never-save/);
  const home = job(); mergeFeed(home, rows); assert.equal(home.items[0].reaction.source, 'BaseSearchResource/get');
  const search = job(); search.scope.url = 'https://www.pinterest.com/search/pins/?q=test'; mergeFeed(search, rows);
  assert.equal(search.items[0].reaction.value, 5000); assert.equal(search.items[0].reaction.source, 'BaseSearchResource/get');
});
test('batch merge skips low hearts despite high other reactions and stops exactly at distinct target', () => {
  const j = job(), low = {...pin('111111', 4999), reaction_counts: {'1': 4999, '5': 10000}};
  mergeFeed(j, projectFeed(packet([low, pin('222222', 5000), pin('333333', 8000, '222222'), pin('444444', 8000), pin('555555', 9000)])));
  assert.equal(eligibleCount(j), 2); assert.equal(j.items.length, 4); assert.equal(j.qualifiedIndex, 4);
  assert.equal(j.items[0].reaction.totalReactions, 14999); assert.equal(j.items[1].reaction.value, 5000);
  assert.equal(downloadItems(j.items, 5000).filter(r => r.state === 'pending' && !r.duplicateOf).length, 2);
  assert.match(report(j), /心形赞筛选/); assert.match(report(j), /14999/);
});
test('invalid count, malformed image, unknown counts and check budget cannot fabricate qualifying results', () => {
  const j = job(); j.maxChecks = 1;
  const pins = [pin('111111', -1), {...pin('222222', 5000), images: {orig: {url: 'https://evil.test/a.jpg'}}}, {...pin('333333', 9000), reaction_counts: {}}, pin('444444', 4999), pin('555555', 8000)];
  mergeFeed(j, projectFeed(packet(pins))); assert.equal(j.items.length, 1); assert.equal(eligibleCount(j), 0);
});
test('serialized MAIN observer passively captures only feed GET, keeps requests unchanged and stops parsing', async () => {
  const posted = [], events = {}, requests = [];
  class XHR {open(...args){requests.push(args);} send(){} addEventListener(type, fn){this.load = fn;}}
  const window = {postMessage: v => posted.push(v), addEventListener: (name, fn) => events[name] = fn, fetch: async () => ({status: 200, clone(){return {text: async () => JSON.stringify(packet([pin('111111', 10869)]))};}})};
  const context = vm.createContext({window, XMLHttpRequest: XHR, URL, location: {href: 'https://www.pinterest.com/', origin: 'https://www.pinterest.com'}});
  vm.runInContext(`(${observeFeed.toString()})('token')`, context);
  const request = new XHR(); request.open('GET', '/resource/UserHomefeedResource/get/'); request.send(); request.responseText = JSON.stringify(packet([pin('111111', 10869)])); request.status = 200; request.load();
  assert.equal(posted[0].rows[0].counts['1'], 10869); assert.deepEqual(requests[0], ['GET', '/resource/UserHomefeedResource/get/']);
  const telemetry = new XHR(); telemetry.open('POST', '/resource/ApiSResource/create/'); telemetry.send(); assert.equal(telemetry.load, undefined);
  const search = new XHR(); search.open('POST', '/resource/BaseSearchResource/get/'); search.send(); search.status = 200; search.responseType = 'json'; search.response = {resource_response: {status: 'success', data: {results: [pin('222222', 5000)]}}}; search.load();
  assert.equal(posted[1].rows[0].feedSource, 'BaseSearchResource/get'); assert.equal(window.__pinterestPublicPinCountsV1['222222'].counts['1'], 5000);
  const unknownScene = new XHR(); unknownScene.open('GET', '/resource/NewSceneResource/get/'); unknownScene.send(); unknownScene.status = 200; unknownScene.responseType = 'json'; unknownScene.response = {resource_response: {status: 'success', data: {new_wrapper: {arbitrary_nested_results: [pin('333333', 8000)]}}}}; unknownScene.load();
  assert.equal(posted[2].rows[0].feedSource, 'NewSceneResource/get'); assert.equal(posted[2].rows[0].counts['1'], 8000);
  events.message({source: window, origin: 'https://www.pinterest.com', data: {type: 'pi-feed-stop', token: 'token'}}); request.load(); assert.equal(posted.length, 3);
});
test('late count metadata updates an already persisted unknown Pin even at the candidate budget', () => {
  const j = job(); j.maxChecks = 1;
  const first = projectFeed(packet([pin('123456', 0)]))[0]; mergeFeed(j, [first]);
  j.items[0].reaction = {status: 'unknown'};
  mergeFeed(j, [{...first, counts: {'1': 6000}, feedSource: 'AnySceneResource/get'}]);
  assert.equal(j.items.length, 1); assert.equal(j.items[0].reaction.value, 6000); assert.equal(eligibleCount(j), 1);
});
