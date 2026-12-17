import test from 'node:test';
import assert from 'node:assert/strict';
import vm from 'node:vm';
import {readPinBatch} from '../counts-reader.js';
const href = 'https://www.pinterest.com/search/pins/?q=test';
async function run(patch = {}, ids = ['123456']) {
  const document = {visibilityState: 'visible', getElementById: id => id === '__PWS_DATA__' ? {textContent: JSON.stringify({client_context: {secret: 'must-not-return'}, props: {initialReduxState: {pins: {123456: {id: '123456', type: 'pin', privacy: 'public', reaction_counts: {'1': 5000, '5': 3}}}}}})} : null};
  const ctx = vm.createContext({URL, location: new URL(href), document, window: {}, fetch(){throw new Error('No request allowed');}, ...patch});
  const result = await vm.runInContext(`(${readPinBatch.toString()})(${JSON.stringify(ids)}, ${JSON.stringify(href)})`, ctx);
  return result;
}
test('already-provided public Pin counts project exact hearts/total with no request or account data', async () => {
  const result = await run(); assert.equal(result.results[0].reaction.value, 5000); assert.equal(result.results[0].reaction.totalReactions, 5003); assert.equal(result.results[0].reaction.source, '__PWS_DATA__'); assert.doesNotMatch(JSON.stringify(result), /must-not-return|client_context/);
});
test('hidden or changed original page and oversized count batches are refused', async () => {
  for (const patch of [{document: {visibilityState: 'hidden'}}, {location: new URL('https://www.pinterest.com/')}]) assert.ok((await run(patch)).error);
  assert.ok((await run({}, Array.from({length: 201}, (_, i) => String(100000+i)))).error);
});
test('normal feed cache counts are reused and missing counts remain unknown', async () => {
  const result = await run({window: {__pinterestPublicPinCountsV1: {'123456': {counts: {'1': 6000}, feedSource: 'BaseSearchResource/get', observedAt: '2026-10-30T00:00:00Z'}}}}, ['123456', '999999']);
  assert.equal(result.results[0].reaction.value, 6000); assert.equal(result.results[0].reaction.source, 'BaseSearchResource/get'); assert.equal(result.results[1].reaction.status, 'unknown'); assert.equal(result.results[1].reaction.value, undefined);
});
test('an unlinked image gets counts only from a unique matching Pin image, with no guessed Pin ID', async () => {
  const imageKey = 'i.pinimg.com/a/b/c/a.jpg', id = 'img_0123456789abcdef';
  const cache = {111111: {counts: {'1': 5000}, imageKeys: [imageKey], feedSource: 'BoardFeedResource/get'}};
  const one = await run({window: {__pinterestPublicPinCountsV1: cache}}, [{id, imageKey}]);
  assert.equal(one.results[0].reaction.value, 5000); assert.equal(one.results[0].reaction.linkedPinId, '111111'); assert.equal(one.results[0].pinId, id);
  cache['222222'] = {counts: {'1': 9000}, imageKeys: [imageKey], feedSource: 'RelatedPinResource/get'};
  const ambiguous = await run({window: {__pinterestPublicPinCountsV1: cache}}, [{id, imageKey}]);
  assert.equal(ambiguous.results[0].reaction.status, 'unknown'); assert.match(ambiguous.results[0].reaction.reason, /多个Pin/);
});
