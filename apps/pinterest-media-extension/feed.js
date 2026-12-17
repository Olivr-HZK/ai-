import {normalize, mergeRecords, reactionDecision} from './core.js';

// This function is also serialized into MAIN. Keep it self-contained and project
// public Pin fields before crossing into the extension; never retain raw packets.
export const projectFeed = body => observeFeed(null, body);

export function mergeFeed(job, incoming) {
  if (!Array.isArray(incoming) || !incoming.length) return;
  const rows = new Map(job.items.map(r => [r.pinId, r]));
  const passing = new Map();
  for (const r of job.items) if (reactionDecision(r, job.reactionMinimum).eligible) passing.set(r.imageKey, (passing.get(r.imageKey) || 0) + 1);
  for (const raw of incoming.slice(0, 500)) {
    if (passing.size >= job.qualifiedTarget) break;
    const item = normalize(raw), entries = Object.entries(raw.counts || {});
    if (!item || !entries.length || entries.length > 30 || entries.some(([k, v]) => !/^\d{1,3}$/.test(k) || !Number.isSafeInteger(v) || v < 0)) continue;
    const total = entries.reduce((n, [, v]) => n + v, 0), source = raw.feedSource || 'UserHomefeedResource/get';
    if (!Number.isSafeInteger(total) || !/^\d{4}-\d\d-\d\dT/.test(raw.observedAt || '') || !/^[A-Za-z][A-Za-z0-9]*Resource\/get$/.test(source)) continue;
    let prior = rows.get(item.pinId);
    if (!prior) {if (job.items.length >= job.maxChecks) continue; prior = item; job.items.push(prior); rows.set(prior.pinId, prior);}
    else if (reactionDecision(prior, job.reactionMinimum).eligible) {const n = passing.get(prior.imageKey) || 0; if (n <= 1) passing.delete(prior.imageKey); else passing.set(prior.imageKey, n - 1);}
    const hearts = raw.counts['1'] || 0;
    prior.reaction = {status: 'read', value: hearts, raw: String(hearts), approximate: false, metric: 'heart', totalReactions: total, counts: Object.fromEntries(entries), observedAt: raw.observedAt, source};
    prior.domChecked = true;
    if (hearts >= job.reactionMinimum) passing.set(prior.imageKey, (passing.get(prior.imageKey) || 0) + 1);
  }
  job.items = mergeRecords(job.items, []);
  job.qualifiedIndex = job.items.filter(r => r.domChecked || r.reaction?.status === 'read').length;
}

// Observe only the feed reads the webpage already issues (home GET/search POST).
// No endpoint replay,
// authentication headers, cookies, telemetry POSTs or account context are read.
export function observeFeed(token, body) {
function projectFeed(body, resource) {
  if (body?.resource_response?.status !== 'success') return [];
  const data = body.resource_response.data;
  const feedSource = resource || (Array.isArray(data) ? 'UserHomefeedResource/get' : 'BaseSearchResource/get');
  const rows = [], stack = [data], seen = new Set(); let visited = 0;
  while (stack.length && visited++ < 30000 && rows.length < 500) {
    const p = stack.pop(); if (!p || typeof p !== 'object') continue;
    if (Array.isArray(p)) {for (let i = p.length - 1; i >= 0; i--) stack.push(p[i]); continue;}
    if (p.type !== 'pin') {for (const [key, value] of Object.entries(p)) if (value && typeof value === 'object' && !/^(client_context|context|users|viewer|session|cookies|auth|csrf|experiments)$/i.test(key)) stack.push(value); continue;}
    if (!/^\d{5,30}$/.test(String(p.id)) || seen.has(String(p.id)) || (p.privacy && p.privacy !== 'public')) continue;
    const counts = p.reaction_counts;
    if (!counts || typeof counts !== 'object' || Array.isArray(counts)) continue;
    const entries = Object.entries(counts);
    if (!entries.length || entries.length > 30 || entries.some(([k, v]) => !/^\d{1,3}$/.test(k) || !Number.isSafeInteger(v) || v < 0)) continue;
    const total = entries.reduce((n, [, v]) => n + v, 0); if (!Number.isSafeInteger(total)) continue;
    const images = Object.values(p.images || {}).slice(0, 20).filter(v => {
      try {const u = new URL(v?.url); return u.protocol === 'https:' && u.hostname === 'i.pinimg.com' && !u.port && !u.username && !u.password && /\.(jpg|jpeg|png|webp|gif|avif)$/i.test(u.pathname);} catch {return false;}
    });
    if (!images.length) continue;
    seen.add(String(p.id));
    rows.push({pinId: String(p.id), href: `https://www.pinterest.com/pin/${p.id}/`, title: String(p.title || p.grid_title || '').slice(0, 600), srcset: images.map(v => `${v.url} ${Math.max(1, Number(v.width) || 1)}w`).join(','), counts: Object.fromEntries(entries), feedSource, observedAt: new Date().toISOString()});
  }
  return rows;
}

  if (token === null) return projectFeed(body);
  const project = projectFeed;
  const KEY = '__pinterestPublicFeedObserverV3';
  if (window[KEY]) {window[KEY].token = token; return;}
  const state = window[KEY] = {token};
  const match = value => {
    try {const u = new URL(value, location.href); return u.origin === location.origin && /^\/resource\/[A-Za-z][A-Za-z0-9]*Resource\/get\/$/.test(u.pathname) ? u.pathname.slice(10, -1) : null;} catch {return null;}
  };
  const allowed = method => method === 'GET' || method === 'POST';
  const emit = (text, status, expected, source) => {
    const active = state.token; if (!active || active !== expected) return;
    if (status === 403 || status === 429) {window.postMessage({type: 'pi-feed', token: active, error: `批量读取返回HTTP ${status}，已暂停`}, location.origin); return;}
    if (status !== 200 || (typeof text === 'string' && text.length > 12000000)) return;
    try {
      const rows = project(typeof text === 'string' ? JSON.parse(text) : text, source);
      const cache = window.__pinterestPublicPinCountsV1 ||= Object.create(null);
      for (const r of rows) cache[r.pinId] = {counts: r.counts, observedAt: r.observedAt, feedSource: r.feedSource, imageKeys: r.srcset.split(',').map(v => {const u = new URL(v.trim().split(/\s+/)[0]); return u.hostname + u.pathname.replace(/^\/(?:originals|\d+x(?:\d+)?(?:_[a-z0-9]+)?)\//i, '/');})};
      const keys = Object.keys(cache); for (const key of keys.slice(0, Math.max(0, keys.length - 5000))) delete cache[key];
      window.postMessage({type: 'pi-feed', token: active, rows}, location.origin);
    } catch { /* Malformed packets are not evidence. */ }
  };
  const open = XMLHttpRequest.prototype.open, send = XMLHttpRequest.prototype.send;
  const reads = new WeakMap();
  XMLHttpRequest.prototype.open = function(method, url, ...args) {const source = match(url); reads.set(this, allowed(String(method).toUpperCase(), source) && source); return open.call(this, method, url, ...args);};
  XMLHttpRequest.prototype.send = function(...args) {
    const expected = state.token;
    const source = reads.get(this);
    if (expected && source) this.addEventListener('load', () => {
      if (this.responseType === 'json') emit(this.response, this.status, expected, source);
      else if (!this.responseType || this.responseType === 'text') emit(this.responseText, this.status, expected, source);
    }, {once: true});
    return send.apply(this, args);
  };
  const fetch = window.fetch;
  window.fetch = function(input, init) {
    const expected = state.token;
    const result = fetch.apply(this, arguments);
    const source = match(input?.url || input);
    if (expected && allowed(String(init?.method || input?.method || 'GET').toUpperCase(), source) && source) result.then(r => {if (state.token === expected) r.clone().text().then(t => emit(t, r.status, expected, source)).catch(() => {});}).catch(() => {});
    return result;
  };
  window.addEventListener('message', e => {if (e.source === window && e.origin === location.origin && e.data?.type === 'pi-feed-stop' && e.data.token === state.token) state.token = null;});
}
