// Serialized into MAIN: project only requested public Pin counts, never raw
// initialization data, account context, credentials, or new network requests.
export async function readPinBatch(input, expectedURL) {
  const current = new URL(location.href), expected = new URL(expectedURL);
  current.hash = ''; expected.hash = '';
  if (current.href !== expected.href || current.protocol !== 'https:' || !['www.pinterest.com', 'pinterest.com'].includes(current.hostname) || document.visibilityState !== 'visible') return {error: '原浏览页已切换或隐藏，请恢复后继续'};
  if (!Array.isArray(input) || input.length > 200) return {error: '无效图片批次'};
  const rows = input.map(v => typeof v === 'string' ? {id: v, pinId: v} : v);
  if (rows.some(v => !v || !/^(?:\d{5,30}|img_[a-f0-9]{16})$/.test(v.id))) return {error: '无效图片批次'};
  const pinRows = new Map(), imageRows = new Map(), found = new Map(), matches = new Map(), observedAt = new Date().toISOString();
  for (const r of rows) {
    const pinId = /^\d{5,30}$/.test(String(r.pinId)) ? String(r.pinId) : /^\d{5,30}$/.test(r.id) ? r.id : null;
    if (pinId) {if (!pinRows.has(pinId)) pinRows.set(pinId, []); pinRows.get(pinId).push(r.id);}
    else if (typeof r.imageKey === 'string' && r.imageKey.startsWith('i.pinimg.com/')) {if (!imageRows.has(r.imageKey)) imageRows.set(r.imageKey, []); imageRows.get(r.imageKey).push(r.id);}
  }
  const imageKey = value => {try {const u = new URL(value); return u.protocol === 'https:' && u.hostname === 'i.pinimg.com' && !u.username && !u.password && !u.port ? u.hostname + u.pathname.replace(/^\/(?:originals|\d+x(?:\d+)?(?:_[a-z0-9]+)?)\//i, '/') : null;} catch {return null;}};
  function accept(p, source, time = observedAt) {
    if (!p || !/^\d{5,30}$/.test(String(p.id)) || (p.type && p.type !== 'pin') || (p.privacy && p.privacy !== 'public')) return;
    const entries = Object.entries(p.reaction_counts || {});
    if (!entries.length || entries.length > 30 || entries.some(([k, v]) => !/^\d{1,3}$/.test(k) || !Number.isSafeInteger(v) || v < 0)) return;
    const totalReactions = entries.reduce((sum, [, n]) => sum + n, 0); if (!Number.isSafeInteger(totalReactions)) return;
    const value = p.reaction_counts['1'] || 0;
    const reaction = {status: 'read', value, raw: String(value), metric: 'heart', approximate: false, totalReactions, counts: Object.fromEntries(entries), observedAt: time, source, linkedPinId: String(p.id)};
    for (const id of pinRows.get(String(p.id)) || []) if (!found.has(id)) found.set(id, {pinId: id, reaction});
    const keys = [...(p.imageKeys || []), ...Object.values(p.images || {}).slice(0, 30).map(v => imageKey(v?.url))];
    for (const key of new Set(keys)) for (const id of imageRows.get(key) || []) {if (!matches.has(id)) matches.set(id, new Map()); matches.get(id).set(String(p.id), reaction);}
  }
  for (const [id, r] of Object.entries(window.__pinterestPublicPinCountsV1 || {}).slice(-5000)) accept({id, reaction_counts: r.counts, imageKeys: r.imageKeys}, r.feedSource, r.observedAt || observedAt);
  let visited = 0;
  for (const id of ['__PWS_DATA__', '__PWS_INITIAL_PROPS__']) {
    const text = document.getElementById(id)?.textContent; if (!text || text.length > 20000000) continue;
    let body; try {body = JSON.parse(text);} catch {continue;}
    const stack = [body];
    while (stack.length && visited++ < 120000) {
      const p = stack.pop(); if (!p || typeof p !== 'object') continue;
      if (p.id && (pinRows.has(String(p.id)) || imageRows.size)) accept(p, id);
      for (const [key, value] of Object.entries(p)) if (value && typeof value === 'object' && !/^(client_context|context|users|viewer|session|cookies|auth|csrf|experiments)$/i.test(key)) stack.push(value);
    }
  }
  return {results: rows.map(r => found.get(r.id) || (matches.get(r.id)?.size === 1 ? {pinId: r.id, reaction: [...matches.get(r.id).values()][0]} : {pinId: r.id, reaction: {status: 'unknown', reason: matches.get(r.id)?.size > 1 ? '同图对应多个Pin，未猜测赞数' : '页面已提供的数据中未确认赞数', observedAt}}))};
}
