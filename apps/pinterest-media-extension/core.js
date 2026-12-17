export function searchURL(value) {
  const u = new URL(value);
  if (u.protocol !== 'https:' || !['www.pinterest.com', 'pinterest.com'].includes(u.hostname) || u.port || u.username || u.password || u.pathname !== '/search/pins/' || !u.searchParams.get('q')?.trim()) throw new Error('请打开 pinterest.com 的图片搜索结果页。');
  u.hostname = 'www.pinterest.com'; u.hash = ''; u.searchParams.sort(); return u.href;
}
export function pageContext(value) {
  const u = new URL(value);
  if (u.protocol !== 'https:' || !['www.pinterest.com', 'pinterest.com'].includes(u.hostname) || u.port || u.username || u.password) throw new Error('请打开有图片的 Pinterest 页面。');
  if (u.pathname === '/search/pins/' && u.searchParams.get('q')?.trim()) {
    const url = searchURL(value), q = u.searchParams.get('q').trim();
    return {url, kind: 'search', feed: 'search-feed', label: `搜索：${q}`, name: q};
  }
  u.hostname = 'www.pinterest.com'; u.hash = ''; u.searchParams.sort();
  if (u.pathname === '/') return {url: u.href, kind: 'home', feed: 'homefeed-feed', label: '首页推荐流', name: 'Pinterest首页推荐'};
  let path; try {path = decodeURIComponent(u.pathname);} catch {path = u.pathname;}
  const name = path.replace(/^\/+|\/+$/g, '') || 'Pinterest';
  return {url: u.href, kind: 'page', feed: 'page-images', label: `Pinterest页面：${name}`, name};
}
export const collectionURL = value => pageContext(value).url;
export function imageURL(value) {
  try {
    const u = new URL(value);
    if (u.protocol !== 'https:' || u.hostname !== 'i.pinimg.com' || u.port || u.username || u.password || !/\.(?:jpe?g|png|webp|gif|avif)$/i.test(u.pathname)) return null;
    u.hash = ''; return u.href;
  } catch { return null; }
}
export function candidates(raw) {
  const values = String(raw.srcset || '').split(',').map(part => {
    const [url, descriptor = '0'] = part.trim().split(/\s+/);
    return {url: imageURL(url), rank: parseFloat(descriptor) || 0};
  });
  for (const url of [raw.src, raw.currentSrc]) values.push({url: imageURL(url), rank: 0});
  const rank = v => v.url?.includes('/originals/') ? 1e9 : Number(new URL(v.url).pathname.match(/^\/(\d+)x/)?.[1]) || v.rank;
  return [...new Map(values.filter(v => v.url).sort((a, b) => rank(b) - rank(a)).map(v => [v.url, v.url])).values()].slice(0, 6);
}
export function imageKey(url) {
  const u = new URL(url);
  // Only the observed Pinterest size directories are interchangeable. Unknown paths stay distinct.
  return u.hostname + u.pathname.replace(/^\/(?:originals|\d+x(?:\d+)?(?:_[a-z0-9]+)?)\//i, '/');
}
export function imageId(key) {
  let hash = 14695981039346656037n;
  for (let i = 0; i < key.length; i++) hash = BigInt.asUintN(64, (hash ^ BigInt(key.charCodeAt(i))) * 1099511628211n);
  return 'img_' + hash.toString(16).padStart(16, '0');
}
export function normalize(raw) {
  const urls = candidates(raw); if (!urls.length) return null;
  const key = imageKey(urls[0]);
  if (raw.imageOnly === true) {
    try {
      const href = collectionURL(new URL(raw.href, 'https://www.pinterest.com').href);
      const sourcePage = collectionURL(raw.sourcePage || href), pinId = imageId(key);
      if (raw.pinId != null && raw.pinId !== pinId) return null;
      const linkedPinId = /^\d{5,30}$/.test(String(raw.linkedPinId)) ? String(raw.linkedPinId) : null;
      if (linkedPinId && new URL(href).pathname !== `/pin/${linkedPinId}/`) return null;
      const clean = s => String(s || '').replace(/[\u0000-\u001f]/g, ' ').slice(0, 600);
      return {pinId, imageOnly: true, linkedPinId, href, sourcePage, title: clean(raw.title), alt: clean(raw.alt), candidates: urls, imageKey: key, state: 'pending'};
    } catch {return null;}
  }
  if (!/^\d{5,30}$/.test(String(raw.pinId))) return null;
  let href; try { href = new URL(raw.href, 'https://www.pinterest.com'); } catch { return null; }
  if (href.protocol !== 'https:' || !['www.pinterest.com', 'pinterest.com'].includes(href.hostname) || href.pathname !== `/pin/${raw.pinId}/` || href.port || href.username || href.password) return null;
  const clean = s => String(s || '').replace(/[\u0000-\u001f]/g, ' ').slice(0, 600);
  return {pinId: String(raw.pinId), href: `https://www.pinterest.com/pin/${raw.pinId}/`, title: clean(raw.title), alt: clean(raw.alt), candidates: urls, imageKey: imageKey(urls[0]), state: 'pending'};
}
export function mergeRecords(existing, incoming, limit = 10000) {
  const rows = structuredClone(existing), pins = new Map(rows.map(r => [r.pinId, r]));
  const keys = new Set(rows.map(r => r.imageKey));
  let count = keys.size;
  for (const raw of incoming.slice(0, 2000)) {
    const item = normalize(raw); if (!item) continue;
    const prior = pins.get(item.pinId);
    if (prior) {
      if (prior.imageOnly && prior.imageKey !== item.imageKey) throw new Error('图片编号冲突，已暂停以防合并不同图片');
      // Re-observation can improve candidate quality without erasing saved results.
      prior.candidates = candidates({srcset: [...prior.candidates, ...item.candidates].map(u => u + ' 1x').join(',')});
      continue;
    }
    if (count >= limit) break;
    pins.set(item.pinId, item); rows.push(item);
    if (!keys.has(item.imageKey)) { keys.add(item.imageKey); count++; }
  }
  const media = new Map();
  for (const r of rows) {
    r.imageKey = imageKey(r.candidates[0]); delete r.duplicateOf;
    if (media.has(r.imageKey)) r.duplicateOf = media.get(r.imageKey); else media.set(r.imageKey, r.pinId);
  }
  return rows;
}
export const uniqueCount = rows => rows.filter(r => !r.duplicateOf && r.state !== 'excluded').length;
export function reactionMinimum(value = 0) {
  const n = Number(value);
  if (!Number.isSafeInteger(n) || n < 0) throw new Error('最低点赞数请输入大于或等于0的整数。');
  return n;
}
export function reactionDecision(item, minimum = 0) {
  minimum = reactionMinimum(minimum);
  if (!minimum) return {eligible: true, reason: '未设置点赞门槛'};
  const r = item.reaction;
  if (r?.status !== 'read' || !Number.isSafeInteger(r.value) || r.value < 0) return {eligible: false, reason: `未确认点赞数，未通过最低${minimum}赞`};
  return {eligible: r.value >= minimum, reason: `${r.approximate ? '网页约数换算值' : '点赞数'}${r.value}${r.value >= minimum ? ' ≥ ' : ' < '}${minimum}`};
}
export const eligibleCount = job => new Set((job.items || []).filter(r => reactionDecision(r, job.reactionMinimum).eligible).map(r => r.imageKey || r.pinId)).size;
export function downloadItems(rows, minimum = 0) {
  const items = structuredClone(rows), media = new Map();
  for (const r of items) {
    const decision = reactionDecision(r, minimum);
    for (const k of ['filename', 'bytes', 'width', 'height', 'actualUrl', 'error', 'fallback', 'duplicateOf', 'filterReason']) delete r[k];
    r.state = decision.eligible ? 'pending' : 'excluded';
    if (!decision.eligible) {r.filterReason = decision.reason; continue;}
    const key = r.imageKey || imageKey(r.candidates[0]);
    if (media.has(key)) r.duplicateOf = media.get(key); else media.set(key, r.pinId);
  }
  return items;
}
export function sameScope(a, b) {
  const one = pageContext(a.url), two = pageContext(b.url);
  return one.url === two.url && (a.feed || one.feed) === (b.feed || two.feed) && JSON.stringify(a.filters) === JSON.stringify(b.filters);
}
export function bounds(value, fallback, max) { const n = Number(value ?? fallback); if (!Number.isInteger(n) || n < 1 || n > max) throw new Error(`请输入 1–${max} 的整数。`); return n; }
export function imageExtension(bytes) {
  const text = new TextDecoder('latin1').decode(bytes);
  if (bytes[0] === 255 && bytes[1] === 216 && bytes[2] === 255) return 'jpg';
  if (bytes.slice(0, 8).join(',') === '137,80,78,71,13,10,26,10') return 'png';
  if (/^GIF8[79]a/.test(text)) return 'gif';
  if (text.startsWith('RIFF') && text.slice(8, 12) === 'WEBP') return 'webp';
  if (text.slice(4, 8) === 'ftyp' && /avif|avis/.test(text.slice(8, 32))) return 'avif';
  throw new Error('响应不是支持的图片文件。');
}
export function safeName(value) { return String(value || 'Pinterest').replace(/[\\/:*?"<>|\u0000-\u001f]/g, '_').replace(/^\.+|[. ]+$/g, '').slice(0, 70) || 'Pinterest'; }
const cell = v => String(v ?? '').replace(/\|/g, '\\|').replace(/[\r\n]/g, ' ');
export function report(job) {
  const rows = job.items || [], success = rows.filter(r => r.state === 'success' && !r.duplicateOf).length;
  return `# Pinterest 图片采集报告\n\n任务：${cell(job.name)}\n\n任务ID：${job.id}\n\n关联原任务：${job.sourceId || '无'}\n\n来源：${job.scope.url}\n\n来源页面：${cell(pageContext(job.scope.url).label)}\n\n创建时间：${job.createdAt}\n\n结束/暂停原因：${cell(job.reason || job.phase)}\n\n${job.qualifiedTarget ? `目标：${job.qualifiedTarget}张不同达标图片；已检查${job.qualifiedIndex || 0}/${job.maxChecks}条，已滚动${job.steps}/${job.maxSteps}次。\n\n` : ''}最低点赞门槛：${job.reactionMinimum || 0}（0表示不限；开启门槛时，未确认数字不通过；缩略数按显示值换算比较，非精确值）。\n\nPin ${rows.length} 条，符合下载条件去重后 ${eligibleCount(job)} 张，本次成功 ${success} 张。\n\n本报告记录采集时网页公开呈现的图片地址。不是完整浏览列表；未进行男性主体、排除真人或风格审核。原图不可用时按网页已有地址降级，不构造或猜测原图地址。视频仅可能收录其图片封面，不下载视频。${rows.some(r => r.reaction?.metric === 'heart') ? '本任务按页面数据 reaction_counts[1] 心形赞筛选，非收藏数；总回应数另列。' : '点赞列为详情页心形的“回应”（Reactions），不是收藏数；'}保留网页显示值与采集时间，缩略数为约数，未显示或未读取不记0。ZIP保存状态请以插件和Chrome下载列表为准。\n\n|Pin ID / 图片编号|标题/说明|来源|结果|文件|尺寸|字节|清晰度/失败原因|点赞／回应数|点赞读取状态|点赞采集时间|点赞筛选|心形赞|总回应|读赞来源|来源页面|关联Pin|\n|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n` + rows.map(r => `|${r.pinId}|${cell(r.title || r.alt)}|${r.href}|${r.duplicateOf ? '重复，参见 ' + r.duplicateOf : cell(r.state)}|${cell(r.filename)}|${r.width && r.height ? r.width + '×' + r.height : ''}|${r.bytes || ''}|${cell(r.filterReason || r.error || (r.actualUrl ? (r.actualUrl.includes('/originals/') ? '网页提供的原图地址' : '网页提供的尺寸版本') + (r.fallback ? '；已降级' : '') : ''))}|${r.reaction?.status === 'read' ? cell(r.reaction.raw) + (r.reaction.approximate ? '（约数）' : '') : '未知'}|${cell(r.reaction?.status === 'read' ? '已读取' : r.reaction?.reason || '未读取')}|${cell(r.reaction?.observedAt)}|${cell(reactionDecision(r, job.reactionMinimum).reason)}|${r.reaction?.metric === 'heart' ? r.reaction.value : ''}|${r.reaction?.totalReactions ?? ''}|${r.reaction?.metric === 'heart' ? cell(r.reaction.source) : ''}|${cell(r.sourcePage || job.scope.url)}|${r.linkedPinId || r.reaction?.linkedPinId ? 'https://www.pinterest.com/pin/' + (r.linkedPinId || r.reaction.linkedPinId) + '/' : ''}|`).join('\n') + '\n';
}
