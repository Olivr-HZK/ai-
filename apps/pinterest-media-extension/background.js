import {collectionURL, pageContext, normalize, mergeRecords, uniqueCount, sameScope, bounds, safeName, report, reactionMinimum, downloadItems, eligibleCount} from './core.js';
import {observeFeed, mergeFeed} from './feed.js';
import {readPinBatch} from './counts-reader.js';
const KEY = 'pinterestStateV1';
let state, chain = Promise.resolve();
const boot = chrome.storage.local.get(KEY).then(async v => {
  state = v[KEY] || {jobs: [], selectedId: null, draft: null};
  let changed = false;
  for (const j of state.jobs) {
    if (j.phase === 'checking') {j.phase = 'checking-paused'; j.reason = '快速读赞已中断，已有结果保留，请继续'; changed = true;}
    if (j.phase === 'collecting' && j.mode === 'fast') {j.phase = 'paused'; j.reason = '批量读取环境已中断，已保存已有数据'; changed = true;}
    if (['qualifying', 'qualified-paused', 'reactions', 'reactions-paused'].includes(j.phase)) {
      j.phase = 'archived'; j.reason = '旧版逐张读赞已移除；已有地址和数字保留，可查看报告、重筛及下载';
      delete j.reactionTabId; changed = true;
    }
  }
  for (const key of ['pendingReactions', 'pendingQualified']) if (state[key]) {delete state[key]; changed = true;}
  if (changed) await chrome.storage.local.set({[KEY]: state});
});
const save = () => chrome.storage.local.set({[KEY]: state});
const selected = () => state.jobs.find(j => j.id === state.selectedId);
const active = () => state.jobs.find(j => ['collecting', 'checking', 'downloading', 'saving'].includes(j.phase));
const jobById = id => { const j = state.jobs.find(j => j.id === id); if (!j) throw new Error('任务不存在'); return j; };
const page = (tabId, action, extra = {}) => chrome.tabs.sendMessage(tabId, {target: 'page', action, ...extra});
const descriptors = rows => rows.map(r => ({id: r.pinId, pinId: r.linkedPinId || (/^\d{5,30}$/.test(r.pinId) ? r.pinId : null), imageKey: r.imageKey}));
const frontierIDs = rows => rows.flatMap(r => [String(r.pinId), r.linkedPinId].filter(Boolean));
const hasOffscreen = async () => (await chrome.runtime.getContexts({contextTypes: ['OFFSCREEN_DOCUMENT'], documentUrls: [chrome.runtime.getURL('offscreen.html')]})).length > 0;
const off = (type, extra = {}) => chrome.runtime.sendMessage({target: 'offscreen', type, ...extra});
async function readPage(tabId) {
  const tab = await chrome.tabs.get(tabId); collectionURL(tab.url);
  await chrome.scripting.executeScript({target: {tabId}, files: ['images.js', 'page.js']});
  const data = await page(tabId, 'scan');
  if (!data?.ok) throw new Error(data?.error || '无法读取图片列表，请刷新插件状态。');
  collectionURL(data.scope.url); return data;
}
async function release(job) {
  await off('release', {id: job.id}).catch(() => {});
  if (await hasOffscreen()) await chrome.offscreen.closeDocument();
}
async function reconcile() {
  const j = active(); if (!j) return;
  if (j.phase === 'collecting' && Date.now() - j.lastSeen > 25000) {
    j.phase = 'paused'; j.token = crypto.randomUUID(); j.reason = '页面采集心跳中断，已保留地址；请回到原页面条件后继续。'; await save();
  } else if (j.phase === 'saving' && j.downloadId != null) {
    const [d] = await chrome.downloads.search({id: j.downloadId});
    if (!d || ['complete', 'interrupted'].includes(d.state)) {
      j.phase = d?.state === 'complete' ? 'complete' : 'download-interrupted';
      j.saveReason = d?.state === 'complete' ? 'ZIP 已保存' : 'Chrome 未完成ZIP保存，请重新打包。';
      await save(); await release(j);
    }
  } else if (j.phase === 'downloading') {
    const owner = await off('owner').catch(() => null);
    if (owner?.id !== j.id) { j.phase = 'download-interrupted'; j.saveReason = '下载环境已中断，请按已存地址重新打包。'; await save(); }
  }
}
async function launch(j, tabId) {
  j.tabId = tabId; j.phase = 'collecting'; j.token = crypto.randomUUID(); j.lastSeen = Date.now(); j.idle = 0; await save();
  try { const r = await page(tabId, 'run', {id: j.id, token: j.token}); if (!r?.ok) throw new Error(r?.error || '页面未响应'); }
  catch (e) { j.phase = 'paused'; j.reason = e.message; await save(); }
}
function summarize() {
  const job = selected();
  return {jobs: state.jobs.map(j => ({id: j.id, name: j.name, phase: j.phase})), selectedId: state.selectedId, job, draft: state.draft, busy: active()?.id || null};
}
async function startDownload(m) {
    await reconcile(); if (active()) throw new Error('请先暂停采集或等待当前下载完成。');
    const source = jobById(m.id);
    if (!await chrome.permissions.contains({origins: ['https://i.pinimg.com/*']})) throw new Error('请通过下载按钮授权 Pinterest 图片站点。');
    const delivered = new Set(source.items.filter(r => r.state === 'success' && !r.duplicateOf).map(r => r.imageKey));
    const rows = structuredClone(source.items).filter(r => !(m.type === 'retry' && source.phase === 'complete' && (r.state === 'success' || delivered.has(r.imageKey))));
    const items = downloadItems(rows, source.reactionMinimum);
    if (!uniqueCount(items)) throw new Error(source.reactionMinimum ? '没有达到最低点赞数的图片；未知数字不通过筛选。' : '没有需要补下载的图片。');
    const j = {...structuredClone(source), id: crypto.randomUUID(), sourceId: source.id, name: safeName(source.name + (m.type === 'retry' ? '_补下载' : '_下载')), phase: 'downloading', createdAt: new Date().toISOString(), items, archiveName: `Pinterest_${safeName(source.name)}_${Date.now()}.zip`};
    delete j.downloadId; delete j.saveReason;
    state.jobs.push(j); state.selectedId = j.id; await save();
    try {
      if (await hasOffscreen()) await chrome.offscreen.closeDocument();
      await chrome.offscreen.createDocument({url: 'offscreen.html', reasons: ['BLOBS'], justification: '将图片流式写入临时磁盘并生成单个ZIP下载。'});
      const r = await off('run', {job: j}); if (!r?.ok) throw new Error(r?.error || '下载环境未响应');
    } catch (e) { j.phase = 'download-interrupted'; j.saveReason = e.message; await save(); await release(j); }
    return summarize();
}
async function consumeDownloadIntent(intentId) {
  const intent = state.pendingDownload;
  if (!intent || (intentId && intent.intentId !== intentId)) return summarize();
  if (Date.now() - intent.createdAt > 300000) { state.pendingDownload = null; await save(); return summarize(); }
  if (!await chrome.permissions.contains({origins: ['https://i.pinimg.com/*']})) return summarize();
  state.pendingDownload = null; await save();
  return startDownload({type: intent.operation, id: intent.sourceId});
}

function launchLookup(job) {
  const id = job.id, token = job.token;
  const snapshot = () => enqueue(async () => {const j = jobById(id); return j.phase === 'checking' && j.token === token ? structuredClone(j) : null;});
  setTimeout(async () => {
    try {
      for (;;) {
        const j = await snapshot(); if (!j) return;
        const rows = j.items.slice(j.lookupIndex || 0, (j.lookupIndex || 0) + 100);
        if (!rows.length) {await enqueue(async () => {const v = jobById(id); if (v.phase === 'checking' && v.token === token) {v.phase = 'ready'; v.reason = '快速读赞与筛选完成'; await save();}}); return;}
        const data = await readPage(j.tabId);
        if (!sameScope(j.scope, data.scope)) throw new Error('原浏览页条件已改变，请恢复后继续');
        const entries = await chrome.scripting.executeScript({target: {tabId: j.tabId}, world: 'MAIN', func: readPinBatch, args: [descriptors(rows), j.scope.url]});
        const result = entries?.[0]?.result;
        if (result?.error || !Array.isArray(result?.results)) throw new Error(result?.error || '接口未返回有效读数');
        await enqueue(async () => {
          const v = jobById(id); if (v.phase !== 'checking' || v.token !== token) return;
          for (let i = 0; i < rows.length; i++) {
            const r = result.results[i];
            if (!r || r.pinId !== rows[i].pinId || r.error) throw new Error(r?.error || '赞数响应身份不符');
            if (!['read', 'unknown'].includes(r.reaction?.status) || (r.reaction.status === 'read' && (!Number.isSafeInteger(r.reaction.value) || r.reaction.value < 0 || r.reaction.metric !== 'heart'))) throw new Error('赞数字段无效');
            v.items[(v.lookupIndex || 0) + i].reaction = r.reaction;
          }
          v.lookupIndex = (v.lookupIndex || 0) + rows.length; await save();
        });
      }
    } catch (e) {await enqueue(async () => {const j = jobById(id); if (j.phase === 'checking' && j.token === token) {j.phase = 'checking-paused'; j.reason = String(e.message).slice(0, 400); await save();}}).catch(() => {});}
  }, 0);
}

async function handle(m, sender) {
  const fromPage = sender.tab != null && !sender.url?.startsWith(chrome.runtime.getURL(''));
  const senderPage = String(sender.url || '').split(/[?#]/)[0];
  const fromOffscreen = senderPage === chrome.runtime.getURL('offscreen.html');
  if (fromPage) {
    if (!['pick', 'tick', 'page-error', 'feed-tick'].includes(m.type)) throw new Error('无效页面消息');
    collectionURL(sender.url);
  } else if (fromOffscreen) {
    if (!['item', 'zip-ready', 'pack-error'].includes(m.type)) throw new Error('无效下载消息');
  } else if (!['popup.html', 'report.html'].some(path => senderPage === chrome.runtime.getURL(path))) throw new Error('无效消息来源');
  if (m.type === 'start-fast') {
    await reconcile(); if (active()) throw new Error('请先暂停或完成正在运行的任务。');
    const data = await readPage(m.tabId);
    const target = bounds(m.max, 100, 10000), maxChecks = bounds(m.maxChecks, 10000, 100000), maxSteps = bounds(m.maxSteps, 1000, 10000), minimum = reactionMinimum(m.minimum);
    if (minimum < 1 || target > maxChecks) throw new Error('请填写正整数点赞门槛，检查预算不得小于目标。');
    let j;
    if (m.resume) {
      j = jobById(m.id);
      if (j.mode !== 'fast' || j.phase !== 'paused' || !sameScope(j.scope, data.scope) || !frontierIDs(data.items).some(id => j.frontier?.includes(id))) throw new Error('请回到原浏览页条件与附近位置后继续批量读取。');
      if (maxChecks <= j.items.length || maxSteps <= j.steps) throw new Error('请先增加已用完的检查或滚动预算。');
      j.maxChecks = Math.max(j.maxChecks, maxChecks); j.maxSteps = Math.max(j.maxSteps, maxSteps); j.tabId = m.tabId;
      j.token = crypto.randomUUID(); j.phase = 'collecting'; j.reason = '继续快速批量采集'; j.lastSeen = Date.now(); j.lastFeedAt = Date.now();
    } else {
      j = {id: crypto.randomUUID(), token: crypto.randomUUID(), name: safeName(m.name || pageContext(data.scope.url).name + '_心形赞筛选'), createdAt: new Date().toISOString(), tabId: m.tabId, scope: data.scope, position: data.position, items: [], mode: 'fast', phase: 'collecting', max: target, qualifiedTarget: target, qualifiedIndex: 0, maxChecks, maxSteps, steps: 0, feedBatches: 0, reactionMinimum: minimum, lastSeen: Date.now(), lastFeedAt: Date.now(), reason: '读取当前浏览页正常加载的批量数据；按心形赞筛选'};
      state.jobs.push(j);
    }
    j.frontier = frontierIDs(data.items); state.selectedId = j.id; await save();
    try {
      const ready = await page(j.tabId, 'fast-run', {id: j.id, token: j.token});
      if (!ready?.ok) throw new Error(ready?.error || '页面未能启动批量读取');
      await chrome.scripting.executeScript({target: {tabId: j.tabId}, world: 'MAIN', func: observeFeed, args: [j.token]});
    } catch (e) {j.phase = 'paused'; j.reason = e.message; await save(); await page(j.tabId, 'stop').catch(() => {});}
    return summarize();
  }
  if (m.type === 'feed-tick') {
    const j = jobById(m.id);
    if (j.mode !== 'fast' || j.phase !== 'collecting' || j.token !== m.token || sender.tab.id !== j.tabId) return {continue: false};
    if (!sameScope(j.scope, m.scope)) {j.phase = 'paused'; j.reason = `页面或筛选已改变：原${JSON.stringify(j.scope.filters)}；当前${JSON.stringify(m.scope.filters)}`.slice(0, 800);}
    else if (m.error) {j.phase = 'paused'; j.reason = String(m.error).slice(0, 300);}
    else {
      const before = j.items.length;
      const known = new Set(j.items.map(r => r.pinId));
      for (const raw of (Array.isArray(m.pageItems) ? m.pageItems : []).slice(0, 2000)) {
        const row = normalize(raw); if (!row || known.has(row.pinId) || j.items.length >= j.maxChecks) continue;
        j.items.push(row); known.add(row.pinId);
      }
      mergeFeed(j, m.items);
      if (eligibleCount(j) < j.qualifiedTarget) {
        const pending = j.items.filter(r => !r.domChecked && r.reaction?.status !== 'read').slice(0, 100);
        if (pending.length) {
          const entries = await chrome.scripting.executeScript({target: {tabId: j.tabId}, world: 'MAIN', func: readPinBatch, args: [descriptors(pending), j.scope.url]});
          const data = entries?.[0]?.result;
          if (data?.error || !Array.isArray(data?.results) || data.results.length !== pending.length) throw new Error(data?.error || '页面赞数读取未能确认');
          for (let i = 0; i < pending.length && eligibleCount(j) < j.qualifiedTarget; i++) {
            const result = data.results[i], row = pending[i];
            if (result.pinId !== row.pinId || !['read', 'unknown'].includes(result.reaction?.status) || (result.reaction.status === 'read' && (!Number.isSafeInteger(result.reaction.value) || result.reaction.value < 0 || result.reaction.metric !== 'heart'))) throw new Error('页面赞数归属不符');
            row.reaction = result.reaction; row.domChecked = true;
          }
        }
      }
      j.items = mergeRecords(j.items, []);
      j.qualifiedIndex = j.items.filter(r => r.domChecked || r.reaction?.status === 'read').length;
      const frontier = (m.frontier || []).filter(v => /^(?:\d{5,30}|img_[a-f0-9]{16})$/.test(String(v))).slice(0, 2000).map(String);
      if (frontier.some(id => !j.frontier?.includes(id))) j.lastVisualAt = Date.now();
      j.lastSeen = Date.now(); j.position = m.position; j.frontier = frontier;
      j.feedBatches += Math.min(100, Math.max(0, Number(m.batches) || 0));
      if (j.items.length > before) j.lastFeedAt = Date.now();
      if (eligibleCount(j) >= j.qualifiedTarget) {j.phase = 'ready'; j.reason = `已凑够${j.qualifiedTarget}张不同图片，心形赞均至少${j.reactionMinimum}`;}
      else if (j.qualifiedIndex >= j.maxChecks || j.steps >= j.maxSteps) {j.phase = 'paused'; j.reason = '达到检查或滚动预算，已有数据已保存';}
      else if (Date.now() - Math.max(j.lastFeedAt, j.lastVisualAt || 0) > 45000) {j.phase = 'paused'; j.reason = '45秒没有新增图片或批量数据，已暂停；不代表列表末尾';}
      else j.steps++;
    }
    await save(); return {continue: j.phase === 'collecting'};
  }
  if (m.type === 'filter-reactions') {
    await reconcile(); if (active()) throw new Error('请先暂停或等待当前任务完成。');
    const source = jobById(m.id), minimum = reactionMinimum(m.minimum);
    if (!source.items?.length) throw new Error('请先采集图片地址。');
    const j = {...structuredClone(source), id: crypto.randomUUID(), sourceId: source.id, name: safeName(source.name + '_筛选' + minimum), phase: 'ready', createdAt: new Date().toISOString(), reactionMinimum: minimum, items: downloadItems(source.items, minimum), reason: minimum ? `按已有点赞筛选：最低${minimum}赞；未确认数字不通过` : '已取消点赞门槛'};
    for (const k of ['downloadId', 'archiveName', 'archiveBytes', 'saveReason', 'reactionTabId', 'reactionPinId']) delete j[k];
    state.jobs.push(j); state.selectedId = j.id; await save(); return summarize();
  }
  if (m.type === 'resume-checking') {
    await reconcile(); if (active()) throw new Error('请先暂停或完成其他任务');
    const j = jobById(m.id); if (j.phase !== 'checking-paused') throw new Error('该任务无需继续读赞');
    const data = await readPage(m.tabId);
    if (!sameScope(j.scope, data.scope)) throw new Error('请先恢复原浏览页条件');
    j.tabId = m.tabId; j.phase = 'checking'; j.token = crypto.randomUUID(); j.reason = '继续快速读赞'; await save(); launchLookup(j); return summarize();
  }
  if (m.type === 'prepare-download') {
    await reconcile(); if (active()) throw new Error('请先暂停采集或等待当前下载完成。');
    jobById(m.id);
    if (!['download', 'retry'].includes(m.operation) || !/^[a-zA-Z0-9-]{1,100}$/.test(m.intentId)) throw new Error('无效下载请求');
    state.pendingDownload = {sourceId: m.id, operation: m.operation, intentId: m.intentId, createdAt: Date.now()}; await save();
    return consumeDownloadIntent(m.intentId);
  }
  if (m.type === 'commit-download-intent') return consumeDownloadIntent(m.intentId);
  if (m.type === 'cancel-download-intent') {
    if (state.pendingDownload?.intentId === m.intentId) { state.pendingDownload = null; await save(); }
    return summarize();
  }
  if (m.type === 'state') { await reconcile(); return summarize(); }
  if (m.type === 'refresh') { await reconcile(); return {...summarize(), page: await readPage(m.tabId)}; }
  if (m.type === 'select') { jobById(m.id); state.selectedId = m.id; await save(); return summarize(); }
  if (m.type === 'pick-mode') {
    const data = await readPage(m.tabId);
    const draft = state.draft && sameScope(state.draft.scope, data.scope) ? state.draft : null;
    return page(m.tabId, 'pick-mode', {ids: draft?.items.map(r => r.pinId) || []});
  }
  if (m.type === 'pick') {
    collectionURL(m.scope.url);
    if (collectionURL(sender.url) !== collectionURL(m.scope.url)) throw new Error('页面来源不符');
    if (!normalize(m.raw)) throw new Error('这张卡片尚无有效的图片地址。');
    if (!state.draft || !sameScope(state.draft.scope, m.scope)) state.draft = {scope: m.scope, items: []};
    const exists = state.draft.items.some(r => r.pinId === String(m.raw.pinId));
    state.draft.items = exists ? mergeRecords(state.draft.items.filter(r => r.pinId !== String(m.raw.pinId)), []) : mergeRecords(state.draft.items, [m.raw]);
    await save(); return {draft: state.draft};
  }
  if (m.type === 'clear-draft') { state.draft = null; await save(); if (m.tabId) await page(m.tabId, 'reset-picks').catch(() => {}); return summarize(); }
  if (m.type === 'start') {
    await reconcile(); if (active()) throw new Error('请先暂停或完成正在运行的任务。');
    if (!['loaded', 'selected', 'scroll'].includes(m.mode)) throw new Error('未知采集范围');
    const data = await readPage(m.tabId), max = bounds(m.max, 100, 10000), maxSteps = bounds(m.maxSteps, 100, 10000);
    let items;
    if (m.mode === 'selected') {
      if (!state.draft || !sameScope(state.draft.scope, data.scope) || !state.draft.items.length) throw new Error('当前页面条件没有已选图片，请先点选。');
      items = structuredClone(state.draft.items);
    } else items = mergeRecords([], data.items, max);
    if (!items.length) throw new Error('尚未读到有效图片，请等图片显示后刷新状态。');
    const name = safeName(m.name || pageContext(data.scope.url).name);
    const minimum = reactionMinimum(m.minimum || 0);
    if (m.mode === 'scroll' && minimum) throw new Error('按赞连续采集请使用批量读取');
    const j = {id: crypto.randomUUID(), name, createdAt: new Date().toISOString(), scope: data.scope, items, phase: 'ready', reason: m.mode === 'selected' ? '手动已选图片' : '当前已加载图片', max, maxSteps, steps: 0, position: data.position, tabId: m.tabId, mode: m.mode, reactionMinimum: minimum};
    state.jobs.push(j); state.selectedId = j.id; await save();
    if (minimum) {j.phase = 'checking'; j.token = crypto.randomUUID(); j.lookupIndex = 0; j.reason = '读取页面已有心形赞并筛选'; await save(); launchLookup(j);}
    else if (m.mode === 'scroll' && uniqueCount(j.items) < max) await launch(j, m.tabId);
    else if (m.mode === 'scroll') { j.reason = '已达到图片数量上限'; await save(); }
    return summarize();
  }
  if (m.type === 'tick' || m.type === 'page-error') {
    const j = jobById(m.id);
    if (j.phase !== 'collecting' || sender.tab.id !== j.tabId || m.token !== j.token) return {continue: false};
    if (m.type === 'page-error') { j.phase = 'paused'; j.reason = String(m.error).slice(0, 400); await save(); return {continue: false}; }
    if (j.mode === 'fast') return {continue: false};
    if (!sameScope(j.scope, m.scope)) { j.phase = 'paused'; j.reason = '页面或筛选已变化，请恢复原条件后继续。'; await save(); return {continue: false}; }
    const count = uniqueCount(j.items); j.items = mergeRecords(j.items, m.items, j.max); j.lastSeen = Date.now(); j.position = m.position;
    j.idle = uniqueCount(j.items) > count ? 0 : (j.idle || 0) + 1;
    if (uniqueCount(j.items) >= j.max) { j.phase = 'ready'; j.reason = '已达到图片数量上限'; }
    else if (j.steps >= j.maxSteps) { j.phase = 'paused'; j.reason = '已达到本任务滚动次数上限，可下载已有图片或新建任务。'; }
    else if (j.idle >= 12) { j.phase = 'paused'; j.reason = '连续约15秒没有新增图片，已暂停；这不代表浏览列表已到末尾。'; }
    else j.steps++;
    await save(); return {continue: j.phase === 'collecting'};
  }
  if (m.type === 'pause') {
    const j = jobById(m.id); if (j.phase === 'checking') {j.phase = 'checking-paused'; j.token = crypto.randomUUID(); j.reason = '手动暂停，已保存地址和赞数'; await save(); return summarize();}
    if (j.phase !== 'collecting') throw new Error('该任务当前不在采集。');
    j.phase = 'paused'; j.reason = '手动暂停，地址已保存'; j.token = crypto.randomUUID(); await save();
    await page(j.tabId, 'stop').catch(() => {}); return summarize();
  }
  if (m.type === 'resume') {
    await reconcile(); const j = jobById(m.id);
    if (j.phase !== 'paused' || j.mode !== 'scroll') throw new Error('只能继续已暂停的滚动采集任务。');
    if (active()) throw new Error('请先暂停或完成正在运行的其他任务。');
    if (j.steps >= j.maxSteps) throw new Error('已达到原滚动次数上限，请下载已有图片或新建任务。');
    const data = await readPage(m.tabId);
    if (!sameScope(j.scope, data.scope)) throw new Error('请先恢复原页面和筛选条件。');
    // Dynamic search ordering has no stable cursor. Require an overlap at the current position.
    const saved = new Set(j.items.map(r => r.pinId));
    if (!frontierIDs(data.items).some(id => saved.has(id))) throw new Error('当前列表与已采记录没有重合，请手动回到原附近位置；不会自动跳页。');
    await launch(j, m.tabId); return summarize();
  }
  if (m.type === 'download' || m.type === 'retry') return startDownload(m);
  if (m.type === 'stop') {
    const j = jobById(m.id); if (!['collecting', 'paused', 'checking', 'checking-paused', 'downloading', 'saving'].includes(j.phase)) throw new Error('该任务当前无需停止。');
    const previous = j.phase; j.phase = 'stopped'; j.reason = '用户停止任务'; j.token = crypto.randomUUID(); await save();
    if (previous === 'collecting') await page(j.tabId, 'stop').catch(() => {});
    if (['downloading', 'saving'].includes(previous)) { if (j.downloadId != null) await chrome.downloads.cancel(j.downloadId).catch(() => {}); await release(j); }
    return summarize();
  }
  if (['item', 'zip-ready', 'pack-error'].includes(m.type)) {
    const j = jobById(m.id); if (j.phase !== 'downloading') return {accepted: false};
    if (m.type === 'item') {
      const item = j.items.find(r => r.pinId === m.pinId && !r.duplicateOf); if (!item) throw new Error('下载图片身份不符');
      Object.assign(item, m.result); await save(); return {accepted: true};
    }
    if (m.type === 'pack-error') { j.phase = 'download-interrupted'; j.saveReason = String(m.error).slice(0, 500); await save(); return {accepted: true}; }
    if (!String(m.url).startsWith(`blob:${chrome.runtime.getURL('')}`)) throw new Error('无效ZIP地址');
    let downloadId;
    try {
      downloadId = await chrome.downloads.download({url: m.url, filename: j.archiveName, conflictAction: 'uniquify', saveAs: false});
      j.downloadId = downloadId; j.phase = 'saving'; j.archiveBytes = m.bytes; await save();
    } catch (e) { if (downloadId != null) await chrome.downloads.cancel(downloadId).catch(() => {}); throw e; }
    return {accepted: true};
  }
  if (m.type === 'report') return {text: report(jobById(m.id))};
  throw new Error('未知操作');
}
function enqueue(fn) {
  const next = chain.then(async () => { await boot; const before = structuredClone(state); try { return await fn(); } catch (e) { state = before; throw e; } });
  chain = next.catch(() => {}); return next;
}
chrome.runtime.onMessage.addListener((m, sender, respond) => {
  if (sender.id !== chrome.runtime.id || m.target !== 'background') return;
  enqueue(() => handle(m, sender)).then(result => respond({ok: true, ...result}), e => respond({ok: false, error: e.message})); return true;
});
chrome.downloads.onChanged.addListener(delta => {
  if (!delta.state || !['complete', 'interrupted'].includes(delta.state.current)) return;
  void enqueue(async () => { const j = state.jobs.find(j => j.downloadId === delta.id && j.phase === 'saving'); if (j) { j.phase = delta.state.current === 'complete' ? 'complete' : 'download-interrupted'; j.saveReason = j.phase === 'complete' ? 'ZIP 已保存' : 'Chrome 下载中断，可重新打包'; await save(); await release(j); } }).catch(() => {});
});

chrome.permissions.onAdded.addListener(permissions => {
  // Download intent survives the toolbar popup closing during a permission prompt.
  if (permissions.origins?.includes('https://i.pinimg.com/*')) void enqueue(() => consumeDownloadIntent()).catch(() => {});
});
