import {collectionURL, pageContext, sameScope, uniqueCount, eligibleCount} from './core.js';
const $ = id => document.getElementById(id), call = async m => { const r = await chrome.runtime.sendMessage({target: 'background', ...m}); if (!r?.ok) throw new Error(r?.error || '后台未响应'); return r; };
const labels = {archived: '旧任务已归档', checking: '正在读取赞数并筛选', 'checking-paused': '读赞已暂停', ready: '采集就绪', collecting: '正在自动采集', paused: '采集已暂停', downloading: '正在下载并打包', saving: '等待 Chrome 保存 ZIP', complete: 'ZIP 已保存', 'download-interrupted': '下载或保存中断', stopped: '任务已停止'};
let view = {}, page = null, tabId = null, locked = false, refreshing = false;
const prefs = ['name', 'mode', 'max', 'maxSteps', 'minReactions', 'maxChecks'];
const mode = () => $('mode').querySelector('input:checked')?.value || 'scroll';
const setMode = value => {for (const input of $('mode').querySelectorAll('input')) input.checked = input.value === value;};
const formValue = id => id === 'mode' ? mode() : $(id).value;
function render() {
  const jobs = $('jobs'); jobs.replaceChildren();
  for (const j of [...(view.jobs || [])].reverse()) { const option = document.createElement('option'); option.value = j.id; option.textContent = `${j.name} · ${labels[j.phase] || j.phase}`; jobs.append(option); }
  if (view.selectedId) jobs.value = view.selectedId;
  const j = view.job, items = j?.items || [], unique = uniqueCount(items), success = items.filter(r => !r.duplicateOf && r.state === 'success').length, failed = items.filter(r => !r.duplicateOf && r.state === 'failed').length;
  $('jobState').textContent = j ? `${labels[j.phase] || j.phase}：${j.saveReason || j.reason || ''}` : '暂无任务';
  $('counts').textContent = j ? `图片记录 ${items.length} 条 · ${j.mode === 'fast' ? '达标去重 ' + eligibleCount(j) + ' 张 · 批次 ' + (j.feedBatches || 0) : '去重后 ' + unique + ' 张'} · 本次成功 ${success} · 失败 ${failed} · 已滚动 ${j.steps || 0}/${j.maxSteps || 0} 次` : '';
  const read = items.filter(r => r.reaction?.status === 'read').length, unknown = items.filter(r => r.reaction?.status === 'unknown').length;
  $('filterReactions').disabled = locked || !items.length || !!view.busy;
  const eligible = j ? eligibleCount(j) : 0;
  $('reactionCounts').textContent = j ? `赞数：已读 ${read} · 未知 ${unknown} · 待读 ${items.length - read - unknown}；${j.reactionMinimum ? `最低${j.reactionMinimum}赞，符合门槛去重后${eligible}张` : '当前任务未设置点赞门槛'}` : '';
  if (j?.qualifiedTarget) $('reactionCounts').textContent += `；已检查${j.qualifiedIndex || 0}/${j.maxChecks}条，达标不同图片${eligible}/${j.qualifiedTarget}张`;
  const goalProgress = j?.qualifiedTarget && ['collecting', 'paused', 'ready'].includes(j.phase);
  $('progress').max = Math.max(1, goalProgress ? j.qualifiedTarget : unique); $('progress').value = goalProgress ? eligible : success + failed;
  const automatic = mode() === 'scroll', filtering = Number($('minReactions').value) > 0;
  $('maxLabel').textContent = automatic && filtering ? '目标达标图片' : '最多图片';
  $('checksField').hidden = !(automatic && filtering);
  $('modeHint').textContent = automatic ? (filtering ? '自动连续读取批量赞数，低赞、未知与重复图片不占目标。凑够达标数量即停止；预算或异常时暂停。保持原浏览页显示。只采图可将最低点赞数设为0；未知赞数不通过门槛。' : '从当前位置自动连续采图，达到数量即停止；0赞门槛表示不限。') : '只处理当前已加载或手动选定的图片，自动读取赞数并筛选；不会继续滚动补足数量。最低点赞为0时直接采图。';
  $('start').textContent = '开始采集';
  let draft = null; try { draft = page && view.draft && sameScope(view.draft.scope, page.scope) ? view.draft : null; } catch { /* Current page is unavailable. */ }
  $('draftState').textContent = `当前页面已选 ${draft?.items.length || 0} 条`;
  $('start').disabled = locked || !page || !!view.busy;
  $('pick').disabled = locked || !page || !!view.busy;
  $('clear').disabled = locked || !view.draft;
  $('pause').disabled = locked || !['collecting', 'checking'].includes(j?.phase);
  $('resume').disabled = locked || !page || !!view.busy || !(j?.phase === 'checking-paused' || (j?.phase === 'paused' && ['scroll', 'fast'].includes(j?.mode)));
  $('resume').textContent = '继续采集';
  $('download').disabled = locked || !j || !eligible || !!view.busy;
  $('retry').disabled = locked || !j || !!view.busy || !['complete', 'download-interrupted', 'stopped'].includes(j?.phase);
  $('report').disabled = locked || !j;
  $('stop').disabled = locked || !['collecting', 'paused', 'checking', 'checking-paused', 'downloading', 'saving'].includes(j?.phase);
  $('refresh').disabled = refreshing;
}
async function refresh() {
  if (refreshing) return; refreshing = true; $('refresh').disabled = true; page = null;
  try {
    const bound = new URL(location.href).searchParams.get('sourceTabId');
    const tab = bound && /^\d+$/.test(bound) ? await chrome.tabs.get(Number(bound)) : (await chrome.tabs.query({active: true, currentWindow: true}))[0]; tabId = tab?.id;
    view = await call({type: 'state'});
    try {
      collectionURL(tab?.url); const result = await call({type: 'refresh', tabId}); view = result; page = result.page;
      $('pageState').textContent = `当前页面：${pageContext(page.scope.url).label} · 本次读到 ${page.items.length} 张图片${page.scope.filters.length ? ' · 选中条件：' + page.scope.filters.join(' / ') : ''}${page.items.some(r => r.imageOnly && !r.linkedPinId) ? ' · 含无Pin链接图片，可采图；赞数需能确认' : ''}`;
    } catch (e) { $('pageState').textContent = e.message; }
  } catch (e) { $('error').textContent = e.message; }
  finally { refreshing = false; render(); }
}
async function act(fn) {
  if (locked) return; locked = true; $('error').textContent = ''; render();
  try { const result = await fn(); if (result?.jobs) view = result; }
  catch (e) { $('error').textContent = e.message; }
  finally { locked = false; render(); }
}
$('panel').hidden = new URL(location.href).searchParams.has('sourceTabId');
$('panel').onclick = () => act(async () => {
  if (!page || !tabId) throw new Error('请先在 Pinterest 页面刷新状态。');
  await chrome.windows.create({url: chrome.runtime.getURL('popup.html') + '?sourceTabId=' + tabId, type: 'popup', width: 480, height: 860});
  window.close();
});
$('refresh').onclick = () => { $('error').textContent = ''; void refresh(); };
$('jobs').onchange = () => { const id = $('jobs').value; void act(() => call({type: 'select', id})); };
$('pick').onclick = () => act(async () => { await call({type: 'pick-mode', tabId}); window.close(); });
$('clear').onclick = () => act(() => call({type: 'clear-draft', tabId}));
$('start').onclick = () => {
  if (mode() === 'scroll' && Number($('minReactions').value) > 0) return void act(() => call({type: 'start-fast', tabId, name: $('name').value, max: Number($('max').value), maxSteps: Number($('maxSteps').value), maxChecks: Number($('maxChecks').value), minimum: Number($('minReactions').value)}));
  void act(() => call({type: 'start', tabId, mode: mode(), name: $('name').value, max: Number($('max').value), maxSteps: Number($('maxSteps').value), minimum: Number($('minReactions').value)}));
};
$('pause').onclick = () => act(() => call({type: 'pause', id: view.selectedId}));
$('resume').onclick = () => view.job?.mode === 'fast' ? act(() => call({type: 'start-fast', resume: true, id: view.selectedId, tabId, max: view.job.qualifiedTarget, minimum: view.job.reactionMinimum, maxSteps: Number($('maxSteps').value), maxChecks: Number($('maxChecks').value)})) : act(() => call({type: view.job?.phase === 'checking-paused' ? 'resume-checking' : 'resume', id: view.selectedId, tabId}));
$('stop').onclick = () => act(() => call({type: 'stop', id: view.selectedId}));
for (const type of ['download', 'retry']) $(type).onclick = () => {
  const intentId = crypto.randomUUID();
  // Dispatch the durable intent before opening Chrome's prompt. onAdded handles popup closure.
  const prepared = call({type: 'prepare-download', operation: type, id: view.selectedId, intentId});
  const permission = chrome.permissions.request({origins: ['https://i.pinimg.com/*']});
  void act(async () => {
    await prepared;
    if (!await permission) { await call({type: 'cancel-download-intent', intentId}); throw new Error('未授权图片站点，已保存地址仍保留。'); }
    return call({type: 'commit-download-intent', intentId});
  });
};
$('filterReactions').onclick = () => act(() => call({type: 'filter-reactions', id: view.selectedId, minimum: Number($('minReactions').value)}));
$('report').onclick = () => act(async () => { await chrome.tabs.create({url: chrome.runtime.getURL('report.html') + '?id=' + encodeURIComponent(view.selectedId)}); });
for (const id of prefs) $(id).addEventListener('change', () => { void chrome.storage.local.set({pinterestForm: Object.fromEntries(prefs.map(id => [id, formValue(id)]))}); render(); });
const stored = await chrome.storage.local.get(['pinterestForm']);
for (const [id, value] of Object.entries(stored.pinterestForm || {})) if (prefs.includes(id)) {if (id === 'mode') setMode(['loaded', 'selected', 'scroll'].includes(value) ? value : 'scroll'); else $(id).value = value;}

await chrome.storage.local.set({pinterestForm: Object.fromEntries(prefs.map(id => [id, formValue(id)]))});
await refresh();
setInterval(async () => { if (locked || refreshing) return; try { view = await call({type: 'state'}); render(); } catch (e) { $('error').textContent = e.message; } }, 1800);
