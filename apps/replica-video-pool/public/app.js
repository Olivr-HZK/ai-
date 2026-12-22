'use strict';

const el = (id) => document.getElementById(id);
const languages = ['英语', '日语', '德语', '法语', '韩语', '西班牙语', '葡萄牙语', '意大利语', '土耳其语', '俄语', '印尼语', '阿拉伯语', '中文'];
const storageKey = 'replica-video-pool-drafts-v1';
const actions = [['logo', '换 Logo'], ['translation', '换 Logo 并翻译']];
let drafts = [];
let draftDb;
const edits = new Map();
let feedState = {date: '', total: 0, items: [], dates: [], products: [], facets: {}};
let filters = {advertiser: '', language: '', style: ''};
let history = {id: '', pending: false, entries: [], error: false};
let historyVersion = 0;
let session = {preview: true, can_submit: false};
let submitting = false;
let filterTimer;
let active = -1;
let loading = false;
let requestVersion = 0;
let toastTimer;
let framePending = false;

function node(tag, className, content) {
  const element = document.createElement(tag);
  if (className) element.className = className;
  if (content != null) element.textContent = content;
  return element;
}

function readLegacyDrafts() {
  try {
    const items = JSON.parse(localStorage.getItem(storageKey) || '[]');
    return Array.isArray(items) ? items.filter((item) => item?.source?.id && Array.isArray(item.variants)) : [];
  } catch {
    return [];
  }
}

function openDrafts() {
  if (draftDb) return draftDb;
  draftDb = new Promise((resolve, reject) => {
    const request = indexedDB.open('replica-video-pool', 1);
    request.onupgradeneeded = () => {
      const store = request.result.createObjectStore('drafts', {keyPath: 'source.id'});
      for (const item of readLegacyDrafts()) store.put(item);
    };
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
    request.onblocked = () => reject(new Error('请关闭旧版预览标签页后重试'));
  });
  return draftDb;
}

async function draftOperation(mode, operation) {
  const db = await openDrafts();
  return new Promise((resolve, reject) => {
    const tx = db.transaction('drafts', mode);
    const request = operation(tx.objectStore('drafts'));
    tx.oncomplete = () => resolve(request.result);
    tx.onabort = () => reject(tx.error);
    tx.onerror = () => reject(tx.error);
  });
}

function toast(text) {
  clearTimeout(toastTimer);
  el('toast').textContent = text;
  el('toast').hidden = false;
  toastTimer = setTimeout(() => { el('toast').hidden = true; }, 2400);
}

function blank() {
  return {product: '', action: 'logo', languages: []};
}

const wantsTranslation = (row) => row.action === 'translation';
const visibleVariants = (items) => items.filter((row) => actions.some(([id]) => id === row.action));
const visibleDrafts = () => drafts.filter((draft) => visibleVariants(draft.variants).length);

function clip() {
  return feedState.items[active];
}

function configurations() {
  const item = clip();
  if (!item) return [];
  if (!edits.has(item.id)) {
    const saved = drafts.find((draft) => draft.source.id === item.id);
    const variants = saved ? visibleVariants(saved.variants) : [];
    edits.set(item.id, variants.length ? structuredClone(variants) : [blank()]);
  }
  return edits.get(item.id);
}

function productName(id) {
  return feedState.products.find((product) => product.id === id)?.name || id;
}

function outputPairs(rows) {
  return rows.filter((row) => row.product).flatMap((row) =>
    wantsTranslation(row) ? row.languages.map((language) => ({product: row.product, action: row.action, language}))
      : [{product: row.product, action: row.action, language: ''}]);
}

function outputLabel(pair) {
  return productName(pair.product) + ' · ' + (pair.language || '换 Logo');
}

function explicitOutputs(rows) {
  return outputPairs(rows).map(outputLabel);
}

function duplicate(pair) {
  return history.entries.find((entry) => entry.product === pair.product
    && (pair.action === 'logo' ? entry.logo_used
      : entry.action === 'translation' && entry.languages.includes(pair.language)));
}

function valid(rows) {
  return rows.length > 0 && rows.every((row) => row.product && (!wantsTranslation(row) || row.languages.length))
    && new Set(rows.map((row) => row.product)).size === rows.length;
}

function planKey(rows) {
  return JSON.stringify(outputPairs(rows).map((pair) => [pair.product, pair.action, pair.language].join(':')).sort());
}

function draftMatches(rows) {
  const saved = drafts.find((draft) => draft.source.id === clip()?.id);
  return Boolean(saved && planKey(visibleVariants(saved.variants)) === planKey(rows));
}

function canSave(rows) {
  return Boolean(clip() && history.id === clip().id && !history.pending && !history.error && valid(rows)
    && !outputPairs(rows).some(duplicate) && !draftMatches(rows));
}

function renderOutputs() {
  const variants = configurations();
  const pairs = outputPairs(variants);
  const repeated = pairs.filter(duplicate);
  el('output-count').textContent = pairs.length ? (pairs.length - repeated.length) + ' 个新版本' : '';
  el('outputs').replaceChildren(...(pairs.length ? pairs.map((pair) => {
    const known = duplicate(pair);
    return node('span', known ? 'output-chip duplicate-chip' : 'output-chip',
      outputLabel(pair) + (known ? ' · 已有记录' : ''));
  }) : [node('span', '', '选择产品和操作后显示结果')]));
  const message = history.pending ? '正在核对本地复刻记录…' : history.error ? '记录读取失败，请刷新后再保存'
    : repeated.length ? '已有记录的版本不能重复加入；请在「成品与记录」中查看'
    : draftMatches(variants) ? '这组配置已保存在本机草稿'
    : session.intake_trial ? '试提交只登记到飞书需求池，本轮不启动 Replica'
    : session.intake_only ? '提交后写入飞书需求池，暂未开启自动领取'
    : '草稿保存在当前浏览器，不触发生产';
  el('editor-note').textContent = message;
  el('save-draft').disabled = !canSave(variants);
  el('submit-request').hidden = !session.can_submit;
  el('submit-request').disabled = submitting || !clip() || history.pending || history.error
    || !valid(variants) || pairs.some(duplicate);
}

function selectOptions(labelText, values, value, onChange) {
  const label = node('label', '', labelText);
  const select = node('select');
  select.setAttribute('aria-label', labelText);
  for (const [id, name, disabled] of values) {
    const option = node('option', '', name);
    option.value = id;
    option.disabled = Boolean(disabled);
    select.append(option);
  }
  select.value = value;
  select.addEventListener('change', () => onChange(select.value));
  label.append(select);
  return label;
}

function renderEditor() {
  const item = clip();
  el('editor-material').textContent = item?.name || '请先选择一条视频';
  const rows = configurations();
  const configs = rows.map((row, index) => {
    const section = node('div', 'config');
    const top = node('div', 'config-top');
    const products = feedState.products.map((product) => [
      product.id, product.name, rows.some((other, i) => i !== index && other.product === product.id),
    ]);
    const product = selectOptions('产品', [['', '请选择产品'], ...products], row.product, (value) => {
      row.product = value;
      renderOutputs();
      const selects = [...el('configurations').querySelectorAll('[aria-label="产品"]')];
      selects.forEach((select, i) => {
        for (const option of select.options) {
          option.disabled = Boolean(option.value && rows.some((other, j) => j !== i && other.product === option.value));
        }
      });
    });
    product.className = 'product-label';
    top.append(product);
    if (rows.length > 1) {
      const remove = node('button', 'remove', '×');
      remove.type = 'button';
      remove.setAttribute('aria-label', `移除第 ${index + 1} 个产品配置`);
      remove.addEventListener('click', () => { rows.splice(index, 1); renderEditor(); });
      top.append(remove);
    }
    section.append(top, selectOptions('操作', actions,
      row.action, (value) => {
        row.action = value;
        if (!wantsTranslation(row)) row.languages = [];
        renderEditor();
        el('configurations').querySelectorAll('[aria-label="操作"]')[index]?.focus();
      }));
    if (wantsTranslation(row)) {
      const title = node('label', '', '目标语言');
      const list = node('div', 'language-options');
      list.setAttribute('role', 'group');
      list.setAttribute('aria-label', '目标语言');
      for (const language of languages) {
        const button = node('button', 'language-choice', language);
        button.type = 'button';
        button.setAttribute('aria-pressed', String(row.languages.includes(language)));
        button.onclick = () => {
          if (row.languages.includes(language)) row.languages = row.languages.filter((value) => value !== language);
          else row.languages.push(language);
          button.setAttribute('aria-pressed', String(row.languages.includes(language)));
          renderOutputs();
        };
        list.append(button);
      }
      section.append(title, list);
    }
    return section;
  });
  el('configurations').replaceChildren(...configs);
  el('add-product').disabled = !item || rows.length >= feedState.products.length;
  el('open-editor').disabled = !item;
  el('open-history').disabled = !item;
  renderOutputs();
}

function switchEditorTab(showHistory) {
  el('tab-config').setAttribute('aria-pressed', String(!showHistory));
  el('tab-history').setAttribute('aria-pressed', String(showHistory));
  el('editor').querySelector('.editor-body').hidden = showHistory;
  el('editor').querySelector('.editor-footer').hidden = showHistory;
  el('history-panel').hidden = !showHistory;
}

function playResult(file, entry) {
  el('feed').children[active]?.querySelector('video')?.pause();
  el('result-title').textContent = productName(entry.product) + ' · ' + (file.language || '换 Logo 成品');
  const video = el('result-video');
  video.src = file.video;
  el('result-dialog').showModal();
  video.play().catch(() => {});
}

function renderHistory() {
  const wrapper = el('history-panel');
  const count = history.entries.length;
  el('history-count').textContent = count;
  el('open-history').textContent = count ? '记录 ' + count : '记录';
  if (!clip() || history.pending || history.error || !count) {
    wrapper.replaceChildren(node('p', 'history-empty', history.pending ? '正在核对本地复刻记录…'
      : history.error ? '无法读取本地复刻记录，请刷新后重试。'
      : clip() ? '本地暂无这条素材的复刻记录。' : '请先选择一条素材。'));
    return;
  }
  wrapper.replaceChildren(...history.entries.map((entry) => {
    const article = node('article', 'history-entry');
    const title = node('div', 'history-entry-head');
    title.append(node('strong', '', (productName(entry.product) || '产品未记录') + ' · ' +
      (entry.action === 'translation' ? '换 Logo 并翻译' : '换 Logo')),
      node('span', entry.completed ? 'history-state history-done' : 'history-state', entry.status));
    article.append(title);
    if (entry.languages.length) article.append(node('p', '', entry.languages.join('、')));
    if (entry.completed_languages?.length) {
      article.append(node('p', '', '已交付 ' + entry.completed_languages.join('、')));
    }
    if (entry.at) article.append(node('time', '', new Date(entry.at).toLocaleString('zh-CN', {hour12: false})));
    if (entry.job) article.append(node('p', '', 'Replica ' + entry.job.slice(0, 8)));
    if (entry.risk) {
      const badge = node('span', 'usage-risk', '使用风险 · ' + entry.risk);
      badge.dataset.level = entry.risk;
      article.append(badge);
    }
    if (entry.explanation) {
      const detail = node('div', 'review-detail');
      detail.append(node('strong', '', '复刻说明'), node('p', '', entry.explanation));
      article.append(detail);
    } else if (entry.note) {
      article.append(node('p', 'review-detail', entry.note));
    }
    if (entry.media.length) {
      const controls = node('div', 'history-actions');
      for (const file of entry.media) {
        const play = node('button', 'ghost', file.language ? '播放 ' + file.language + '版' : '播放成品');
        play.type = 'button';
        play.onclick = () => playResult(file, entry);
        controls.append(play);
      }
      article.append(controls);
    } else if (entry.completed) article.append(node('p', '', '本地成品不可播放，可在飞书查看。'));
    if (entry.url) {
      const link = node('a', 'history-link', '打开飞书需求 ↗');
      link.href = entry.url;
      link.target = '_blank';
      link.rel = 'noopener noreferrer';
      article.append(link);
    }
    return article;
  }));
}

async function readHistory(item) {
  const version = ++historyVersion;
  history = {id: item.id, pending: true, entries: [], error: false};
  renderHistory();
  renderOutputs();
  try {
    const requests = [fetch('/api/history/' + item.id, {cache: 'no-store'})];
    if (!session.preview) requests.push(fetch('/api/queue/' + item.id, {cache: 'no-store'}));
    const data = await Promise.all(requests.map(async request => {
      const response = await request;
      if (!response.ok) throw new Error('读取记录失败');
      return response.json();
    }));
    const linked = new Set();
    const queued = (data[1]?.requests || []).map(row => {
      const sameJob = row.job ? data[0].entries.filter(entry => entry.job === row.job && entry.product === row.product) : [];
      const media = new Map((row.media || []).map(file => [file.language || file.id, file]));
      for (const entry of sameJob) {
        linked.add(entry);
        for (const file of entry.media) {
          const key = file.language || file.id;
          if (!media.has(key)) media.set(key, file);
        }
      }
      return {...row, completed: row.status === '已完成', media: [...media.values()], logo_used: true};
    });
    if (version === historyVersion) history = {id: item.id, pending: false,
      entries: [...queued, ...data[0].entries.filter(entry => !linked.has(entry))], error: false};
  } catch {
    if (version === historyVersion) history = {id: item.id, pending: false, entries: [], error: true};
  }
  if (version === historyVersion) {
    renderHistory();
    renderOutputs();
  }
}

function makePanel(item) {
  const panel = node('article', 'panel');
  const frame = node('div', 'media-frame');
  const image = node('img');
  image.loading = 'lazy';
  image.src = item.poster;
  image.alt = '';
  const video = node('video');
  video.controls = true;
  video.playsInline = true;
  video.muted = true;
  video.preload = 'none';
  video.poster = item.poster;
  video.setAttribute('aria-label', item.name);
  video.dataset.source = item.video;
  frame.append(image, video);
  panel.append(frame);
  return panel;
}

function renderDates() {
  const picker = el('day-picker');
  picker.replaceChildren(...feedState.dates.map((date) => {
    const option = node('option', '', date);
    option.value = date;
    return option;
  }));
  picker.value = feedState.date;
  picker.disabled = !feedState.dates.length;
  el('dates').replaceChildren(...feedState.dates.map((date, index) => {
    const button = node('button', 'date-button', date);
    button.type = 'button';
    button.dataset.date = date;
    if (index === 0) button.append(node('i', 'date-dot'));
    button.onclick = () => changeDate(date);
    return button;
  }));
  markDate();
}

function markDate() {
  for (const button of el('dates').children) {
    const selected = button.dataset.date === feedState.date;
    button.classList.toggle('active', selected);
    if (selected) button.setAttribute('aria-current', 'date');
    else button.removeAttribute('aria-current');
  }
}

function updateDraftCount() {
  el('draft-count').textContent = visibleDrafts().length;
}

function renderFilters() {
  const {advertisers = [], languages: knownLanguages = [], styles = []} = feedState.facets || {};
  el('advertiser-options').replaceChildren(...advertisers.map((name) => {
    const option = node('option');
    option.value = name;
    return option;
  }));
  for (const [id, label, choices, value] of [
    ['filter-language', '全部语言', knownLanguages, filters.language],
    ['filter-style', '全部风格', styles, filters.style],
  ]) {
    const control = el(id);
    control.replaceChildren(...['', ...new Set([...choices, value].filter(Boolean))].map((name) => {
      const option = node('option', '', name || label);
      option.value = name;
      return option;
    }));
    control.value = value;
  }
  el('clear-filters').disabled = !Object.values(filters).some(Boolean);
}

function setActive(index) {
  if (!feedState.items[index] || active === index) return;
  const previous = el('feed').children[active]?.querySelector('video');
  previous?.pause();
  active = index;
  const item = clip();
  for (let i = Math.max(0, active - 1); i <= Math.min(active + 1, feedState.items.length - 1); i++) {
    const video = el('feed').children[i]?.querySelector('video');
    if (video && !video.getAttribute('src')) {
      video.preload = 'metadata';
      video.src = video.dataset.source;
    }
  }
  const video = el('feed').children[active]?.querySelector('video');
  video?.play().catch(() => {});
  if (active >= 2) el('feed').children[active - 2]?.querySelector('video')?.removeAttribute('src');
  if (active + 2 < feedState.items.length) el('feed').children[active + 2]?.querySelector('video')?.removeAttribute('src');
  el('video-name').textContent = item.name;
  el('screen-date').textContent = item.date;
  const readout = node('strong', '', String(active + 1));
  el('progress').replaceChildren(readout, document.createTextNode(` / ${feedState.total}`));
  const tags = [item.platform, ...item.languages.slice(0, 1), ...item.styles.slice(0, 1),
    item.estimate && `估值 ${item.estimate}`].filter(Boolean).map((name) => node('span', '', name));
  if (item.record) {
    const link = node('a', '', '飞书原记录 ↗');
    link.href = item.record;
    link.target = '_blank';
    link.rel = 'noopener noreferrer';
    tags.push(link);
  }
  el('tags').replaceChildren(...tags);
  el('previous').disabled = active <= 0;
  el('next').disabled = active >= feedState.total - 1;
  renderEditor();
  void readHistory(item);
  if (active >= feedState.items.length - 3) void loadMore();
}

async function retrieve(date, offset = 0) {
  const query = new URLSearchParams({offset, ...filters});
  if (date) query.set('date', date);
  const response = await fetch(`/api/feed?${query}`, {cache: 'no-store'});
  if (!response.ok) throw new Error('读取素材失败');
  return response.json();
}

async function loadDay(date) {
  const token = ++requestVersion;
  loading = false;
  try {
    const result = await retrieve(date);
    if (token !== requestVersion) return;
    feedState = result;
    active = -1;
    el('feed').replaceChildren(...result.items.map(makePanel));
    el('feed').scrollTop = 0;
    renderDates();
    renderFilters();
    if (result.items.length) setActive(0);
    else {
      el('feed').replaceChildren(node('div', 'notice', Object.values(filters).some(Boolean)
        ? '没有符合筛选的素材' : '暂无已核验的视频素材'));
      el('progress').textContent = '';
      el('screen-date').textContent = result.date;
      el('video-name').textContent = '';
      el('tags').replaceChildren();
      el('previous').disabled = el('next').disabled = true;
      historyVersion++;
      history = {id: '', pending: false, entries: [], error: false};
      renderHistory();
      renderEditor();
    }
  } catch {
    if (token !== requestVersion) return;
    if (clip()) toast('刷新失败，请重试');
    else el('feed').replaceChildren(node('div', 'notice', '读取素材失败，请点击刷新'));
  }
}

function resetFilters() {
  clearTimeout(filterTimer);
  filters = {advertiser: '', language: '', style: ''};
  el('filter-advertiser').value = '';
}

function changeDate(date) {
  resetFilters();
  return loadDay(date);
}

async function loadMore() {
  if (loading || feedState.items.length >= feedState.total) return;
  const token = requestVersion;
  loading = true;
  try {
    const result = await retrieve(feedState.date, feedState.items.length);
    if (token !== requestVersion) return;
    feedState.items.push(...result.items);
    el('feed').append(...result.items.map(makePanel));
  } catch {
    toast('下一页加载失败，请重试');
  } finally {
    if (token === requestVersion) loading = false;
  }
}

async function go(index) {
  if (index < 0 || index >= feedState.total) return;
  if (!feedState.items[index]) await loadMore();
  const panel = el('feed').children[index];
  if (panel) el('feed').scrollTo({top: panel.offsetTop, behavior: 'smooth'});
}

function toggleEditor(open) {
  el('editor').classList.toggle('open', open);
  el('overlay').hidden = !open;
  if (open) el('close-editor').focus();
  else el('open-editor').focus();
}

async function updateDraft(item, sourceId) {
  try {
    await draftOperation('readwrite', (store) => item ? store.put(item) : store.delete(sourceId));
  } catch {
    toast('无法保存到当前浏览器');
    return false;
  }
  drafts = drafts.filter((draft) => draft.source.id !== sourceId);
  if (item) drafts.unshift(item);
  updateDraftCount();
  return true;
}

function renderDraftList() {
  const list = el('draft-list');
  const pending = visibleDrafts();
  if (!pending.length) list.replaceChildren(node('div', 'draft-row', '还没有保存的草稿'));
  else list.replaceChildren(...pending.map((draft) => {
    const row = node('div', 'draft-row');
    const info = node('div');
    info.append(node('strong', '', draft.source.name),
      node('p', '', `${draft.source.date} · ${explicitOutputs(visibleVariants(draft.variants)).join('、')}`));
    const buttons = node('div');
    const remove = node('button', 'ghost', '移除');
    remove.type = 'button';
    remove.onclick = async () => {
      const archived = [...(draft.archived || []), ...draft.variants.filter((row) => !actions.some(([id]) => id === row.action))];
      const keep = archived.length ? {...draft, variants: [], archived} : null;
      if (await updateDraft(keep, draft.source.id)) {
        edits.delete(draft.source.id);
        renderDraftList();
        if (clip()?.id === draft.source.id) renderEditor();
      }
    };
    buttons.append(remove);
    row.append(info, buttons);
    return row;
  }));
  el('export-drafts').disabled = !pending.length;
}

el('feed').addEventListener('scroll', () => {
  if (framePending) return;
  framePending = true;
  requestAnimationFrame(() => {
    framePending = false;
    const feed = el('feed');
    if (feed.clientHeight) setActive(Math.round(feed.scrollTop / feed.clientHeight));
  });
}, {passive: true});
el('day-picker').onchange = (event) => changeDate(event.target.value);
el('refresh').onclick = () => loadDay();
el('filter-bar').onsubmit = (event) => {
  event.preventDefault();
  clearTimeout(filterTimer);
  void loadDay(feedState.date);
};
el('filter-advertiser').oninput = (event) => {
  filters.advertiser = event.target.value;
  clearTimeout(filterTimer);
  filterTimer = setTimeout(() => loadDay(feedState.date), 250);
};
for (const [id, key] of [['filter-language', 'language'], ['filter-style', 'style']]) {
  el(id).onchange = (event) => {
    clearTimeout(filterTimer);
    filters[key] = event.target.value;
    void loadDay(feedState.date);
  };
}
el('clear-filters').onclick = () => changeDate(feedState.date);
el('previous').onclick = () => go(active - 1);
el('next').onclick = () => go(active + 1);
el('open-editor').onclick = () => {
  switchEditorTab(false);
  toggleEditor(true);
};
el('open-history').onclick = () => {
  switchEditorTab(true);
  if (matchMedia('(max-width: 760px)').matches) toggleEditor(true);
  else el('tab-history').focus();
};
el('tab-config').onclick = () => switchEditorTab(false);
el('tab-history').onclick = () => switchEditorTab(true);
el('result-dialog').addEventListener('close', () => {
  const video = el('result-video');
  video.pause();
  video.removeAttribute('src');
  video.load();
});
el('close-editor').onclick = () => toggleEditor(false);
el('overlay').onclick = () => toggleEditor(false);
el('add-product').onclick = () => {
  configurations().push(blank());
  renderEditor();
  [...el('configurations').querySelectorAll('[aria-label="产品"]')].at(-1)?.focus();
};
el('save-draft').onclick = async () => {
  const item = clip();
  const variants = configurations();
  if (!item || !canSave(variants)) return;
  await readHistory(item);
  if (clip()?.id !== item.id || !canSave(configurations())) return;
  const old = drafts.find((draft) => draft.source.id === item.id);
  const archived = old ? [...(old.archived || []), ...old.variants.filter((row) => !actions.some(([id]) => id === row.action))] : [];
  const draft = {source: {id: item.id, name: item.name, date: item.date, record: item.record},
    variants: structuredClone(variants), archived, savedAt: new Date().toISOString()};
  el('save-draft').disabled = true;
  if (await updateDraft(draft, item.id)) {
    toast('已保存到本机草稿');
    if (el('editor').classList.contains('open')) toggleEditor(false);
  }
  renderOutputs();
};
el('submit-request').onclick = async () => {
  const item = clip();
  const variants = configurations();
  if (!item || submitting || !session.can_submit || !valid(variants) || outputPairs(variants).some(duplicate)) return;
  submitting = true;
  renderOutputs();
  try {
    const response = await fetch('/api/requests', {method: 'POST',
      headers: {'Content-Type': 'application/json'}, body: JSON.stringify({source: item.id, variants})});
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || '提交结果待核对');
    toast(session.intake_trial || session.intake_only ? '需求已写入飞书，暂未开启自动领取' : '需求已写入飞书需求池');
    if (session.intake_trial) session.can_submit = false;
    if (clip()?.id === item.id) switchEditorTab(true);
  } catch (error) {
    toast(error.message || '提交结果待核对，请查看已有需求');
  } finally {
    if (clip()?.id === item.id) await readHistory(item);
    submitting = false;
    renderOutputs();
  }
};
el('show-drafts').onclick = () => {
  renderDraftList();
  el('draft-dialog').showModal();
};
el('export-drafts').onclick = () => {
  const records = visibleDrafts().map(({source, variants, savedAt}) =>
    ({source, savedAt, variants: visibleVariants(variants)}));
  const url = URL.createObjectURL(new Blob([JSON.stringify(records, null, 2)], {type: 'application/json'}));
  const link = node('a');
  link.href = url;
  link.download = 'replica-drafts.json';
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 2000);
};
window.addEventListener('keydown', (event) => {
  if (event.key === 'Escape' && el('editor').classList.contains('open')) toggleEditor(false);
  if (el('draft-dialog').open || el('result-dialog').open || el('editor').classList.contains('open') ||
      (event.target instanceof Element && event.target.closest('button,select,input,video,a'))) return;
  if (event.key === 'ArrowUp' || event.key === 'ArrowDown') {
    event.preventDefault();
    void go(active + (event.key === 'ArrowUp' ? -1 : 1));
  }
});
matchMedia('(min-width: 761px)').addEventListener('change', (event) => {
  if (event.matches && el('editor').classList.contains('open')) toggleEditor(false);
});
async function initialize() {
  try {
    const response = await fetch('/api/me', {cache: 'no-store'});
    if (response.ok) session = await response.json();
  } catch {
    // The unauthenticated development preview remains read-only.
  }
  if (!session.preview && !session.authenticated) {
    el('workspace').hidden = true;
    el('sign-in').hidden = false;
    if (new URLSearchParams(location.search).has('auth_error')) {
      el('login-message').textContent = '登录未完成，请重新登录。';
    }
    return;
  }
  el('sign-out').hidden = !session.authenticated;
  try {
    drafts = await draftOperation('readonly', (store) => store.getAll());
    drafts.sort((a, b) => String(b.savedAt).localeCompare(String(a.savedAt)));
  } catch {
    drafts = readLegacyDrafts();
  }
  updateDraftCount();
  await loadDay();
}

void initialize();
