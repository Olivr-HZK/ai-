(() => {
  if (globalThis.__pinterestCollectorV2) return;
  globalThis.__pinterestCollectorV2 = true;
  let run = null, picking = false, picked = new Set(), paintQueued = false;
  let homeFilters = null, homeFilterURL = null;
  const send = data => chrome.runtime.sendMessage({target: 'background', ...data});
  const visible = el => {
    if (!el) return false;
    const rect = el.getBoundingClientRect();
    if (rect.width <= 0 || rect.height <= 0) return false;
    for (let node = el; node; node = node.parentElement) {
      const style = getComputedStyle(node);
      if (node.hidden || node.inert || node.getAttribute('aria-hidden') === 'true' || style.display === 'none' || ['hidden', 'collapse'].includes(style.visibility) || style.contentVisibility === 'hidden' || Number(style.opacity) === 0) return false;
    }
    return true;
  };
  const blocksPage = el => {
    if (!visible(el)) return false;
    const rect = el.getBoundingClientRect();
    if (rect.bottom <= 0 || rect.right <= 0 || rect.top >= innerHeight || rect.left >= innerWidth) return false;
    if (el.tagName === 'IFRAME') {
      // A passive reCAPTCHA badge is not an open challenge. Never interact with either.
      if (el.closest('.grecaptcha-badge')) return false;
      try {
        const url = new URL(el.getAttribute('src'));
        if (/(^|\.)(google\.com|recaptcha\.net)$/.test(url.hostname) && /\/anchor$/.test(url.pathname) && url.searchParams.get('size') === 'invisible') return false;
      } catch { /* Other visible verification frames remain blocking. */ }
    }
    return true;
  };
  const images = globalThis.__pinterestImagesV1;
  const feedId = () => location.pathname === '/' ? 'homefeed-feed' : location.pathname === '/search/pins/' && new URL(location.href).searchParams.get('q')?.trim() ? 'search-feed' : 'page-images';
  const cards = () => images.elements().filter(visible).filter(el => images.read(el));
  const readCard = el => images.read(el);
  function scan() {
    if (location.protocol !== 'https:' || !['www.pinterest.com', 'pinterest.com'].includes(location.hostname)) throw new Error('请打开有图片的 Pinterest 页面。');
    if (navigator.onLine === false) throw new Error('网络已断开，已保留图片地址。');
    if ([...document.querySelectorAll('input[type="password"], iframe[src*="captcha"], [data-test-id="login-modal"]')].some(blocksPage)) throw new Error('页面要求登录或验证，请手动处理后继续。');
    let filters = [...document.querySelectorAll('[aria-pressed="true"], [role="checkbox"][aria-checked="true"], [role="radio"][aria-checked="true"], input[type="checkbox"]:checked, input[type="radio"]:checked, [role="tab"][aria-selected="true"]')].filter(visible).map(e => e.getAttribute('aria-label') || e.textContent.trim()).sort();
    // Pinterest hides the selected home shelf while scrolling. Its disappearance
    // is not a selection change; a newly visible selection still replaces it.
    if (location.pathname === '/') {
      if (homeFilterURL !== location.href) {homeFilterURL = location.href; homeFilters = null;}
      if (filters.length) homeFilters = filters;
      else if (homeFilters) filters = homeFilters;
    }
    return {scope: {url: location.href, filters, kind: feedId() === 'homefeed-feed' ? 'home' : feedId() === 'search-feed' ? 'search' : 'page', feed: feedId()}, items: cards().map(readCard).filter(Boolean), position: images.position(), title: document.title};
  }
  function paint() {
    paintQueued = false;
    for (const c of cards()) { c.toggleAttribute('data-pi-picking', picking); c.toggleAttribute('data-pi-picked', picking && picked.has(readCard(c)?.pinId)); }
    const bar = document.getElementById('pi-collector-toolbar');
    if (bar) { bar.hidden = !picking; bar.firstChild.textContent = `点选图片模式 · 已选 ${picked.size} 张（再次点击取消） `; }
  }
  const observer = new MutationObserver(() => { if (picking && !paintQueued) { paintQueued = true; requestAnimationFrame(paint); } });
  observer.observe(document.documentElement, {childList: true, subtree: true});
  document.addEventListener('click', async event => {
    if (!picking || event.target.closest?.('#pi-collector-toolbar')) return;
    const all = new Set(cards()); let card = event.target;
    while (card && !all.has(card)) card = card.parentElement;
    if (!card) return;
    event.preventDefault(); event.stopImmediatePropagation();
    try {
      const data = scan(), raw = readCard(card); if (!raw) throw new Error('这张卡片的图片尚未加载。');
      const result = await send({type: 'pick', scope: data.scope, raw}); if (!result?.ok) throw new Error(result?.error || '选择未保存');
      picked = new Set(result.draft.items.map(r => r.pinId)); paint();
    } catch (error) { const b = document.getElementById('pi-collector-toolbar'); if (b) b.firstChild.textContent = error.message + ' '; }
  }, true);
  async function loop(state) {
    try {
      while (run === state) {
        const data = scan(), result = await send({type: 'tick', id: state.id, token: state.token, ...data});
        if (!result?.ok || result.continue !== true) break;
        if (run !== state) break;
        images.scroll();
        await new Promise(resolve => setTimeout(resolve, 1250));
      }
    } catch (error) { await send({type: 'page-error', id: state.id, token: state.token, error: error.message}).catch(() => {}); }
    finally { if (run === state) run = null; }
  }
  let feedRows = [], feedBatches = 0, feedError = '';
  window.addEventListener('message', event => {
    if (!run?.fast || event.source !== window || event.origin !== location.origin || event.data?.type !== 'pi-feed' || event.data.token !== run.token) return;
    if (event.data.error) feedError = String(event.data.error).slice(0, 300);
    if (Array.isArray(event.data.rows)) {feedRows.push(...event.data.rows.slice(0, 500)); feedBatches++;}
    if (feedRows.length > 3000) feedError = '数据保存未能跟上页面加载，已暂停以防遗漏';
  });
  async function fastLoop(state) {
    try {
      await new Promise(resolve => setTimeout(resolve, 700));
      while (run === state) {
        if (document.visibilityState !== 'visible') throw new Error('采集标签已切走，已暂停批量读取');
        const data = scan(), size = Math.min(500, feedRows.length), batches = feedBatches;
        const result = await send({type: 'feed-tick', id: state.id, token: state.token, scope: data.scope, position: data.position, frontier: data.items.flatMap(r => [r.pinId, r.linkedPinId].filter(Boolean)), pageItems: data.items, items: feedRows.slice(0, size), batches, error: feedError});
        if (!result?.ok) throw new Error(result?.error || '批量数据未能确认保存');
        feedRows.splice(0, size); feedBatches -= batches;
        if (!result.continue || run !== state) break;
        images.scroll();
        await new Promise(resolve => setTimeout(resolve, 800));
      }
    } catch (error) {await send({type: 'page-error', id: state.id, token: state.token, error: error.message}).catch(() => {});}
    finally {window.postMessage({type: 'pi-feed-stop', token: state.token}, location.origin); if (run === state) run = null;}
  }
  chrome.runtime.onMessage.addListener((m, sender, respond) => {
    if (sender.id !== chrome.runtime.id || m.target !== 'page') return;
    try {
      if (m.action === 'scan') { respond({ok: true, ...scan()}); return; }
      if (m.action === 'stop') { run = null; respond({ok: true}); return; }
      if (m.action === 'fast-run') {scan(); picking = false; paint(); feedRows = []; feedBatches = 0; feedError = ''; run = {id: m.id, token: m.token, fast: true}; respond({ok: true}); void fastLoop(run); return;}
      if (m.action === 'reset-picks') { picked.clear(); paint(); respond({ok: true}); return; }
      if (m.action === 'run') { picking = false; paint(); run = {id: m.id, token: m.token}; respond({ok: true}); void loop(run); return; }
      if (m.action === 'pick-mode') {
        scan(); picking = !picking; picked = new Set(m.ids || []);
        if (!document.getElementById('pi-collector-style')) {
          const style = document.createElement('style'); style.id = 'pi-collector-style'; style.textContent = '[data-pi-picking]{outline:2px dashed #cd3859!important;cursor:crosshair!important}[data-pi-picked]{outline:5px solid #13a478!important}#pi-collector-toolbar{position:fixed;bottom:20px;left:90px;z-index:2147483647;background:#17202c;color:white;padding:14px 18px;border-radius:14px;font:14px sans-serif;box-shadow:0 4px 20px #0004}#pi-collector-toolbar[hidden]{display:none}#pi-collector-toolbar button{margin-left:12px;cursor:pointer;padding:8px}'; document.documentElement.append(style);
          const bar = document.createElement('div'); bar.id = 'pi-collector-toolbar'; bar.append(document.createTextNode(''));
          const close = document.createElement('button'); close.textContent = '退出点选'; close.onclick = () => { picking = false; paint(); }; bar.append(close); document.documentElement.append(bar);
        }
        paint(); respond({ok: true, picking}); return;
      }
      respond({ok: false, error: '未知页面操作'});
    } catch (error) { respond({ok: false, error: error.message}); }
  });
})();
