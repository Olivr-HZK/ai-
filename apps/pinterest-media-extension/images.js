(() => {
  if (globalThis.__pinterestImagesV1) return;
  const url = value => {
    try {const u = new URL(value, location.href); return u.protocol === 'https:' && u.hostname === 'i.pinimg.com' && !u.port && !u.username && !u.password && /\.(?:jpe?g|png|webp|gif|avif)$/i.test(u.pathname) ? u.href : null;} catch {return null;}
  };
  const key = value => new URL(value).hostname + new URL(value).pathname.replace(/^\/(?:originals|\d+x(?:\d+)?(?:_[a-z0-9]+)?)\//i, '/');
  const id = value => {let hash = 14695981039346656037n; for (let i = 0; i < value.length; i++) hash = BigInt.asUintN(64, (hash ^ BigInt(value.charCodeAt(i))) * 1099511628211n); return 'img_' + hash.toString(16).padStart(16, '0');};
  function read(el) {
    const src = el.currentSrc || el.getAttribute('src') || el.getAttribute('data-src') || el.getAttribute('poster');
    const srcset = el.getAttribute('srcset') || el.getAttribute('data-srcset') || '';
    const backgrounds = el.tagName === 'IMG' || el.tagName === 'VIDEO' ? [] : [...String(getComputedStyle(el).backgroundImage || '').matchAll(/url\(["']?([^"')]+)["']?\)/g)].map(v => v[1]);
    const urls = srcset.split(',').map(part => part.trim().split(/\s+/)[0]).concat([src, ...backgrounds]).map(url).filter(Boolean);
    const rank = u => u.includes('/originals/') ? 1e9 : Number(new URL(u).pathname.match(/^\/(\d+)x/)?.[1]) || 0;
    urls.sort((a, b) => rank(b) - rank(a)); if (!urls.length) return null;
    let linkedPinId = null, link = el.closest?.('a[href]');
    const card = el.closest?.('[data-test-pin-id]');
    if (!link && card?.querySelector('[data-test-id="non-story-pin-image"] img') === el) link = card.querySelector('a[href*="/pin/"]');
    try {const u = new URL(link?.href); if (u.protocol === 'https:' && ['www.pinterest.com', 'pinterest.com'].includes(u.hostname) && !u.port && !u.username && !u.password) linkedPinId = u.pathname.match(/^\/pin\/(\d{5,30})\/$/)?.[1] || null;} catch { /* Standalone pictures retain page provenance. */ }
    return {imageOnly: true, pinId: id(key(urls[0])), linkedPinId, href: linkedPinId ? `https://www.pinterest.com/pin/${linkedPinId}/` : location.href, sourcePage: location.href, title: link?.getAttribute('aria-label') || el.getAttribute('title') || '', alt: el.alt || '', src: urls[0], srcset: urls.map(u => u + ' 1x').join(',')};
  }
  const elements = () => [...document.querySelectorAll('img, video[poster], [style*="background-image"], [style*="background:"]')];
  function scrollTarget() {
    let best = null, score = 0;
    for (const el of elements()) {
      const r = el.getBoundingClientRect();
      const area = Math.max(0, Math.min(innerWidth, r.right) - Math.max(0, r.left)) * Math.max(0, Math.min(innerHeight, r.bottom) - Math.max(0, r.top));
      if (area > score && read(el)) {best = el; score = area;}
    }
    for (let node = best?.parentElement; node && node !== document.body && node !== document.documentElement; node = node.parentElement) {
      if (/(auto|scroll)/.test(getComputedStyle(node).overflowY) && node.scrollHeight > node.clientHeight + 4) return node;
    }
    return document.scrollingElement || null;
  }
  const position = () => {const node = scrollTarget(); return node && node !== document.scrollingElement ? {x: node.scrollLeft || 0, y: node.scrollTop || 0, container: 'nested'} : {x: scrollX, y: scrollY, container: 'document'};};
  const scroll = () => {const node = scrollTarget(), top = Math.max(200, (node?.clientHeight || innerHeight) * 0.85); if (node && node !== document.scrollingElement) node.scrollBy({top, behavior: 'instant'}); else window.scrollBy({top, behavior: 'instant'});};
  globalThis.__pinterestImagesV1 = {read, elements, position, scroll};
})();
