import {StreamZip} from './stream-zip.js';
import {crc32, crc32Accumulator} from './zip.js';
import {openDiskSession} from './disk-store.js';
import {imageURL, imageExtension, report} from './core.js';
let current = null;
const tell = async m => { const r = await chrome.runtime.sendMessage({target: 'background', ...m}); if (!r?.ok || r.accepted === false) throw Object.assign(new Error(r?.error || '任务已变化或无法保存进度'), {code: 'STATE'}); };
const check = s => { if (s.stopped) throw Object.assign(new Error('任务已停止'), {code: 'STOP'}); };
async function clean(s) {
  if (!s) return; s.stopped = true; for (const c of s.controllers) c.abort();
  if (s.url) { URL.revokeObjectURL(s.url); s.url = null; }
  if (s.disk) await s.disk.cleanup();
}
async function fetchImage(s, item, index) {
  const attempts = [];
  for (let n = 0; n < item.candidates.length; n++) {
    check(s); const url = imageURL(item.candidates[n]); if (!url) continue;
    const controller = new AbortController(); s.controllers.add(controller);
    const timer = setTimeout(() => controller.abort(new Error('图片请求超过120秒')), 120000);
    let spool, reader;
    try {
      const response = await fetch(url, {signal: controller.signal, credentials: 'omit', redirect: 'error', referrerPolicy: 'no-referrer'});
      if (!response.ok) { await response.body?.cancel(); throw new Error(`HTTP ${response.status}`); }
      if (!response.body) throw new Error('空响应');
      spool = await s.disk.create(`image-${index}-${n}.bin`); reader = response.body.getReader();
      let size = 0, prefix = new Uint8Array(); const crc = crc32Accumulator();
      for (;;) {
        check(s); const {done, value} = await reader.read(); if (done) break;
        if (prefix.length < 64) { const b = new Uint8Array(Math.min(64, prefix.length + value.length)); b.set(prefix); b.set(value.subarray(0, b.length - prefix.length), prefix.length); prefix = b; }
        size += value.length; crc.update(value); await spool.write(value);
      }
      if (!size) throw new Error('空图片');
      const length = response.headers.get('content-length');
      if (length && !response.headers.get('content-encoding') && /^\d+$/.test(length) && Number(length) !== size) throw new Error('图片传输长度不符');
      const extension = imageExtension(prefix); await spool.close(); const file = await spool.file();
      let bitmap; try { bitmap = await createImageBitmap(file); } catch { throw new Error('图片无法完整解码'); }
      const width = bitmap.width, height = bitmap.height; bitmap.close();
      check(s); return {name: spool.name, length: size, crc: crc.digest(), stream: () => file.stream(), extension, width, height, actualUrl: url, fallback: n > 0, attempts};
    } catch (error) {
      if (spool) { await spool.abort().catch(() => {}); await s.disk.remove(spool.name).catch(() => {}); }
      check(s);
      if (String(error.code || '').startsWith('DISK_')) throw error;
      attempts.push(`${n + 1}: ${error.message}`);
    } finally { clearTimeout(timer); s.controllers.delete(controller); if (reader) { await reader.cancel().catch(() => {}); reader.releaseLock(); } }
  }
  throw new Error('网页提供的图片版本均未成功：' + attempts.join('；'));
}
async function run(job, s) {
  try {
    s.disk = await openDiskSession(job.id); check(s);
    const output = await s.disk.create('archive.zip'), zip = new StreamZip(output);
    // Sequential spooling bounds active image files and bitmap memory to one image.
    for (let i = 0; i < job.items.length; i++) {
      check(s); const item = job.items[i]; if (item.duplicateOf || item.state === 'excluded') continue;
      let payload;
      try {
        payload = await fetchImage(s, item, i); check(s);
        const filename = `images/${String(i + 1).padStart(5, '0')}_${item.pinId}.${payload.extension}`;
        await zip.add(filename, payload); check(s);
        const result = {state: 'success', filename, bytes: payload.length, width: payload.width, height: payload.height, actualUrl: payload.actualUrl, fallback: payload.fallback, attempts: payload.attempts};
        Object.assign(item, result); await tell({type: 'item', id: job.id, pinId: item.pinId, result});
      } catch (error) {
        check(s);
        // Any partially written ZIP entry invalidates the archive; never continue it.
        if (payload || error.code === 'STATE' || String(error.code || '').startsWith('DISK_')) throw error;
        const result = {state: 'failed', bytes: 0, error: error.message}; Object.assign(item, result);
        await tell({type: 'item', id: job.id, pinId: item.pinId, result});
      } finally { if (payload) await s.disk.remove(payload.name); }
    }
    check(s); if (!zip.entries.length) throw new Error('全部图片失败，未生成空ZIP；可打开报告查看具体原因。');
    const bytes = new TextEncoder().encode(report(job));
    await zip.add('下载报告.md', {length: bytes.length, crc: crc32(bytes), stream: () => new Blob([bytes]).stream()});
    const info = await zip.close(); check(s); const file = await output.file();
    if (file.size !== info.bytes) throw new Error('ZIP文件长度校验失败');
    s.url = URL.createObjectURL(file); await tell({type: 'zip-ready', id: job.id, url: s.url, bytes: info.bytes});
  } catch (error) {
    if (!s.stopped) await tell({type: 'pack-error', id: job.id, error: error.message}).catch(() => {});
    await clean(s).catch(() => {});
  }
}
chrome.runtime.onMessage.addListener((m, sender, respond) => {
  if (sender.id !== chrome.runtime.id || m.target !== 'offscreen' || (sender.tab || (sender.url && sender.url !== chrome.runtime.getURL('background.js')))) return;
  if (m.type === 'owner') { respond({ok: true, id: current && !current.stopped ? current.id : null}); return; }
  if (m.type === 'run') {
    if (current) { respond({ok: false, error: '已有下载任务'}); return; }
    current = {id: m.job.id, stopped: false, controllers: new Set(), disk: null, url: null}; respond({ok: true}); void run(m.job, current); return;
  }
  if (m.type === 'release') {
    if (!current || current.id !== m.id) { respond({ok: true}); return; }
    const prior = current; current = null; clean(prior).then(() => respond({ok: true}), e => respond({ok: false, error: e.message})); return true;
  }
});
