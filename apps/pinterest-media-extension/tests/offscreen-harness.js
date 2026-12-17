import {parentPort, workerData} from 'node:worker_threads';
const files = new Map(), requests = [], messages = [], listeners = [], dirs = new Map();
function directory(prefix = '') {
  return {async getDirectoryHandle(name, {create} = {}) {const path = prefix + name + '/'; if (!dirs.has(path)) {if (!create) throw Object.assign(new Error('missing'), {name: 'NotFoundError'}); dirs.set(path, directory(path));} return dirs.get(path);},
    async getFileHandle(name) {const path = prefix + name; return {async createWritable(){const chunks = []; let ended = false; return new WritableStream({write(v){if (workerData.diskFail) throw new Error('injected disk write error'); chunks.push(new Uint8Array(v));}, close(){ended = true; files.set(path, new Blob(chunks));}, abort(){ended = true;}});}, async getFile(){return files.get(path);}};},
    async *keys(){for (const key of dirs.keys()) if (key.startsWith(prefix) && key !== prefix && !key.slice(prefix.length, -1).includes('/')) yield key.slice(prefix.length, -1);},
    async removeEntry(name){const path = prefix + name; for (const k of [...files.keys()]) if (k === path || k.startsWith(path + '/')) files.delete(k); for (const k of [...dirs.keys()]) if (k.startsWith(path + '/')) dirs.delete(k);}
  };
}
const root = directory(); Object.defineProperty(globalThis, 'navigator', {value: {storage: {getDirectory: async () => root}}});
globalThis.chrome = {runtime: {id: 'test', getURL: p => 'chrome-extension://test/' + p, onMessage: {addListener: f => listeners.push(f)}, async sendMessage(m) {messages.push(structuredClone(m)); parentPort.postMessage({event: m}); return {ok: true, accepted: true};}}};
globalThis.fetch = async (url, options) => {
  requests.push({url, credentials: options.credentials, redirect: options.redirect});
  if (workerData.original404 && url.includes('/originals/')) return new Response('missing', {status: 404});
  if (workerData.allFail) return new Response('<html>login</html>', {headers: {'content-type': 'text/html'}});
  const bytes = Uint8Array.from(workerData.bytes || [137,80,78,71,13,10,26,10,1,2,3,4]);
  return new Response(bytes, {headers: {'content-type': 'image/png', 'content-length': workerData.wrongLength ? String(bytes.length + 9) : String(bytes.length)}});
};
globalThis.createImageBitmap = async () => {if (workerData.decodeFail) throw new Error('decode error'); return {width: 736, height: 1020, close(){}};};
const urls = new Map(); URL.createObjectURL = blob => {const u = 'blob:chrome-extension://test/mock'; urls.set(u, blob); return u;}; URL.revokeObjectURL = u => urls.delete(u);
await import('../offscreen.js');
const dispatch = m => new Promise(resolve => {for (const fn of listeners) if (fn({target: 'offscreen', ...m}, {id: 'test', url: workerData.noSenderURL ? undefined : 'chrome-extension://test/background.js'}, resolve) === true) return;});
parentPort.on('message', async ({id, command, ...data}) => {
  try {let result; if (command === 'send') result = await dispatch(data.message); else if (command === 'inspect') {const u = [...urls.values()][0]; result = {requests, messages, archive: u ? [...new Uint8Array(await u.arrayBuffer())] : null, files: [...files.keys()]};} parentPort.postMessage({id, result});}
  catch (e) {parentPort.postMessage({id, error: e.stack});}
}); parentPort.postMessage({ready: true});
