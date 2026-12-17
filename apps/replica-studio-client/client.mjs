/** Same-origin Replica Studio client. The browser owns the session cookie. */
export const REQUIRED_ENDPOINTS = Object.freeze({
  login: 'GET /api/auth/oidc/login',
  session: 'GET /api/auth/session',
  upload: 'POST /api/jobs',
  uploadStatus: 'GET /api/source-uploads/{request_id}',
  job: 'GET /api/jobs/{identifier}',
  settings: 'GET /api/settings',
  smartLogo: 'POST /api/jobs/{identifier}/actions/logo_replace',
  files: 'POST /api/jobs/download/files',
  media: 'GET /api/jobs/{identifier}/files/{filename}',
});

export class ReplicaError extends Error {
  constructor(message, code = 'failed', status = null) {
    super(message); this.name = 'ReplicaError'; this.code = code; this.status = status;
  }
}

const clone = value => JSON.parse(JSON.stringify(value));
const idPath = id => {
  if (typeof id !== 'string' || !/^[A-Za-z0-9_-]{1,64}$/.test(id)) throw new ReplicaError('Invalid task ID');
  return encodeURIComponent(id);
};
const unique = ids => [...new Set(ids)].map(id => (idPath(id), id));
const busy = new Set(['queued', 'analyzing', 'planning', 'making_images', 'making_portraits',
  'generating', 'exporting', 'translating', 'replacing_logo']);

// This integration is source analysis + smart logo replacement only. No portraits, face swap or full pipeline.
function allowedRequest(method, path) {
  if (method === 'GET') return path === '/api/auth/session' || path === '/api/settings' ||
    /^\/api\/jobs\/[A-Za-z0-9_-]{1,64}$/.test(path) || /^\/api\/source-uploads\/[0-9a-f]{32}$/.test(path);
  if (method === 'POST') return path === '/api/jobs' || path === '/api/jobs/download/files' ||
    /^\/api\/jobs\/[A-Za-z0-9_-]{1,64}\/actions\/logo_replace$/.test(path);
  return false;
}

/** A durable store must finish writing before save resolves. Never store credentials here. */
export class DirectoryJournal {
  constructor(directory) { this.directory = directory; }
  async load(key) {
    if (!/^[a-f0-9]{64}$/.test(key)) throw new ReplicaError('Invalid journal key');
    try { return JSON.parse(await (await (await this.directory.getFileHandle(key + '.json')).getFile()).text()); }
    catch (error) { if (error.name === 'NotFoundError') return null; throw error; }
  }
  async save(key, value) {
    if (!/^[a-f0-9]{64}$/.test(key)) throw new ReplicaError('Invalid journal key');
    const out = await (await this.directory.getFileHandle(key + '.json', {create: true})).createWritable();
    try { await out.write(JSON.stringify(value, null, 2)); await out.close(); }
    catch (error) { try { await out.abort(); } catch {} throw error; }
  }
}

export class ReplicaBatchClient {
  constructor({journal, fetchImpl = globalThis.fetch?.bind(globalThis),
    cryptoImpl = globalThis.crypto, origin = globalThis.location?.origin,
    lockManager = globalThis.navigator?.locks,
    wait = ms => new Promise(resolve => setTimeout(resolve, ms)),
    onProgress = () => {}, requestTimeoutMs = 180000} = {}) {
    if (origin !== 'https://replica-studio.upupup.today') throw new ReplicaError('Run on the Replica Studio origin');
    if (!journal?.load || !journal?.save || !fetchImpl || !cryptoImpl?.subtle || !lockManager?.request) throw new ReplicaError('Missing durable journal, Web Locks or browser APIs');
    Object.assign(this, {journal, fetchImpl, cryptoImpl, origin, lockManager, wait, onProgress, requestTimeoutMs});
    this.auth = null; this.locked = false; this.stopped = false;
  }
  stop() { this.stopped = true; }
  async exclusive(action) {
    if (this.locked) throw new ReplicaError('A batch is already active', 'busy');
    this.locked = true; this.stopped = false;
    try { return await this.lockManager.request('replica-studio-analysis-logo-batch-v1', action); }
    finally { this.locked = false; }
  }
  async request(path, {method = 'GET', body, headers = {}} = {}) {
    const url = new URL(path, this.origin);
    if (url.origin !== this.origin || !allowedRequest(method, url.pathname)) throw new ReplicaError('API outside the analysis/logo integration', 'unsupported_endpoint');
    const write = method !== 'GET';
    if (write) {
      if (!this.auth?.csrf_token || !this.auth?.user?.id) throw new ReplicaError('Login required', 'auth');
      headers = {...headers, 'X-Replica-CSRF': this.auth.csrf_token, 'X-Replica-Account': this.auth.user.id};
    }
    if (body !== undefined && !(body instanceof FormData)) { headers['Content-Type'] = 'application/json'; body = JSON.stringify(body); }
    let response;
    try { response = await this.fetchImpl(url.href, {method, body, headers,
      credentials: 'same-origin', redirect: 'error', signal: AbortSignal.timeout(this.requestTimeoutMs)}); }
    catch { throw new ReplicaError(write ? 'Write outcome unknown; do not automatically resubmit' : 'Read failed', write ? 'unknown' : 'read_failed'); }
    let data;
    try { data = await response.json(); }
    catch { throw new ReplicaError('Response could not be confirmed', write ? 'unknown' : 'read_failed', response.status); }
    if (!response.ok) {
      const code = [401, 403].includes(response.status) ? 'auth' : write && response.status >= 500 ? 'unknown' : 'http';
      throw new ReplicaError(`Replica API HTTP ${response.status}`, code, response.status);
    }
    return data;
  }
  async session() {
    const auth = await this.request('/api/auth/session');
    if (!auth.user?.id || !auth.user.enabled || !auth.csrf_token) throw new ReplicaError('Login required', 'auth');
    if (this.auth && auth.user.id !== this.auth.user.id) throw new ReplicaError('Account changed', 'auth');
    this.auth = auth; return {userId: auth.user.id};
  }
  async hash(bytes) {
    return [...new Uint8Array(await this.cryptoImpl.subtle.digest('SHA-256', bytes))].map(x => x.toString(16).padStart(2, '0')).join('');
  }
  uploadId() { return [...this.cryptoImpl.getRandomValues(new Uint8Array(16))].map(x => x.toString(16).padStart(2, '0')).join(''); }
  async key(value) { return this.hash(new TextEncoder().encode(JSON.stringify(value))); }
  async job(id) { return this.request('/api/jobs/' + idPath(id)); }
  async jobStatuses(ids) {
    return mapLimit(unique(ids), 5, async id => {
      try { const job = await this.job(id); return {id, ok: true, job}; }
      catch (error) { return {id, ok: false, code: error.code}; }
    });
  }
  async waitMany(ids, {stage = 'analysis', intervalMs = 3500, maxPolls = 1000, onSnapshot = () => {}} = {}) {
    if (!['analysis', 'logo'].includes(stage)) throw new ReplicaError('Invalid polling stage');
    const remaining = new Set(unique(ids)), results = new Map();
    for (let poll = 0; poll < maxPolls && remaining.size && !this.stopped; poll++) {
      for (const result of await this.jobStatuses([...remaining])) {
        if (!result.ok) {
          if (result.code === 'auth') { this.stopped = true; return {state: 'paused', results: [...results.values()], pending: [...remaining]}; }
          continue; // A failed GET is safe to read again; it never triggers a paid action.
        }
        const job = result.job;
        if (job.id !== result.id) continue;
        const error = ['error', 'interrupted'].includes(job.status) || job.dashboard?.has_error ||
          (stage === 'analysis' && job.step_states?.analysis === 'error');
        const idle = !busy.has(job.status) && !job.dashboard?.running;
        const done = stage === 'analysis' ? job.step_states?.analysis === 'done' :
          ['replaced', 'no_logo'].includes(job.logo_replace_view?.state);
        if (error || (idle && stage === 'logo' && job.logo_replace_view?.state === 'kept_original')) {
          results.set(job.id, {id: job.id, ok: false, code: 'step_failed', message: job.message}); remaining.delete(job.id);
        } else if (idle && done) {
          results.set(job.id, {id: job.id, projectId: job.project_id, ok: true, code: 'ready', revision: job.revision,
            message: job.message, warning: job.logo_replace_view?.warnings}); remaining.delete(job.id);
        }
      }
      await onSnapshot({stage, ready: [...results.values()].filter(x => x.ok).length,
        failed: [...results.values()].filter(x => !x.ok).length, pending: remaining.size});
      if (remaining.size && poll + 1 < maxPolls && !this.stopped) await this.wait(intervalMs);
    }
    return {state: this.stopped ? 'paused' : remaining.size ? 'waiting' : 'settled', results: [...results.values()], pending: [...remaining]};
  }
  async reconcileUpload(record) {
    let result;
    try { result = await this.request('/api/source-uploads/' + record.uploadId); }
    catch (error) {
      if (error.status === 404 || error.code === 'read_failed') throw new ReplicaError('Upload result still unknown; retained original upload ID', 'unknown');
      throw error;
    }
    if (result.request_id !== record.uploadId || !Array.isArray(result.ids) || result.ids.length !== record.identity[5].variants || unique(result.ids).length !== result.ids.length) throw new ReplicaError('Unconfirmed upload record', 'unknown');
    record.ids = result.ids; record.stage = 'uploaded'; record.uploadResult = result;
    await this.journal.save(record.key, record); return result;
  }
  /** Browser-equivalent multi-selection: one durable upload ID per file, at most 5 uploads. */
  async createMany(items, {variants = 1, character = '', autoAnalyze = true, uploadsAtOnce = 5} = {}) {
    return this.exclusive(async () => {
      await this.session();
      if (!Number.isInteger(variants) || variants < 1 || variants > 10) throw new ReplicaError('Invalid variants');
      if (!Number.isInteger(uploadsAtOnce) || uploadsAtOnce < 1 || uploadsAtOnce > 5) throw new ReplicaError('Upload concurrency must be 1–5');
      if (new Set(items.map(x => x.recordId)).size !== items.length || items.some(x => !x.recordId || !x.file)) throw new ReplicaError('Each source needs a unique record ID and file');
      const results = new Array(items.length); let next = 0;
      const send = async (item, index) => {
        const file = item.file;
        if (!file.name || !/\.(mp4|mov|webm|mkv)$/i.test(file.name) || file.size <= 0 || file.size > 100 * 1024 * 1024) throw new ReplicaError('Invalid source video');
        const sha256 = await this.hash(await file.arrayBuffer());
        if (item.sha256 && sha256 !== item.sha256) throw new ReplicaError('Source SHA256 changed');
        if (item.bytes != null && item.bytes !== file.size) throw new ReplicaError('Source byte size changed');
        const options = {variants, character, autoAnalyze};
        const identity = [this.auth.user.id, item.recordId, file.name, file.size, sha256, options];
        const key = await this.key([this.auth.user.id, 'upload', item.recordId]);
        let record = await this.journal.load(key);
        if (record && JSON.stringify(record.identity) !== JSON.stringify(identity)) throw new ReplicaError('Upload journal conflict');
        if (record?.stage === 'uploaded') return {recordId: item.recordId, ids: record.ids, reused: true};
        if (record) {
          const recovered = await this.reconcileUpload(record);
          return {recordId: item.recordId, ids: recovered.ids, recovered: true};
        }
        record = {key, identity, recordId: item.recordId, uploadId: this.uploadId(), sha256, stage: 'upload_intent', createdAt: new Date().toISOString()};
        // No POST if the durable intent cannot be saved.
        try { await this.journal.save(key, record); } catch (error) { this.stopped = true; throw error; }
        if (this.stopped) return {recordId: item.recordId, code: 'stopped'};
        const form = new FormData(); form.append('files', file, file.name); form.append('variants', String(variants));
        form.append('character', character); form.append('auto_analyze', String(autoAnalyze));
        let data;
        try { data = await this.request('/api/jobs', {method: 'POST', body: form, headers: {'X-Replica-Upload-Id': record.uploadId}}); }
        catch (error) {
          record.stage = error.code === 'unknown' ? 'upload_unknown' : 'upload_rejected';
          record.error = {code: error.code, status: error.status}; await this.journal.save(key, record);
          if (error.code === 'unknown') {
            this.stopped = true; data = await this.reconcileUpload(record);
          } else { if (error.code === 'auth') this.stopped = true; throw error; }
        }
        if (data.request_id !== record.uploadId || !Array.isArray(data.ids) || data.ids.length !== variants) {
          this.stopped = true; throw new ReplicaError('Upload response needs reconciliation', 'unknown');
        }
        if (unique(data.ids).length !== data.ids.length) { this.stopped = true; throw new ReplicaError('Duplicate upload task IDs', 'unknown'); }
        record.stage = 'uploaded'; record.ids = data.ids; record.uploadResult = data;
        try { await this.journal.save(key, record); } catch (error) { this.stopped = true; throw error; }
        this.onProgress({phase: 'created', index, total: items.length, recordId: item.recordId, ids: data.ids});
        return {recordId: item.recordId, ids: data.ids, uploadId: record.uploadId};
      };
      const lane = async () => {
        while (!this.stopped && next < items.length) {
          const index = next++, item = items[index];
          // Same bytes may belong to different Feishu rows: they still keep independent mappings.
          const promise = send(item, index);
          try { results[index] = {ok: true, ...await promise}; }
          catch (error) { results[index] = {ok: false, recordId: item.recordId, code: error.code || 'local_failure'}; }
        }
      };
      await Promise.all(Array.from({length: Math.min(uploadsAtOnce, items.length)}, lane));
      return Array.from({length: items.length}, (_, i) => results[i] || {ok: false, recordId: items[i].recordId, code: 'not_submitted'});
    });
  }
  /** Same as the website's selected logo action: sequential submission, server-controlled processing. */
  async smartLogoMany(ids) {
    return this.exclusive(async () => {
      await this.session(); const selected = unique(ids), results = [];
      const settings = await this.request('/api/settings');
      if (!settings.logo_replace?.available) throw new ReplicaError('Logo processing is unavailable');
      const defaults = settings.logo_replace.defaults || {};
      const allowed = ['logo_id', 'replace_name', 'remove_cta', 'remove_gameplay', 'remove_watermarks', 'rename_voice'];
      const options = {use_defaults: true, logo_mode: 'smart', brand: ''};
      for (const field of allowed) if (field in defaults) options[field] = defaults[field];
      for (const id of selected) {
        if (this.stopped) { results.push({id, ok: false, code: 'not_submitted'}); continue; }
        const key = await this.key([this.auth.user.id, 'logo_replace', id]);
        let record = await this.journal.load(key);
        try {
          if (record) {
            results.push({id, ok: record.stage === 'logo_accepted', code: record.stage, reused: true}); continue;
          }
          const job = await this.job(id);
          if (job.source_kind === 'playable') { results.push({id, ok: true, code: 'playable_skipped'}); continue; }
          // An existing result is never paid for again by the automated path.
          if (job.logo_replace_view?.state === 'replaced' || job.logo_replace_view?.state === 'no_logo') {
            results.push({id, ok: true, code: 'already_done'}); continue;
          }
          if (busy.has(job.status) || job.dashboard?.running) { results.push({id, ok: false, code: 'busy'}); continue; }
          if (job.step_states?.analysis !== 'done') { results.push({id, ok: false, code: 'analysis_not_ready'}); continue; }
          record = {key, id, stage: 'logo_intent', options: clone(options), revision: job.revision, createdAt: new Date().toISOString()};
          try { await this.journal.save(key, record); } catch (error) { this.stopped = true; throw error; }
          const result = await this.request('/api/jobs/' + idPath(id) + '/actions/logo_replace', {
            method: 'POST', body: {...options, revision: job.revision},
          });
          if (result.id !== id || typeof result.status !== 'string') throw new ReplicaError('Logo submission response was not confirmed', 'unknown');
          record.stage = 'logo_accepted'; record.receipt = {id: result.id, status: result.status, revision: result.revision,
            generation_skipped: !!result.generation_skipped};
          await this.journal.save(key, record);
          results.push({id, ok: true, code: result.generation_skipped ? 'skipped' : 'accepted'});
          this.onProgress({phase: 'logo_submitted', id, submitted: results.length, total: selected.length});
        } catch (error) {
          // An intent or unknown outcome is reconciled read-only. Never automatically repeat a paid POST.
          if (record) {
            record.stage = error.code === 'unknown' ? 'logo_unknown' : 'logo_needs_review';
            record.error = {code: error.code || 'local_failure', status: error.status};
            try { await this.journal.save(key, record); } catch { this.stopped = true; }
          }
          if (error.code === 'unknown' || error.code === 'auth') this.stopped = true;
          results.push({id, ok: false, code: error.code || 'local_failure'});
        }
      }
      return results;
    });
  }
  async downloadPlan(ids) {
    await this.session(); const selected = unique(ids);
    if (!selected.length) throw new ReplicaError('Select at least one task');
    return this.request('/api/jobs/download/files', {method: 'POST', body: {ids: selected, languages: ['source'], step: 'logo'}});
  }
  async saveLogoResults(ids, folder) {
    return this.exclusive(() => this._saveLogoResults(ids, folder));
  }
  async _saveLogoResults(ids, folder) {
    const plan = await this.downloadPlan(ids), results = [];
    for (const project of plan.projects || []) {
      const target = (project.flat ?? plan.flat) ? folder : await folder.getDirectoryHandle(safeName(project.folder), {create: true});
      for (const file of project.files || []) {
        safeName(file.name);
        if (file.text != null) continue; // This integration only writes video replicas.
        const url = new URL(file.url, this.origin);
        if (url.origin !== this.origin || !/^\/api\/jobs\/[A-Za-z0-9_-]+\/files\//.test(url.pathname)) throw new ReplicaError('Unexpected media URL');
        let writer, actualName;
        try {
          const response = await this.fetchImpl(url.href, {credentials: 'same-origin', redirect: 'error', signal: AbortSignal.timeout(this.requestTimeoutMs)});
          if (!response.ok || !response.body) throw new ReplicaError('Media read failed');
          if (!Number.isSafeInteger(file.bytes) || file.bytes <= 0 || !/\.(mp4|mov|webm|mkv)$/i.test(file.name)) throw new ReplicaError('Invalid video download plan');
          actualName = await unusedName(target, file.name);
          const handle = await target.getFileHandle(actualName, {create: true}); writer = await handle.createWritable();
          await response.body.pipeTo(writer); writer = null;
          const saved = await handle.getFile();
          if (saved.size !== file.bytes) throw new ReplicaError('Downloaded media byte size mismatch');
          results.push({projectId: project.project_id, name: actualName, sourceName: file.name, bytes: saved.size,
            sha256: await this.hash(await saved.arrayBuffer()), ok: true});
        } catch (error) {
          if (writer) try { await writer.abort(); } catch {}
          if (actualName) try { await target.removeEntry(actualName); } catch {}
          results.push({projectId: project.project_id, name: file.name, ok: false, code: error.code || 'download_failed'});
        }
      }
    }
    return {results, skipped: plan.skipped || [], missing: plan.missing || 0};
  }
}

async function mapLimit(values, limit, action) {
  const results = new Array(values.length); let next = 0;
  async function lane() { while (next < values.length) { const index = next++; results[index] = await action(values[index], index); } }
  await Promise.all(Array.from({length: Math.min(limit, values.length)}, lane));
  return results;
}

function safeName(name) {
  if (!name || /[\\/]/.test(name) || name === '.' || name === '..') throw new ReplicaError('Unsafe file name');
  return name;
}

async function unusedName(directory, name) {
  const dot = name.lastIndexOf('.'), stem = dot < 0 ? name : name.slice(0, dot), ext = dot < 0 ? '' : name.slice(dot);
  for (let i = 1; i < 10000; i++) {
    const candidate = i === 1 ? name : `${stem}_${i}${ext}`;
    try { await directory.getFileHandle(candidate); }
    catch (error) { if (error.name === 'NotFoundError') return candidate; throw error; }
  }
  throw new ReplicaError('No unused output filename');
}
