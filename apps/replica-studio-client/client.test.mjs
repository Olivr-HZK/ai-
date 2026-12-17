import {test} from 'node:test';
import assert from 'node:assert/strict';
import {webcrypto} from 'node:crypto';
import {ReplicaBatchClient} from './client.mjs';
import {runReplicaBatch} from './pipeline.mjs';

const session = {user: {id: 'account-a', enabled: true}, csrf_token: 'test-only'};
const json = (body, status = 200) => new Response(JSON.stringify(body), {status});
class Journal {
  data = new Map();
  async load(key) { return this.data.has(key) ? structuredClone(this.data.get(key)) : null; }
  async save(key, value) { this.data.set(key, structuredClone(value)); }
}
function fixture(handler, journal = new Journal()) {
  const calls = [];
  const client = new ReplicaBatchClient({journal, cryptoImpl: webcrypto, lockManager: {request: async (_name, action) => action()},
    origin: 'https://replica-studio.upupup.today',
    fetchImpl: async (url, options) => {
      const path = new URL(url).pathname; calls.push({path, ...options});
      if (path === '/api/auth/session') return json(session);
      return handler(path, options);
    }});
  return {client, calls, journal};
}
const items = n => Array.from({length: n}, (_, i) => ({recordId: `rec-${i}`, file: new File([`video-${i}`], `video-${i}.mp4`, {type: 'video/mp4'})}));
const ready = id => ({id, status: 'analysis_review', revision: 7, source_kind: 'video', step_states: {analysis: 'done'}, dashboard: {running: false}});
const defaults = {logo_replace: {available: true, defaults: {logo_id: 'brand-logo', replace_name: 'Afizzy', remove_cta: true, remove_gameplay: false, remove_watermarks: false, rename_voice: true}}};

test('multi-source uploads use 5 lanes, independent keys, and stable record mappings', async () => {
  let active = 0, maxActive = 0;
  const {client, calls} = fixture(async (path, options) => {
    assert.equal(path, '/api/jobs'); active++; maxActive = Math.max(active, maxActive);
    await new Promise(resolve => setTimeout(resolve, 5)); active--;
    const name = options.body.get('files').name;
    assert.equal(options.body.get('auto_analyze'), 'true'); assert.equal(options.body.get('variants'), '1');
    return json({request_id: options.headers['X-Replica-Upload-Id'], ids: [name.replace('.mp4', '')]});
  });
  const result = await client.createMany(items(12));
  assert.equal(maxActive, 5); assert.equal(result.length, 12);
  for (let i = 0; i < 12; i++) assert.deepEqual(result[i].ids, [`video-${i}`]);
  const posts = calls.filter(x => x.method === 'POST');
  assert.equal(new Set(posts.map(x => x.headers['X-Replica-Upload-Id'])).size, 12);
  for (const post of posts) {
    assert.equal(post.credentials, 'same-origin'); assert.equal(post.headers['X-Replica-CSRF'], 'test-only');
  }
  const repeated = await client.createMany(items(12));
  assert.ok(repeated.every(x => x.ok && x.reused));
  assert.equal(calls.filter(x => x.method === 'POST').length, 12);
});

test('durable intent failure prevents upload and further submission', async () => {
  const journal = new Journal(); journal.save = async () => { throw new Error('disk full'); };
  const {client, calls} = fixture(() => { throw new Error('must not upload'); }, journal);
  const result = await client.createMany(items(3), {uploadsAtOnce: 1});
  assert.equal(calls.filter(x => x.method === 'POST').length, 0);
  assert.equal(result[0].ok, false); assert.equal(result[1].code, 'not_submitted');
});

test('unknown upload stops the batch, retains the ID, and only reconciles on rerun', async () => {
  let uploadId;
  const {client, calls} = fixture((path, options) => {
    if (path === '/api/jobs') { uploadId = options.headers['X-Replica-Upload-Id']; throw new TypeError('offline'); }
    assert.equal(path, '/api/source-uploads/' + uploadId); return json({}, 404);
  });
  const selection = items(2);
  const first = await client.createMany(selection, {uploadsAtOnce: 1});
  assert.equal(first[0].code, 'unknown'); assert.equal(first[1].code, 'not_submitted');
  await client.createMany(selection.slice(0, 1));
  assert.equal(calls.filter(x => x.method === 'POST').length, 1);
});

test('changed upload options cannot silently replace a prior upload intent', async () => {
  const {client, calls} = fixture((path, options) => json({request_id: options.headers['X-Replica-Upload-Id'], ids: ['job-a']}));
  const selection = items(1); await client.createMany(selection);
  const result = await client.createMany(selection, {variants: 2});
  assert.equal(result[0].ok, false); assert.equal(calls.filter(x => x.method === 'POST').length, 1);
});

test('multi-logo follows website sequential requests and preserves defaults, with latest revision', async () => {
  let active = 0, maxActive = 0;
  const {client, calls} = fixture(async (path, options) => {
    if (path === '/api/settings') return json(defaults);
    const id = path.split('/')[3];
    if (!options.method || options.method === 'GET') return json(ready(id));
    active++; maxActive = Math.max(maxActive, active); await new Promise(resolve => setTimeout(resolve, 2)); active--;
    return json({id, status: 'queued', revision: 8});
  });
  const result = await client.smartLogoMany(['job-a', 'job-b', 'job-a']);
  assert.equal(result.length, 2); assert.equal(maxActive, 1);
  for (const call of calls.filter(x => x.method === 'POST')) {
    const body = JSON.parse(call.body);
    assert.equal(body.logo_mode, 'smart'); assert.equal(body.revision, 7); assert.equal(body.use_defaults, true);
    assert.equal(body.remove_cta, true); assert.equal(body.logo_id, 'brand-logo'); assert.equal(body.force_new, undefined);
    assert.ok(call.path.endsWith('/actions/logo_replace')); assert.notEqual(call.path, '/api/batch/all');
  }
  await client.smartLogoMany(['job-a', 'job-b']);
  assert.equal(calls.filter(x => x.method === 'POST').length, 2);
});

test('partial logo failures are per task; 5xx stops later requests and is never replayed', async () => {
  const {client, calls} = fixture((path, options) => {
    if (path === '/api/settings') return json(defaults);
    const id = path.split('/')[3];
    if (!options.method || options.method === 'GET') return json(ready(id));
    return id === 'job-a' ? json({error: 'bad'}, 422) : json({error: 'unknown'}, 503);
  });
  const result = await client.smartLogoMany(['job-a', 'job-b', 'job-c']);
  assert.deepEqual(result.map(x => x.code), ['http', 'unknown', 'not_submitted']);
  const retried = await client.smartLogoMany(['job-b']);
  assert.equal(retried[0].ok, false); assert.equal(retried[0].code, 'logo_unknown');
  assert.equal(calls.filter(x => x.method === 'POST').length, 2);
});

test('busy, unanalysed, playable and already completed jobs do not create paid requests', async () => {
  const {client, calls} = fixture(path => {
    if (path === '/api/settings') return json(defaults);
    const id = path.split('/')[3], job = ready(id);
    if (id === 'busy') job.status = 'queued';
    if (id === 'pending') job.step_states.analysis = 'pending';
    if (id === 'playable') job.source_kind = 'playable';
    if (id === 'done') job.logo_replace_view = {state: 'replaced'};
    return json(job);
  });
  const results = await client.smartLogoMany(['busy', 'pending', 'playable', 'done']);
  assert.deepEqual(results.map(x => x.code), ['busy', 'analysis_not_ready', 'playable_skipped', 'already_done']);
  assert.equal(calls.filter(x => x.method === 'POST').length, 0);
});

test('download selection is one request containing all unique IDs and only logo source output', async () => {
  const {client, calls} = fixture(() => json({projects: [], count: 2}));
  await client.downloadPlan(['job-a', 'job-b', 'job-a']);
  const posts = calls.filter(x => x.method === 'POST'); assert.equal(posts.length, 1);
  assert.equal(posts[0].path, '/api/jobs/download/files');
  assert.deepEqual(JSON.parse(posts[0].body), {ids: ['job-a', 'job-b'], languages: ['source'], step: 'logo'});
});

test('invalid IDs and changed login account cannot submit requests', async () => {
  const {client, calls} = fixture(() => json(defaults));
  await assert.rejects(client.smartLogoMany(['../bad']), /Invalid task ID/);
  await client.session(); client.auth = {...session, user: {...session.user, id: 'other-account'}};
  await assert.rejects(client.session(), /Account changed/);
  assert.equal(calls.filter(x => x.method === 'POST').length, 0);
});

test('portraits, face-swap, full pipeline, analysis re-submit and export actions are explicitly rejected', async () => {
  const {client, calls} = fixture(() => { throw new Error('forbidden request was sent'); });
  for (const path of ['/api/jobs/job-a/actions/portraits', '/api/jobs/job-a/actions/videos',
    '/api/jobs/job-a/actions/analyze', '/api/jobs/job-a/actions/export', '/api/batch/all']) {
    await assert.rejects(client.request(path, {method: 'POST', body: {}}), error => error.code === 'unsupported_endpoint');
  }
  assert.equal(calls.length, 0);
});

test('polling accepts only the requested completed step, not a generic completed status', async () => {
  let reads = 0;
  const {client} = fixture(path => {
    const id = path.split('/')[3]; reads++;
    return json({id, project_id: 'project-a', status: 'completed', dashboard: {running: false},
      logo_replace_view: {state: reads === 1 ? 'kept_original' : 'replaced'}});
  });
  const kept = await client.waitMany(['job-a'], {stage: 'logo', maxPolls: 1});
  assert.equal(kept.results[0].ok, false);
  const ready = await client.waitMany(['job-a'], {stage: 'logo', maxPolls: 1});
  assert.equal(ready.results[0].ok, true); assert.equal(ready.results[0].projectId, 'project-a');
});

test('polling limits reads to five and leaves non-ready jobs waiting without any writes', async () => {
  let active = 0, maxActive = 0;
  const {client, calls} = fixture(async path => {
    active++; maxActive = Math.max(active, maxActive);
    await new Promise(resolve => setTimeout(resolve, 2)); active--;
    return json({...ready(path.split('/')[3]), step_states: {analysis: 'pending'}});
  });
  const result = await client.waitMany(Array.from({length: 12}, (_, i) => `job-${i}`), {maxPolls: 1});
  assert.equal(result.state, 'waiting'); assert.equal(result.pending.length, 12); assert.equal(maxActive, 5);
  assert.equal(calls.filter(x => x.method === 'POST').length, 0);
});

test('batch pipeline preserves each source-to-project-to-output mapping and never calls generation actions', async () => {
  const stages = [], mappings = [];
  const fakeClient = {
    stopped: false,
    async createMany() { stages.push('upload'); return [{recordId: 'row-a', ids: ['job-a'], ok: true}, {recordId: 'row-b', ids: ['job-b'], ok: true}]; },
    async waitMany(ids, {stage}) { stages.push(stage); return {state: 'settled', pending: [], results: ids.map(id => ({id, projectId: id.replace('job', 'project'), ok: true}))}; },
    async smartLogoMany(ids) { stages.push('smart_logo'); return ids.map(id => ({id, ok: true, code: 'accepted'})); },
    async saveLogoResults() { stages.push('download'); return {results: [{projectId: 'project-b', name: 'b.mp4', ok: true}, {projectId: 'project-a', name: 'a.mp4', ok: true}]}; },
  };
  const result = await runReplicaBatch(fakeClient, [{recordId: 'row-a'}, {recordId: 'row-b'}], {}, {saveMapping: async mapping => mappings.push(structuredClone(mapping))});
  assert.deepEqual(stages, ['upload', 'analysis', 'smart_logo', 'logo', 'download']);
  assert.deepEqual(result.mapping.map(x => [x.recordId, x.outputs[0].name]), [['row-a', 'a.mp4'], ['row-b', 'b.mp4']]);
  assert.equal(mappings.at(-1).phase, 'downloaded');
  assert.equal(result.status, 'completed'); assert.equal(result.counts.complete, 2);
});

test('a paused upload cannot advance to analysis or logo submission', async () => {
  const client = {stopped: true, createMany: async () => [{recordId: 'row-a', ok: false, code: 'unknown'}]};
  const result = await runReplicaBatch(client, [], {}, {saveMapping: async () => {}});
  assert.equal(result.phase, 'paused');
});

function folderFixture(initial = {}) {
  const files = new Map(Object.entries(initial).map(([name, value]) => [name, Buffer.from(value)]));
  return {files,
    async getFileHandle(name, {create = false} = {}) {
      if (!files.has(name)) {
        if (!create) throw Object.assign(new Error('not found'), {name: 'NotFoundError'});
        files.set(name, Buffer.alloc(0));
      }
      return {getFile: async () => new File([files.get(name)], name),
        createWritable: async () => {
          const chunks = [];
          return new WritableStream({write: chunk => chunks.push(Buffer.from(chunk)),
            close: () => files.set(name, Buffer.concat(chunks))});
        }};
    },
    async removeEntry(name) { files.delete(name); },
  };
}

test('saving a selected result streams bytes, hashes the file and preserves an existing filename', async () => {
  const folder = folderFixture({'output.mp4': 'original'});
  const {client} = fixture(path => path.includes('/files/') ? new Response('abc') : json({flat: true,
    projects: [{project_id: 'project-a', files: [{name: 'output.mp4', bytes: 3, url: '/api/jobs/job-a/files/output.mp4'}]}]}));
  const result = await client.saveLogoResults(['job-a'], folder);
  assert.equal(result.results[0].ok, true); assert.equal(result.results[0].name, 'output_2.mp4');
  assert.equal(result.results[0].sha256, 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad');
  assert.equal(folder.files.get('output.mp4').toString(), 'original');
});

test('an incomplete media response is not reported as delivered and its new file is removed', async () => {
  const folder = folderFixture();
  const {client} = fixture(path => path.includes('/files/') ? new Response('abc') : json({flat: true,
    projects: [{project_id: 'project-a', files: [{name: 'output.mp4', bytes: 9, url: '/api/jobs/job-a/files/output.mp4'}]}]}));
  const result = await client.saveLogoResults(['job-a'], folder);
  assert.equal(result.results[0].ok, false); assert.equal(folder.files.size, 0);
});

test('download plans cannot send the authenticated request to another origin', async () => {
  const {client, calls} = fixture(() => json({flat: true, projects: [{project_id: 'project-a',
    files: [{name: 'output.mp4', bytes: 9, url: 'https://example.com/collect'}]}]}));
  await assert.rejects(client.saveLogoResults(['job-a'], folderFixture()), /Unexpected media URL/);
  assert.equal(calls.length, 2);
});

test('two clients sharing the browser lock and journal cannot upload the same selection twice', async () => {
  const journal = new Journal(); let tail = Promise.resolve(), posts = 0;
  const lock = {request(_name, action) { const result = tail.then(action); tail = result.catch(() => {}); return result; }};
  const handler = async (path, options) => {
    assert.equal(path, '/api/jobs'); posts++; await new Promise(resolve => setTimeout(resolve, 3));
    return json({request_id: options.headers['X-Replica-Upload-Id'], ids: ['job-a']});
  };
  const a = fixture(handler, journal).client, b = fixture(handler, journal).client;
  a.lockManager = b.lockManager = lock;
  const results = await Promise.all([a.createMany(items(1)), b.createMany(items(1))]);
  assert.equal(posts, 1); assert.equal(results[1][0].reused, true);
});

test('an HTTP 200 without a matching logo receipt is unknown, not accepted or automatically retried', async () => {
  const {client, calls} = fixture((path, options) => {
    if (path === '/api/settings') return json(defaults);
    if (!options.method || options.method === 'GET') return json(ready(path.split('/')[3]));
    return json({});
  });
  const result = await client.smartLogoMany(['job-a', 'job-b']);
  assert.deepEqual(result.map(x => x.code), ['unknown', 'not_submitted']);
  await client.smartLogoMany(['job-a']);
  assert.equal(calls.filter(x => x.method === 'POST').length, 1);
});
