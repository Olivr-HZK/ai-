import {readFile, writeFile, mkdir} from 'node:fs/promises';
import {fileURLToPath} from 'node:url';
import {REQUIRED_ENDPOINTS} from './client.mjs';
const root = new URL('./', import.meta.url);
const source = await Promise.all(['client.mjs', 'pipeline.mjs'].map(name => readFile(new URL(name, root), 'utf8')));
const combined = source.map(value => value.replace(/^export /gm, '')).join('\n');
const bundle = `/* Replica Studio analysis + smart logo client. Loading this file submits nothing. */\n(() => {\n'use strict';\n${combined}\nglobalThis.ReplicaStudioBatch = Object.freeze({ReplicaBatchClient, DirectoryJournal, ReplicaError, runReplicaBatch, REQUIRED_ENDPOINTS});\n})();\n`;
await mkdir(new URL('./dist/', root), {recursive: true});
await writeFile(new URL('./dist/replica-batch.js', root), bundle);
await writeFile(new URL('./dist/required-endpoints.json', root), JSON.stringify({
  base_url: 'https://replica-studio.upupup.today', workflow: ['upload_auto_analyze', 'wait_analysis', 'smart_logo', 'wait_logo', 'download_logo'],
  endpoints: REQUIRED_ENDPOINTS, excluded: ['portraits', 'videos', 'batch/all', 'actions/export'],
  status: 'local_client_not_deployed',
}, null, 2) + '\n');
console.log(fileURLToPath(new URL('./dist/replica-batch.js', root)));
