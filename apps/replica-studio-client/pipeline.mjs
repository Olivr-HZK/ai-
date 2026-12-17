/** Batch integration: a source keeps its Feishu record ID all the way to the result files. */
export async function runReplicaBatch(client, items, outputFolder, {saveMapping, polling = {}} = {}) {
  if (typeof saveMapping !== 'function') throw new Error('A durable record/task mapping writer is required');
  const created = await client.createMany(items);
  const mapping = created.map(item => ({recordId: item.recordId, ids: item.ids || [], created: item.ok,
    code: item.code, outputs: []}));
  await saveMapping({phase: 'uploaded', mapping});
  if (client.stopped) return {phase: 'paused', mapping};
  const ids = created.filter(x => x.ok).flatMap(x => x.ids || []);
  const analysis = await client.waitMany(ids, {...polling, stage: 'analysis'});
  await saveMapping({phase: 'analysis', mapping, analysis});
  if (analysis.state !== 'settled') return {phase: analysis.state, mapping, analysis};
  const analyzed = analysis.results.filter(x => x.ok).map(x => x.id);
  const submitted = analyzed.length ? await client.smartLogoMany(analyzed) : [];
  await saveMapping({phase: 'logo_submitted', mapping, analysis, submitted});
  if (client.stopped) return {phase: 'paused', mapping, submitted};
  const accepted = submitted.filter(x => x.ok && ['accepted', 'skipped', 'already_done', 'logo_accepted'].includes(x.code)).map(x => x.id);
  const logo = await client.waitMany(accepted, {...polling, stage: 'logo'});
  await saveMapping({phase: 'logo', mapping, analysis, submitted, logo});
  if (logo.state !== 'settled') return {phase: logo.state, mapping, logo};
  const ready = logo.results.filter(x => x.ok), downloaded = ready.length ?
    await client.saveLogoResults(ready.map(x => x.id), outputFolder) : {results: [], skipped: [], missing: 0};
  // One original file may create several variants in the same project. Keep all corresponding outputs.
  const jobProject = new Map(ready.map(x => [x.id, x.projectId]));
  for (const item of mapping) {
    const projects = new Set(item.ids.map(id => jobProject.get(id)).filter(Boolean));
    item.outputs = downloaded.results.filter(x => projects.has(x.projectId));
  }
  const complete = mapping.filter(item => item.created && item.outputs.length && item.outputs.every(x => x.ok)).length;
  const result = {phase: 'downloaded', status: complete === items.length ? 'completed' : 'partial',
    counts: {selected: items.length, complete, incomplete: items.length - complete}, mapping, analysis, submitted, logo, downloaded};
  await saveMapping(result); return result;
}
