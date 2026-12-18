"""Isolated, receipt-bound generation for explicit role selections in the pool."""

import json
from pathlib import Path
import shutil
import time
from urllib.parse import quote

from ua_workflows.replica_cli import Checkpoint, upload_many
from ua_workflows.replica_products import require_job_product
from ua_workflows.replica_pool_state import sha256_file
from ua_workflows.replica_portraits import replace_portrait
from ua_workflows.replica_role_selection import bind_reference_order
from ua_workflows.replica_studio_api import ReplicaError, identifier, media_url
from ua_workflows.replica_swap import keep_role_flags, select_swap_roles, swap_fallback_info, swap_status, swap_video


def wait_for_job(api, job_id, check_claim, ready, message, timeout):
    deadline = time.monotonic() + timeout
    while True:
        check_claim()
        job = api.job(job_id)
        if swap_status(job)[0] == 'error':
            raise ValueError('Replica 原任务处理失败，请核对该任务的执行记录。')
        if ready(job):
            return job
        if time.monotonic() >= deadline:
            raise ReplicaError('read_failed', message)
        time.sleep(8)


def verify_receipt(checkpoint, job, selected, reference_sha):
    job_id = job['id']
    prior = checkpoint.get('video_swaps', job_id) or {}
    receipt = prior.get('receipt') or {}
    flags = keep_role_flags(job.get('cast_members') or [])
    expected = set(selected)
    active = {sid for sid, keep in flags.items() if not keep}
    members = {member['source_id']: member.get('portrait_file') for member in job['cast_members']}
    segment_roles = [segment.get('character_ids') for segment in job.get('segments') or []]
    if (prior.get('stage') != 'confirmed' or receipt.get('id') != job_id
            or not receipt.get('queue_ticket') or receipt['queue_ticket'] != job.get('queue_ticket')
            or expected != active or expected != set(prior.get('replace_source_ids') or [])
            or flags.keys() - expected != set(prior.get('keep_source_ids') or [])
            or {sid: members[sid] for sid in expected} != prior.get('portraits')
            or any(members[sid] for sid in flags.keys() - expected)
            or not segment_roles or any(not isinstance(ids, list)
                                        or any(not isinstance(sid, str) or sid not in expected for sid in ids)
                                        for ids in segment_roles)
            or set().union(*segment_roles) != expected):
        raise ValueError('已有生成回执与当前任务、角色或参考图不一致。')
    for sid in selected:
        saved = checkpoint.get('portraits', f'{job_id}:{sid}') or {}
        if (saved.get('stage') != 'portrait_uploaded' or saved.get('portrait_file') != members[sid]
                or (saved.get('identity') or {}).get('sha256') != reference_sha[sid]):
            raise ValueError(f'{sid} 的参考图与原生成回执不一致。')
    return receipt['queue_ticket']


def import_completed(evidence, checkpoint, api, source_sha, selected, reference_sha):
    """Adopt an explicitly supplied local receipt bundle after a fresh backend read."""
    original = Checkpoint(evidence / 'state.json', checkpoint.account)
    final = json.loads((evidence / 'delivered.json').read_text())
    terminal = json.loads((evidence / 'terminal.json').read_text())
    job_id = identifier(final['job_id'])
    uploads = [r for r in original.data.get('uploads', {}).values()
               if r.get('stage') == 'uploaded' and r.get('ids') == [job_id]]
    if len(uploads) != 1 or uploads[0]['identity']['sha256'] != source_sha:
        raise ValueError('已有成品的原视频 SHA-256 与测试行不一致。')
    job = api.job(job_id)
    ticket = verify_receipt(original, job, selected, reference_sha)
    phase, segments = swap_status(job)
    if (phase != 'ready' or final['ticket'] != ticket or terminal['job_id'] != job_id
            or terminal['ticket'] != ticket or terminal['segments'] != segments
            or set(terminal['selected']) != set(selected) or final.get('transport') != 'workspace_http'):
        raise ValueError('已有成品无法和平台已完成的原票据及片段对应。')
    outfile = Path(final['path']).resolve()
    if sha256_file(outfile) != final['sha256']:
        raise ValueError('已有成品文件 SHA-256 校验失败。')
    fallback = swap_fallback_info(job)
    return {'job_id': job_id, 'ticket': ticket, 'segments': segments, 'path': str(outfile),
            'sha256': final['sha256'], 'bgm_restored': final.get('original_bgm') is True,
            'swap_models': fallback['models'], 'happywan_fallback': fallback['happywan']}


def download_segments(api, job_id, segments, directory, check_claim):
    paths = []
    for segment in segments:
        check_claim()
        path = directory / f"part-{segment['index']}.mp4"
        temporary = path.with_suffix('.part')
        url = media_url(f"/api/jobs/{job_id}/files/{quote(segment['video_file'])}?download=1", job_id)
        try:
            with api.session.get(url, stream=True, timeout=(15, 300), allow_redirects=False) as response:
                if response.status_code != 200:
                    raise ReplicaError('read_failed', 'Replica 未返回可下载的完整视频。')
                with temporary.open('wb') as output:
                    for chunk in response.iter_content(1024 * 1024):
                        output.write(chunk)
                expected = getattr(response, 'total', None) or response.headers.get('Content-Length')
                if not expected or temporary.stat().st_size != int(expected):
                    raise ReplicaError('read_failed', 'Replica 片段下载字节数不符。')
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)
        paths.append(path)
    return paths


def run_selective_swap(api, auth, checkpoint, source_checkpoint, *, selected, source, references,
                       prepare_audio, review, prepare_references, deliver_media, check_claim,
                       languages, adoption=None, all_swap_api=None, recovery_job=None, product='afizzy'):
    """Return the final receipt, or let the review callback pause before submission."""
    directory = checkpoint.path.parent / checkpoint.path.stem
    directory.mkdir(parents=True, exist_ok=True)
    source_sha = sha256_file(source)
    if adoption:
        if product != 'afizzy':
            raise ValueError('旧指定换人验收成品未绑定 Afmuse')
        if languages:
            raise ValueError('已有验收成品仅可用于原语言换人。')
        references_by_role = bind_reference_order(selected, selected, references)
        return import_completed(adoption, checkpoint, api, source_sha, selected,
                                {sid: sha256_file(path) for sid, path in references_by_role.items()})

    uploaded_source = source_checkpoint.get('selective', 'source')
    if not uploaded_source and recovery_job:
        raise ValueError('守护续接缺少已确认的原视频上传回执。')
    if not uploaded_source:
        prepared = prepare_audio(source, source_sha)
        isolated = source_checkpoint.path.parent / source_checkpoint.path.stem / ('pool-' + source_checkpoint.path.stem + source.suffix)
        isolated.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(prepared, isolated)
        uploaded_source = {'path': str(isolated.resolve()), 'sha256': sha256_file(isolated),
                           'master_sha256': source_sha, 'prepared_path': str(prepared.resolve())}
        source_checkpoint.put('selective', 'source', uploaded_source)
    uploaded = Path(uploaded_source['path'])
    if uploaded_source['master_sha256'] != source_sha or sha256_file(uploaded) != uploaded_source['sha256']:
        raise ValueError('指定换人的原视频与隔离上传回执不一致。')
    check_claim()
    if recovery_job:
        uploads = [item for item in source_checkpoint.data.get('uploads', {}).values()
                   if item.get('stage') == 'uploaded' and item.get('ids') == [recovery_job]
                   and (item.get('identity') or {}).get('sha256') == uploaded_source['sha256']]
        prior = checkpoint.get('video_swaps', recovery_job) or {}
        if len(uploads) != 1 or prior.get('stage') != 'confirmed':
            raise ValueError('守护续接缺少已确认的上传或换人回执。')
        job_id = recovery_job
    else:
        result = upload_many(lambda: api, [str(uploaded)], source_checkpoint,
                             product_for_path=lambda _: product)['results'][0]
        if not result.get('ok') or len(result.get('ids') or []) != 1:
            raise ReplicaError(result.get('code') or 'result_unknown', '指定换人的原视频上传回执尚未确认。')
        job_id = result['ids'][0]
    job = wait_for_job(api, job_id, check_claim, lambda job: (job.get('step_states') or {}).get('analysis') == 'done',
                       '原任务正在分析，稍后可沿当前回执继续。', 1500)
    require_job_product(job, product)
    roles = [item['source_id'] for item in job.get('cast_members') or []]
    language = (job.get('translation') or {}).get('source_language')
    if languages and (not language or any(item != language for item in languages)):
        raise ValueError('指定换人仅支持原视频语言。')
    mapping = review(job, roles, references)
    selected = list(mapping)
    prepared = prepare_references(job, mapping)
    reference_sha = {sid: sha256_file(path) for sid, path in prepared.items()}
    prior = checkpoint.get('video_swaps', job_id)
    if not prior:
        if (job.get('queue_ticket') and job.get('last_action') == 'videos') or swap_status(job)[0] == 'ready':
            raise ValueError('该隔离任务已有生成过的成品，当前选择需要核对原成品或重新分析。')
        if set(selected) != set(roles):
            check_claim()
            select_swap_roles(api, job_id, selected, checkpoint)
        for sid, path in prepared.items():
            check_claim()
            replace_portrait(api, job_id, path, checkpoint, source_id=sid, replace=True)
    if not prior or prior.get('stage') == 'rejected':
        check_claim()
        generation_api, generation_auth = (api, auth) if set(selected) != set(roles) else all_swap_api()
        outcome = swap_video(generation_api, job_id, generation_auth, checkpoint, replace_source_ids=selected)
        if not outcome.get('ok'):
            raise ReplicaError(outcome.get('code', 'result_unknown'), '原生成回执待核对。')
    elif prior.get('stage') != 'confirmed':
        raise ReplicaError('result_unknown', '原生成回执待核对。')

    job = wait_for_job(api, job_id, check_claim, lambda job: swap_status(job)[0] == 'ready',
                       '原生成还未完成，稍后可沿当前票据继续。', 3600)
    ticket = verify_receipt(checkpoint, job, selected, reference_sha)
    segments = sorted(swap_status(job)[1], key=lambda s: s['index'])
    final = checkpoint.get('selective', 'final')
    if final:
        if final['ticket'] != ticket or final['segments'] != segments or sha256_file(final['path']) != final['sha256']:
            raise ValueError('本地成品无法与当前任务回执对应。')
        return final
    paths = download_segments(api, job_id, segments, directory, check_claim)
    refreshed = api.job(job_id)
    if verify_receipt(checkpoint, refreshed, selected, reference_sha) != ticket or sorted(
            swap_status(refreshed)[1], key=lambda s: s['index']) != segments:
        raise ValueError('下载期间原生成的票据或片段发生变化。')
    windows = [(round(item['start_s'] * 1000), round(item['end_s'] * 1000)) for item in segments]
    if windows[0][0] != 0:
        raise ValueError('Replica 生成片段缺少视频开头，无法拼接成片。')
    out, restored = deliver_media(paths, windows, language, uploaded_source, directory)
    fallback = swap_fallback_info(refreshed)
    final = {'job_id': job_id, 'ticket': ticket, 'segments': segments, 'path': str(out),
             'sha256': sha256_file(out), 'bgm_restored': restored,
             'swap_models': fallback['models'], 'happywan_fallback': fallback['happywan']}
    checkpoint.put('selective', 'final', final)
    return final
