"""Resume additional translation languages on the original demand and Replica job."""

import json
from itertools import product

from ua_workflows.replica_pool_languages import target_languages
from ua_workflows.replica_pool_scheduler import input_signature
from ua_workflows.replica_pool_state import sha256_file
from ua_workflows.replica_studio_api import ReplicaError, identifier, save_private
from ua_workflows.replica_translation import translate_many, translation_input


def translation_attachments(fields):
    return [{key: item[key] for key in ('file_token', 'name', 'size')}
            for item in fields.get('复刻结果') or []]


def source_signature(row):
    fields = {**row['fields'], '目标语言': None, '目标语言（单选）': None}
    return input_signature({**row, 'fields': fields})


def requested_languages(row, language_codes):
    names = target_languages(row['fields'])
    if not names or any(name not in language_codes for name in names):
        return []
    return list(dict.fromkeys(language_codes[name] for name in names))


def legacy_matches(row, legacy, language_codes):
    if legacy.get('source_signature'):
        return legacy['source_signature'] == source_signature(row)
    if legacy.get('signature') == input_signature(row):
        return True
    original = next((name for name, code in language_codes.items() if code == legacy.get('language')), None)
    if not original:
        return False
    fields = row['fields']
    for multi, single in product((fields.get('目标语言'), None, [], original, [original]),
                                 (fields.get('目标语言（单选）'), None, original)):
        previous = {**fields, '目标语言': multi, '目标语言（单选）': single}
        if (requested_languages({**row, 'fields': previous}, language_codes)[:1] == [legacy['language']]
                and input_signature({**row, 'fields': previous}) == legacy.get('signature')):
            return True
    return False


def proves_legacy_delivery(runner, rid, progress, attachments):
    if not progress.get('final'):
        return False
    for path in (runner.dir / 'deliveries' / rid).glob('*.json'):
        journal = json.loads(path.read_text())
        if journal.get('phase') not in {'complete', 'write_intent', 'write_unknown'}:
            continue
        identities = journal.get('identity') or []
        receipts = journal.get('attachments') or []
        if len(identities) != 1 or len(receipts) != 1:
            continue
        item = identities[0]
        expected = {'file_token': receipts[0].get('file_token'), 'name': item.get('name'), 'size': item.get('size')}
        if item.get('sha256') == progress['final']['sha256'] and expected in attachments:
            return True
    return False


def check_source(runner, row, legacy):
    job = identifier(legacy['job_id'])
    attachments = row['fields'].get('原视频') or []
    if attachments:
        if len(attachments) != 1:
            raise ReplicaError('checkpoint_conflict', '原视频附件发生变化')
        source = runner.download(attachments[0], runner.source_path(attachments[0]))
        digest = sha256_file(source)
        uploads = runner.ck.data.get('uploads', {})
        if not any(entry.get('stage') == 'uploaded' and entry.get('ids') == [job]
                   and (entry.get('identity') or {}).get('sha256') == digest for entry in uploads.values()):
            raise ReplicaError('checkpoint_conflict', '原视频与 Replica 上传回执无法匹配')
    elif not legacy.get('linked_source') or runner.translation_link_binding(row, job) != legacy['linked_source']:
        raise ReplicaError('checkpoint_conflict', '关联母版与原 Replica 任务无法匹配')
    return job


def advance(runner, row, legacy, path, language_codes, display_name):
    """Poll or deliver saved requests, then append only missing languages to an idle job."""
    rid = row['record_id']
    selected = requested_languages(row, language_codes)
    if not selected:
        return
    state = json.loads(path.read_text()) if path.exists() else None
    if state and not state.get('pending_delivery') and set(selected) <= set(state['delivered']):
        return
    if (legacy.get('account_id') != runner.auth['account_id'] or legacy.get('record_id') != rid
            or not legacy_matches(row, legacy, language_codes)):
        raise ReplicaError('checkpoint_conflict', '只能在原视频和原 Replica 回执匹配时补译')
    job = check_source(runner, row, legacy)
    live = runner.check_claim()
    attachments = translation_attachments(live['fields'])
    if state is None:
        if attachments and not proves_legacy_delivery(runner, rid, legacy, attachments):
            raise ReplicaError('checkpoint_conflict', '原成品缺少匹配的回填回执')
        if not attachments:
            old_receipts = (runner.dir / 'deliveries' / rid).glob('*.json')
            if any(json.loads(p.read_text()).get('phase') not in {'complete'} for p in old_receipts):
                raise ReplicaError('result_unknown', '原成品的上传或回填回执待核对')
        state = {'record_id': rid, 'account_id': runner.auth['account_id'], 'job_id': job,
                 'source_signature': source_signature(row), 'delivered': [legacy['language']] if attachments else []}
        save_private(path, state)
    if (state['record_id'] != rid or state['account_id'] != runner.auth['account_id'] or state['job_id'] != job
            or state['source_signature'] != source_signature(row)):
        raise ReplicaError('checkpoint_conflict', '补译断点与原需求不符')

    def deliver(pending):
        files = []
        for language in pending['languages']:
            file_path = path.parent / f'{language}.json'
            files.append(runner.translation_file(json.loads(file_path.read_text())['final']))
        runner.deliver_swap(rid, files, pending['names'], pending['note'], preserve=pending['preserve'])
        state['delivered'].extend(pending['languages'])
        state.pop('pending_delivery')
        save_private(path, state)

    if state.get('pending_delivery'):
        deliver(state['pending_delivery'])
        return

    # The prior language may still be running when an operator edits the cell.
    # Keep its original authorization and finish it from the original receipt.
    wanted = list(dict.fromkeys([legacy['language'], *selected]))
    remaining = [lang for lang in wanted if lang not in state['delivered']]
    if not remaining:
        return
    platform = runner.translation_job(job)
    known = runner.ck.get('translations', job) or {}
    attempts_by_language = {}
    for attempt in known.get('attempts', []):
        for lang in attempt.get('options', {}).get('languages', []):
            attempts_by_language.setdefault(lang, []).append(attempt)

    ready = []
    for lang in remaining:
        attempts = attempts_by_language.get(lang, [])
        if not attempts:
            continue
        if len(attempts) != 1 or attempts[0].get('stage') not in {'accepted', 'complete'}:
            # A request with an unknown outcome must be left for read-only reconciliation.
            continue
        try:
            runner.read_pool_translation(job, lang)
        except ReplicaError as error:
            if error.code == 'translation_pending':
                continue
            raise
        ready.append(lang)

    if ready:
        names = []
        for lang in ready:
            part = path.parent / f'{lang}.json'
            item = json.loads(part.read_text()) if part.exists() else {'job_id': job, 'language': lang}
            if item.get('job_id') != job or item.get('language') != lang:
                raise ReplicaError('checkpoint_conflict', '语言成品与原任务不符')
            if not part.exists() and lang == legacy['language']:
                item.update({key: legacy[key] for key in ('story', 'final', 'cta_language', 'video_file') if key in legacy})
                save_private(part, item)
            runner.prepare_pool_translation(row, lang, part, item, resume_only=True,
                                            tag=f'{rid}-{lang}', announce=False)
            names.append(f'{display_name}_{lang}.mp4')
        pending = {'languages': ready, 'names': names, 'preserve': attachments,
                   'note': f'已追加译制成品（{"、".join(ready)}）。原任务 {job[:8]}。'}
        state['pending_delivery'] = pending
        save_private(path, state)
        deliver(pending)
        return

    if not translation_input(platform, input_mode='original')['ready']:
        return
    source_language = (platform.get('translation') or {}).get('source_language')
    remaining = [lang for lang in remaining if lang != source_language]
    if not remaining:
        return
    if any(lang in attempts_by_language for lang in remaining):
        # Wait for accepted languages or retain an unknown/rejected receipt for review.
        return
    present = (platform.get('translation') or {}).get('languages') or {}
    if any(lang in present for lang in remaining):
        raise ReplicaError('result_unknown', 'Replica 已有该语言但本行缺少可核对回执')
    runner.refresh_translation_session()
    live = runner.check_claim()
    if translation_attachments(live['fields']) != attachments:
        raise ReplicaError('checkpoint_conflict', '补译提交前原附件变化')
    runner.put(runner.pool_table, rid, {'复刻状态': '翻译中',
                                       '执行说明': f'正在追加译制（{"、".join(remaining)}）。'})
    runner.check_claim()
    result = translate_many(runner.api, [job], runner.ck, remaining, parts=('text', 'voice'),
                            input_mode='original', trim={'remove_cta': True, 'remove_gameplay': False})['results'][0]
    print('  原行补译', rid, job, ','.join(remaining), result['code'], flush=True)
