"""Review a paused Replica row once and hand verified audio to the normal listener."""
import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import plistlib
import re
import subprocess
import sys
import time
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.replica_pool_run import APP, MAIN, POOL, link_ids, pool_rows, row_receipts
from ua_workflows.replica_audio import verified_audio_cache
from ua_workflows.replica_pool_scheduler import (
    acquire, group_lock_path, has_role_selection, input_signature, record_lock_path, scalar,
)
from ua_workflows.replica_pool_state import sha256_file
from ua_workflows.replica_studio_api import save_private
from ua_workflows.social_chat_browser_daily import Feishu


POOL_PATH = f'bitable/v1/apps/{APP}/tables/{POOL}'
PAUSED = '需人工处理'
RESUME = '未启动'
REASONS = {
    '分离后无法核对全部关键对白，需试听确认。': 'dialogue_changed',
    '人声轨有原对白之外的连续词句，可能混入歌词，需试听确认。': 'unexpected_vocals',
}
STOP_RECEIPTS = ('uploads', 'video_swaps', 'portraits', 'swap_selections')


def read_json(path):
    return json.loads(path.read_text())


def pause_reason(row):
    fields = row['fields']
    note = scalar(fields.get('执行说明'))
    if (scalar(fields.get('需求类型')) != '替换人物' or scalar(fields.get('需求状态')) != '已验收'
            or scalar(fields.get('复刻状态')) != PAUSED or has_role_selection(row)
            or fields.get('复刻结果') or any(fields.get(k) for k in ('Replica任务ID', '复刻任务ID', '任务ID'))):
        return None
    for text, code in REASONS.items():
        if note.startswith(f'上传前音频检查暂停。{text}'):
            suffix = note.removeprefix(f'上传前音频检查暂停。{text}')
            if not suffix and code == 'dialogue_changed':
                return code, text, []
            if not re.fullmatch(r'需核对 \d+(?:\.\d+)?[–-]\d+(?:\.\d+)?(?:、\d+(?:\.\d+)?[–-]\d+(?:\.\d+)?)* 秒。', suffix):
                return None
            windows = [[float(a), float(b)] for a, b in re.findall(r'(\d+(?:\.\d+)?)[–-](\d+(?:\.\d+)?)', suffix)]
            return code, text, windows
    return None


def source_for(row, job, pool, fe):
    """Resolve a previously downloaded direct source or a still-current saved master."""
    fields = row['fields']
    videos = fields.get('原视频') or []
    original = Path(job['source_path']).resolve()
    if not original.is_relative_to((pool / 'sources').resolve()) or sha256_file(original) != job['video_key']:
        raise ValueError('调度源视频与原领取哈希不匹配')

    def matches(attachment):
        return (original.parent.name == hashlib.sha256(attachment['file_token'].encode()).hexdigest()
                and original.name == Path(attachment['name']).name and original.stat().st_size == attachment['size'])

    if len(videos) == 1 and matches(videos[0]):
        return original
    links = link_ids(fields.get('关联原素材'))
    if videos or len(links) != 1:
        raise ValueError('当前原视频身份无法核对')
    master = fe.call('GET', f'bitable/v1/apps/{APP}/tables/{MAIN}/records/{links[0]}')['record']['fields']
    originals = master.get('竞品素材（图片/视频/Playable）去除男频') or []
    files = master.get('复刻母版') or []
    if (not originals or not matches(originals[0]) or len(files) != 1
            or scalar(master.get('母版状态')) != '已换好' or not scalar(master.get('母版任务ID'))):
        raise ValueError('关联行没有可核验的既有母版')
    local = (pool / 'masters' / f'{original.parent.name[:16]}.mp4').resolve()
    if not local.is_relative_to((pool / 'masters').resolve()) or local.stat().st_size != files[0]['size']:
        raise ValueError('关联母版本地文件身份不匹配')
    digest = hashlib.sha256()
    with fe.session.get(files[0]['url'], timeout=(15, 60), stream=True) as response:
        response.raise_for_status()
        for block in response.iter_content(1024 * 1024):
            digest.update(block)
    if digest.hexdigest() != sha256_file(local):
        raise ValueError('当前关联母版与原本地文件内容不符')
    return local


def assert_before_dispatch(row, job, source, pool, code, text):
    rid = row['record_id']
    if (job['phase'] != 'settled' or not job.get('seen_blocked') or job['signature'] != input_signature(row)
            or 'run_id' not in job):
        raise ValueError('暂停行与原领取不匹配')
    tagged = f"{rid}-{job['run_id']}"
    result = read_json(pool / 'scheduler' / 'results' / f'{tagged}.json')
    worker_note = (pool / 'scheduler' / 'worker-logs' / f'{tagged}.log').read_text()
    if (result.get('phase') != 'finished' or result.get('outcome') != 'manual'
            or result.get('record_id') != rid or scalar(row['fields'].get('执行说明')) not in worker_note):
        raise ValueError('缺少匹配的上传前人工暂停回执')
    digest = sha256_file(source)
    key = digest[:16]
    pin = read_json(pool / 'scheduler' / 'account.json')['account_id']
    checkpoint = read_json(pool / 'row-checkpoints' / f'{rid}.json')
    bindings = checkpoint.get('media_binding', {})
    if checkpoint.get('account_id') != pin or not any(item.get('video') == key for item in bindings.values()):
        raise ValueError('本地视频与原换人音频检查不匹配')
    receipts = [checkpoint, *row_receipts(pool, rid),
                *(read_json(p) for p in (pool / 'ck').glob(f'{key}*.json'))]
    if (any(any(receipt.get(k) for k in STOP_RECEIPTS) for receipt in receipts)
            or (pool / 'jobs' / f'{key}.json').exists()
            or any((pool / 'finals').glob(f'{rid[-8:]}*.json'))
            or any((pool / 'deliveries' / rid).glob('*.json'))
            or any((pool / 'selective-sources').glob(f'{rid}-*.json'))):
        raise ValueError('已有上传、生成或交付证据，交给原回执核对')
    start, end = job.get('started_at', 0), job.get('finished_at', time.time())
    for path in (pool / 'errors').glob('*.json'):
        if start - 1 <= path.stat().st_mtime <= end + 1:
            error = read_json(path)
            if (error.get('record_id') == rid and error.get('error') == text
                    and error.get('display') == scalar(row['fields'].get('执行说明'))):
                return digest
    raise ValueError(f'缺少当前音频错误的单条证据（{code}）')


def read_current(fe, rid):
    # Use the same raw record shape as the scheduler when computing its signature.
    reader = SimpleNamespace(pool_table=POOL, test_record=None, fe=fe.call)
    return next((row for row in pool_rows(reader) if row['record_id'] == rid), None)


def resume_fields(fe):
    fields = {f['field_name']: f for f in fe.listing(f'{POOL_PATH}/fields')}
    status = fields['复刻状态']
    if (status.get('type') != 3 or fields['执行说明'].get('type') != 1
            or RESUME not in {o['name'] for o in status.get('property', {}).get('options', [])}):
        raise ValueError('需求池恢复状态或执行说明字段结构已变化')


def live_check(fe, initial, old_job, source, pool, code, reason):
    rid = initial['record_id']
    row = read_current(fe, rid)
    job = read_json(pool / 'scheduler' / 'records' / f'{rid}.json')
    if (not row or pause_reason(row) != pause_reason(initial) or job['run_id'] != old_job['run_id']
            or row.get('last_modified_time') != initial.get('last_modified_time')
            or source_for(row, job, pool, fe) != source):
        raise ValueError('验收、素材、执行状态或原领取已变化')
    return assert_before_dispatch(row, job, source, pool, code, reason)


def apply_review(fe, row, job, source, pool, journal, result, code, reason):
    rid = row['record_id']
    saved = read_json(journal)
    digest = saved['source_sha256']
    review = Path(result['reviewed'])
    manifest = verified_audio_cache(Path(result['manifest']['directory']))
    if (not review.is_relative_to(journal.parent) or manifest['master_sha256'] != digest
            or sha256_file(review) != manifest['policy']['separator_identity']['reviewed_vocals_sha256']
            or manifest['validation']['audio_preflight'] != 'dialogue_only'):
        raise ValueError('修订音轨或校验回执身份不匹配')
    resume_fields(fe)
    if live_check(fe, row, job, source, pool, code, reason) != digest:
        raise ValueError('校验后原音轨哈希发生变化')
    destination = pool / 'audio-reviewed' / f'{digest}.wav'
    destination.parent.mkdir(exist_ok=True)
    # Never replace an independently reviewed track.
    if not destination.exists():
        os.link(review, destination)
    if sha256_file(destination) != sha256_file(review):
        raise ValueError('已有不同的人工复核音轨，保留原音轨')
    fields = {'复刻状态': RESUME, '执行说明': 'Codex 已修订失败片段，原对白及时间轴校验通过，等待监听领取。'}
    saved.update(status='write_intent', fields=fields, manifest_sha256=manifest['manifest_sha256'])
    save_private(journal, saved)
    try:
        result = fe.call('PUT', f'{POOL_PATH}/records/{rid}', json={'fields': fields})
        record = result.get('record') or {}
        if record.get('record_id') != rid or any(record.get('fields', {}).get(k) != v for k, v in fields.items()):
            raise RuntimeError('写入响应的记录或字段未确认')
        saved.update(status='accepted')
        save_private(journal, saved)
    except Exception as error:
        saved.update(status='write_unknown', error_type=type(error).__name__)
        save_private(journal, saved)
    return reconcile(fe, rid, pool, journal)


def reconcile(fe, rid, pool, journal):
    saved = read_json(journal)
    try:
        row = fe.call('GET', f'{POOL_PATH}/records/{rid}')['record']
        fields = row['fields']
        exact = all(scalar(fields.get(k)) == v for k, v in saved['fields'].items())
        job = read_json(pool / 'scheduler' / 'records' / f'{rid}.json')
        advanced = (saved['status'] == 'accepted' and job['run_id'] != saved['run_id']
                    and job.get('status_at_claim') == saved['fields']['复刻状态']
                    and job['signature'] == saved['signature'])
        if row.get('record_id') == rid and (exact or advanced):
            saved.update(status='released', readback={'status': scalar(fields.get('复刻状态')), 'exact': exact})
        else:
            saved.update(status='write_unknown')
    except Exception as error:
        saved['readback_error'] = type(error).__name__
    save_private(journal, saved)
    return saved['status']


def review_row(fe, row, pool, audits, environment):
    rid = row['record_id']
    pause = pause_reason(row)
    if pause is None:
        return '已无匹配的上传前音频暂停'
    code, reason, windows = pause
    path = pool / 'scheduler' / 'records' / f'{rid}.json'
    with ExitStack() as stack:
        fd = acquire(record_lock_path(pool, rid))
        if fd is None:
            return 'busy'
        stack.callback(os.close, fd)
        job = read_json(path)
        fd = acquire(group_lock_path(pool, job['video_key']))
        if fd is None:
            return 'busy'
        stack.callback(os.close, fd)
        if (row.get('last_modified_time') or 0) <= 0:
            raise ValueError('缺少本行修改时间')
        source = source_for(row, job, pool, fe)
        digest = assert_before_dispatch(row, job, source, pool, code, reason)
        work = audits / rid / digest
        journal = work / 'attempt.json'
        if journal.is_file():
            saved = read_json(journal)
            if saved['status'] in {'write_intent', 'write_unknown', 'accepted'}:
                return reconcile(fe, rid, pool, journal)
            if saved['status'] == 'verified' and saved['run_id'] == job['run_id'] and saved['signature'] == job['signature']:
                return apply_review(fe, row, job, source, pool, journal, saved['result'], code, reason)
            return saved['status']
        work.mkdir(mode=0o700, parents=True, exist_ok=True)
        entry = {'record_id': rid, 'source_sha256': digest, 'run_id': job['run_id'],
                 'signature': job['signature'], 'first_attempt_at': time.time(), 'status': 'attempting',
                 'reason': reason, 'code': code, 'windows_seconds': windows}
        save_private(journal, entry)
        command = [environment['REPLICA_POOL_AUDIO_PYTHON'], str(Path(__file__).with_name('replica_pool_audio.py')),
                   'repair', '--source', str(source), '--work-dir', str(work), '--code', code,
                   '--windows-seconds', json.dumps(windows), '--whisper-model', environment['REPLICA_POOL_AUDIO_WHISPER'],
                   '--demucs-checkpoint', environment['REPLICA_POOL_AUDIO_DEMUCS']]
        fd = acquire(pool / 'locks' / 'audio-worker.lock')
        if fd is None:
            journal.unlink()
            return 'busy'
        try:
            process = subprocess.run(command, env={**os.environ, 'HF_HUB_OFFLINE': '1'},
                                     capture_output=True, text=True, timeout=600)
        except (OSError, subprocess.TimeoutExpired) as error:
            save_private(journal, {**entry, 'status': 'still_needs_review', 'local_error': type(error).__name__})
            return 'still_needs_review'
        finally:
            os.close(fd)
        if process.returncode:
            save_private(journal, {**entry, 'status': 'still_needs_review', 'local_error': process.stderr[-1200:]})
            return 'still_needs_review'
        result = json.loads(process.stdout)
        entry.update(status=result['status'], result=result)
        save_private(journal, entry)
        if result['status'] != 'verified':
            return result['status']
        return apply_review(fe, row, job, source, pool, journal, result, code, reason)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--record', action='append', default=[])
    args = parser.parse_args()
    fe = Feishu()
    pool = Path('data/replica-pool-run').resolve()
    audits = Path('data/runtime/replica-pool-monitor/audio-fallback').resolve()
    launcher = Path.home() / 'Library/LaunchAgents/com.oliver.replica-swap-pool.plist'
    environment = plistlib.loads(launcher.read_bytes())['EnvironmentVariables']
    for journal in audits.glob('*/*/attempt.json'):
        saved = read_json(journal)
        rid = saved['record_id']
        if (saved['status'] in {'write_intent', 'write_unknown', 'accepted'}
                and (not args.record or rid in args.record)):
            fd = acquire(record_lock_path(pool, rid))
            if fd is not None:
                try:
                    print(json.dumps({'record_id': rid, 'status': reconcile(fe, rid, pool, journal)},
                                     ensure_ascii=False), flush=True)
                finally:
                    os.close(fd)
    for row in fe.listing(f'{POOL_PATH}/records'):
        rid = row['record_id']
        if (args.record and rid not in args.record) or not pause_reason(row):
            continue
        try:
            result = review_row(fe, read_current(fe, rid), pool, audits, environment)
        except (KeyError, TypeError, ValueError, OSError, RuntimeError) as error:
            result = f'保留人工状态（{error if type(error) is ValueError else type(error).__name__}）'
        print(json.dumps({'record_id': rid, 'name': scalar(row['fields'].get('需求名称')),
                          'status': result}, ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
