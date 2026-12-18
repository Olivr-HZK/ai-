"""Bounded process scheduling; actual source bytes define serialization groups."""
from concurrent.futures import ThreadPoolExecutor
import fcntl
import hashlib
import json
import os
from pathlib import Path
import time
import uuid

from ua_workflows.replica_studio_api import save_private
from ua_workflows.replica_pool_state import v2_source_reserved
from ua_workflows.replica_role_selection import ROLE_SELECTION_FIELD
from ua_workflows.replica_products import has_selected_product

BUSY = {'换人中', '翻译中', '拼接中', '换Logo中'}
WAITING_FOR_CAST_INPUT = '待用户输入'
BLOCKED = BUSY | {'已完成', '待补充信息', WAITING_FOR_CAST_INPUT, '需人工处理', '失败'}


def scalar(value):
    if isinstance(value, list):
        return '、'.join(x.get('text', '') if isinstance(x, dict) else str(x) for x in value)
    return value or ''


def has_role_selection(row):
    fields = row['fields']
    return scalar(fields.get('需求类型')) == '替换人物' and bool(fields.get(ROLE_SELECTION_FIELD))


def uses_v2(row):
    fields = row['fields']
    return (has_role_selection(row) or scalar(fields.get('换人模式')) == '指定角色'
            or bool(scalar(fields.get('分析版本'))))


def supported_row(row, selective=False):
    return not uses_v2(row) or (selective and has_role_selection(row))


def eligible(row, selective=False):
    f = row['fields']
    return (supported_row(row, selective) and scalar(f.get('需求类型')) == '替换人物'
            and scalar(f.get('需求状态')) == '已验收'
            and scalar(f.get('复刻状态')) not in BLOCKED)


def input_signature(row):
    f = row['fields']
    values = {k: f.get(k) for k in ('需求类型', '关联原素材', '目标语言', '目标语言（单选）', '换人角色')}
    if f.get('产品') not in (None, '', 'afizzy'):
        values['产品'] = f['产品']
    if has_role_selection(row):
        selected = f[ROLE_SELECTION_FIELD]
        values[ROLE_SELECTION_FIELD] = (sorted(selected) if isinstance(selected, list)
                                        and all(isinstance(sid, str) for sid in selected) else selected)
    for key in ('原视频', '人物参考图'):
        values[key] = [{k: a.get(k) for k in ('file_token', 'name', 'size')}
                       for a in f.get(key) or []]
    return hashlib.sha256(json.dumps(values, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def claimed_row(row, signature, portraits, selective=False):
    """Keep live approval/status, but bind the claim to its original reference files."""
    if not row or not supported_row(row, selective):
        return None
    if input_signature(row) == signature:
        return row
    if portraits is None or has_role_selection(row):
        return None
    frozen = {**row, 'fields': {**row['fields'], '人物参考图': portraits}}
    return frozen if input_signature(frozen) == signature else None


def record_lock_path(root, rid):
    return Path(root) / 'locks' / ('record-' + hashlib.sha256(rid.encode()).hexdigest() + '.lock')


def group_lock_path(root, key):
    return Path(root) / 'locks' / ('source-' + hashlib.sha256(key.encode()).hexdigest() + '.lock')


def acquire(path):
    path = Path(path); path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    return fd


def held(path):
    fd = acquire(path)
    if fd is None:
        return True
    os.close(fd)
    return False


def finished_phase(path):
    if not path.exists():
        return 'orphaned'
    try:
        phase = json.loads(path.read_text()).get('phase')
        if phase in {'superseded', 'orphaned', 'connection_wait'}:
            return phase
        return 'quarantined' if phase in {'uncertain', 'quarantined'} else 'settled'
    except (ValueError, OSError):
        return 'quarantined'


class PoolScheduler:
    def __init__(self, root, scan, prepare, launch, *, max_workers=3, clock=time.time, preparers=None, review_change=None, report_unowned=None, report_wait=None, can_launch=None, selective=False, require_product=False):
        if not 1 <= max_workers <= 8:
            raise ValueError('parallel workers must be between 1 and 8')
        self.root = Path(root)
        self.folder = self.root / 'scheduler'
        (self.folder / 'records').mkdir(parents=True, exist_ok=True)
        self.scan, self.prepare, self.launch = scan, prepare, launch
        self.review_change = review_change
        self.report_unowned = report_unowned
        self.report_wait = report_wait
        self.can_launch = can_launch
        self.limit, self.clock = max_workers, clock
        self.selective = selective
        self.require_product = require_product
        self.jobs = {p.stem: json.loads(p.read_text()) for p in (self.folder / 'records').glob('*.json')}
        self.processes, self.preparing, self.ready = {}, {}, {}
        self.preparers = preparers or ThreadPoolExecutor(max_workers=2, thread_name_prefix='pool-source')

    def save(self, rid, job):
        self.jobs[rid] = job
        save_private(self.folder / 'records' / (rid + '.json'), job)

    def adopt(self, row, video_key):
        """Explicit migration of a previously confirmed active row, never a reset."""
        rid = row['record_id']
        if rid in self.jobs:
            raise ValueError('Existing scheduler ownership must not be replaced')
        self.save(rid, {'record_id': rid, 'signature': input_signature(row), 'video_key': video_key,
                        'phase': 'orphaned', 'adopted': True, 'at': self.clock()})

    def result_path(self, rid, run_id):
        return self.folder / 'results' / (rid + '-' + run_id + '.json')

    def tick(self):
        now = self.clock()
        for rid, process in list(self.processes.items()):
            if process.poll() is not None:
                job = self.jobs[rid]
                result = self.result_path(rid, job['run_id'])
                phase = finished_phase(result)
                self.save(rid, {**job, 'phase': phase, 'exit_code': process.returncode, 'finished_at': now,
                                'retry_at': now + 60 if phase == 'connection_wait' else 0})
                del self.processes[rid]
        rows = {row['record_id']: row for row in self.scan()}
        active_groups = {}
        for rid, job in list(self.jobs.items()):
            if held(record_lock_path(self.root, rid)):
                active_groups[job.get('video_key', 'unknown-' + rid)] = rid
            elif job['phase'] in {'running', 'launch_intent'} and rid not in self.processes:
                result = self.result_path(rid, job['run_id'])
                self.save(rid, {**job, 'phase': finished_phase(result)})
            row = rows.get(rid)
            if row and supported_row(row, self.selective) and not eligible(row, self.selective) and scalar(row['fields'].get('复刻状态')) not in BUSY:
                phase = self.jobs[rid]['phase']
                terminal = scalar(row['fields'].get('复刻状态')) in {'已完成', '失败'}
                unresolved = phase in {'orphaned', 'quarantined'} and not terminal
                self.save(rid, {**self.jobs[rid], 'seen_blocked': True,
                                'phase': 'quarantined' if unresolved else 'settled'})

        reserved = {job['video_key']: rid for rid, job in self.jobs.items()
                    if job.get('phase') in {'orphaned', 'quarantined', 'superseded', 'connection_wait'} and job.get('video_key')}

        for rid, (signature, future) in list(self.preparing.items()):
            if not future.done():
                continue
            del self.preparing[rid]
            try:
                self.ready[rid] = (signature, future.result())
            except Exception as error:
                job = self.jobs.get(rid, {})
                self.save(rid, {**job, 'record_id': rid, 'signature': job.get('signature', signature),
                                'phase': job.get('phase', 'prepare_wait'),
                                'prepare_error': type(error).__name__, 'retry_at': now + 30})

        paused_launch = {}
        ordered_rows = sorted(rows.items(), key=lambda item: item[0] not in reserved.values())
        for rid, row in ordered_rows:
            if (not supported_row(row, self.selective)
                    or (self.require_product and not has_selected_product(row['fields']))):
                self.ready.pop(rid, None)
                continue
            job = self.jobs.get(rid, {})
            if held(record_lock_path(self.root, rid)):
                continue
            status = scalar(row['fields'].get('复刻状态'))
            updated = row.get('last_modified_time', 0) / 1000
            if (not job and self.report_unowned and updated and now - updated >= 600
                    and status in BUSY and scalar(row['fields'].get('需求类型')) == '替换人物'
                    and scalar(row['fields'].get('需求状态')) == '已验收'):
                self.report_unowned(row)
                continue
            pending = job.get('phase') in {'orphaned', 'superseded', 'connection_wait', 'quarantined'}
            ready_to_run = eligible(row, self.selective)
            new_selection = status == '继续执行' and (job.get('seen_blocked')
                            or job.get('status_at_claim') != '继续执行' or job.get('phase') == 'superseded')
            if pending and not new_selection:
                original = claimed_row(row, job.get('signature'), job.get('portraits'), self.selective)
                if original is not None:
                    row = original
            signature = input_signature(row)
            recovery = (job.get('phase') in {'orphaned', 'quarantined'} and job.get('signature') == signature)
            allowed = ready_to_run or (recovery and job.get('phase') == 'orphaned' and scalar(row['fields'].get('复刻状态')) in BUSY
                                        and scalar(row['fields'].get('需求状态')) == '已验收')
            continuing = ready_to_run and scalar(row['fields'].get('复刻状态')) == '继续执行'
            newer = row.get('last_modified_time', 0) > job.get('table_modified', 0)
            acknowledged = job.get('seen_blocked') or newer
            if job.get('phase') == 'quarantined':
                allowed = continuing and acknowledged
            accepted = (scalar(row['fields'].get('需求状态')) == '已验收'
                        and scalar(row['fields'].get('需求类型')) == '替换人物')
            changed = (accepted and job.get('phase') in {'superseded', 'orphaned', 'quarantined', 'connection_wait'}
                       and job.get('signature') != signature and (status in BUSY or ready_to_run))
            if changed:
                allowed = self.review_change is not None and (continuing or job.get('portraits') is not None)
            elif job.get('phase') in {'superseded', 'connection_wait'}:
                allowed = ready_to_run or (accepted and status in BUSY)
                recovery = allowed and (job.get('phase') == 'superseded' or job.get('recover', False))
            if not allowed:
                continue
            if (job.get('phase') == 'settled' and job.get('signature') == signature
                    and not (job.get('seen_blocked') or (continuing and newer))):
                continue  # Do not replay a stale pre-completion table snapshot.
            if job.get('retry_at', 0) > now:
                continue
            if self.can_launch is not None:
                launch_ok, pause_reason = self.can_launch(row, now)
                if not launch_ok:
                    paused_launch.setdefault(pause_reason or 'paused', []).append(rid)
                    continue
            if rid in self.ready and self.ready[rid][0] != signature:
                del self.ready[rid]
            if rid not in self.ready:
                if rid not in self.preparing and len(self.preparing) < 2:
                    self.preparing[rid] = (signature, self.preparers.submit(self.prepare, row))
                continue
            info = self.ready[rid][1]
            key = info['video_key']
            owner = active_groups.get(key) or reserved.get(key)
            if owner and owner != rid:
                name = scalar(rows.get(owner, {}).get('fields', {}).get('需求名称')) or owner
                reason = '等待该记录回填完成' if key in active_groups else '等待该记录恢复或完成原任务核对'
                self.wait_note(row, f'同源排队：与「{name}」使用同一原视频，{reason}。')
                continue
            if len(active_groups) >= self.limit:
                if scalar(row['fields'].get('执行说明')).startswith('同源排队：'):
                    self.wait_note(row, '等待空闲并行名额。')
                continue
            if recovery and job.get('video_key') != key:
                self.save(rid, {**job, 'phase': 'settled', 'seen_blocked': False,
                                'error': 'source changed during recovery'})
                continue
            if key in active_groups:
                continue
            if changed:
                try:
                    reviewed = self.review_change(row, job)
                except Exception as error:
                    self.save(rid, {**job, 'prepare_error': type(error).__name__, 'retry_at': now + 30})
                    continue
                if not reviewed:
                    continue
            record_fd = acquire(record_lock_path(self.root, rid))
            if record_fd is None:
                continue
            group_fd = acquire(group_lock_path(self.root, key))
            if group_fd is None:
                os.close(record_fd)
                continue
            run_id = uuid.uuid4().hex
            try:
                if v2_source_reserved(self.root, key):
                    continue
                admission = {'record_id': rid, 'signature': signature, 'video_key': key,
                             'source_path': info.get('source_path'), 'phase': 'launch_intent',
                             'portraits': [a.copy() for a in row['fields'].get('人物参考图') or []],
                             'status_at_claim': status,
                             'recover': recovery, 'refresh': changed or (job.get('phase') == 'connection_wait' and status in BUSY), 'table_modified': row.get('last_modified_time', 0),
                             'run_id': run_id, 'started_at': now,
                             'result_path': str(self.result_path(rid, run_id))}
                self.save(rid, admission)
                # Child inherits BOTH locks. Parent death cannot release its claims.
                process = self.launch(row, admission, record_fd, group_fd)
                self.processes[rid] = process
                self.save(rid, {**admission, 'phase': 'running', 'pid': process.pid})
                active_groups[key] = rid
                del self.ready[rid]
            except Exception as error:
                if rid not in self.jobs or self.jobs[rid].get('run_id') != run_id:
                    raise
                if rid in self.processes:
                    active_groups[key] = rid
                self.save(rid, {**admission, 'phase': 'orphaned', 'retry_at': now + 30,
                                'error': type(error).__name__})
            finally:
                os.close(record_fd); os.close(group_fd)
        save_private(self.folder / 'status.json', {'at': now, 'max_workers': self.limit,
                     'active_groups': sorted(active_groups), 'preparing': list(self.preparing),
                     'reserved': reserved, 'ready': list(self.ready),
                     'waiting_for_selective_swap': [
                         rid for rid, row in rows.items() if has_role_selection(row) and not supported_row(row, self.selective)
                         and scalar(row['fields'].get('需求状态')) == '已验收'
                         and scalar(row['fields'].get('复刻状态')) not in {'已完成', '失败'}],
                     'paused_launch': paused_launch,
                     'processes': {rid: p.pid for rid, p in self.processes.items()}})

    def wait_note(self, row, note):
        if self.report_wait and eligible(row, self.selective) and scalar(row['fields'].get('执行说明')) != note:
            try:
                self.report_wait(row, note)
            except Exception as error:
                print('排队说明暂未确认', row['record_id'], type(error).__name__, flush=True)

    def close(self):
        self.preparers.shutdown(wait=False, cancel_futures=True)
