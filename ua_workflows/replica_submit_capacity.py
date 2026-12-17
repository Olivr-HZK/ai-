"""Coordinate Replica dispatch across enrolled workers sharing one account."""
from contextlib import contextmanager
import fcntl
import hashlib
import json
import re

from .shared.config import DATA_DIR

CAPACITY = DATA_DIR / 'deployment' / 'replica-submit-capacity.json'
ACTIONS = re.compile(r'/api/jobs/(?P<job>[A-Za-z0-9_-]+)/actions/(?P<action>analyze|logo_replace|translate|videos|export)')


def load_capacity(account, *, required=False, path=None):
    try:
        settings = json.loads((path or CAPACITY).read_text())
    except FileNotFoundError:
        if required:
            raise ValueError('周监听启用前须核准所有共享账号提交入口和容量')
        return None
    limit = settings.get('accounts', {}).get(account)
    if type(limit) is int and 1 <= limit <= 30:
        return limit
    if required or limit is not None:
        raise ValueError('Replica 共享账号没有有效的已批准容量')
    return None


def is_dispatch(method, path):
    return method == 'POST' and (path == '/api/jobs' or ACTIONS.fullmatch(path) is not None)


def current_action(path):
    match = ACTIONS.fullmatch(path)
    return match.groupdict() if match else {'job': None, 'action': 'analyze'}


def prune(api, reservations):
    from .replica_studio_api import BUSY, ReplicaError, step_state
    kept = []
    for entry in reservations:
        if entry['job'] is None:
            try:
                value = api.upload_status(entry['upload_id'])
            except ReplicaError as error:
                if error.code == 'result_unknown':
                    kept.append(entry)
                    continue
                raise
            entry = {**entry, 'job': value['ids'][0]}
        job = api.job(entry['job'])
        action = entry['action']
        expected_action = {'videos': ('videos', 'video_generation'), 'export': ('export',)}
        matches = job.get('last_action') in expected_action.get(action, (action,))
        status = job.get('status')
        if (matches and job.get('revision') is not None and job['revision'] != entry['prior_revision']
                and status and status not in BUSY and not (job.get('dashboard') or {}).get('running')):
            if action == 'analyze':
                settled = step_state(job, 'analysis') in ('ready', 'error')
            elif action == 'logo_replace':
                settled = step_state(job, 'logo') in ('ready', 'review', 'error')
            elif action == 'translate':
                tracks = (job.get('translation') or {}).get('languages') or {}
                settled = all(tracks.get(lang, {}).get('status') in ('completed', 'failed', 'error')
                              for lang in entry.get('languages', [])) and bool(entry.get('languages'))
            else:
                settled = status in {'done', 'completed', 'error', 'failed', 'interrupted'}
            if settled:
                continue
        kept.append(entry)
    return kept


@contextmanager
def account_dispatch(api, path, headers, body=None):
    from .replica_studio_api import ReplicaError, save_private
    if not api.account:
        yield None
        return
    limit = load_capacity(api.account, required=getattr(api, 'require_shared_capacity', False))
    if limit is None:
        yield None
        return
    identity = hashlib.sha256(api.account.encode()).hexdigest()
    root = CAPACITY.parent / 'replica-submit-capacity'
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    path_state = root / (identity + '.json')
    with (root / (identity + '.lock')).open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ReplicaError('temporarily_rejected', '共享 Replica 账号正派发其他任务', retry_after=15) from None
        values = json.loads(path_state.read_text()) if path_state.exists() else []
        slots = prune(api, values)
        save_private(path_state, slots)
        active = api.task_history('active')['tasks']
        # Count active platform tasks and durable reservations conservatively.
        active_jobs = {task.get('job_id') for task in active if isinstance(task, dict)}
        if len(active) + sum(slot['job'] is None or slot['job'] not in active_jobs for slot in slots) >= limit:
            raise ReplicaError('temporarily_rejected', '共享 Replica 账号已达核准容量', retry_after=30)
        intent = current_action(path)
        if intent['job'] and any(slot['job'] == intent['job'] for slot in slots):
            raise ReplicaError('temporarily_rejected', '原 Replica 任务的派发结果仍待核对', retry_after=30)
        intent['prior_revision'] = api.job(intent['job']).get('revision') if intent['job'] else None
        if intent['job'] and intent['prior_revision'] is None:
            raise ReplicaError('read_failed', 'Replica 任务缺当前版本，未派发')
        intent['upload_id'] = (headers or {}).get('X-Replica-Upload-Id')
        if intent['action'] == 'translate':
            intent['languages'] = (body or {}).get('languages', [])
        if not intent['job'] and not re.fullmatch(r'[a-f0-9]{32}', intent['upload_id'] or ''):
            raise ReplicaError('invalid_upload_id', '共享账号派发需要明确的上传标识')
        save_private(path_state, slots + [intent])
        try:
            yield intent
        except ReplicaError as error:
            if error.code in {'authentication_required', 'account_changed', 'permission_denied',
                              'rate_limited', 'temporarily_rejected', 'unsupported_endpoint',
                              'unsupported_action', 'confirmation_required'}:
                save_private(path_state, slots)
            raise
        else:
            save_private(path_state, slots + [intent])
