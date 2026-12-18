"""Periodic Replica listener health checks and delivery-only recovery."""

import argparse
import json
import os
from pathlib import Path
from ua_workflows.replica_products import has_selected_product, product_value
import plistlib
import re
import shutil
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import replica_pool_run as pool
from ua_workflows.replica_pool_state import v2_source_reserved
from ua_workflows.replica_studio_api import ReplicaAPI, ReplicaError, identifier, save_private
from ua_workflows.replica_swap import swap_status

LABEL = 'com.oliver.replica-pool-guard'
SWAP = 'replica-pool-run'
TRANSLATE = 'replica-pool-translate'
SERVICES = {'watch': 'com.oliver.replica-swap-pool', 'translation': 'com.oliver.replica-translate-pool',
            'bridge': 'com.oliver.replica-bridge'}
INTERVAL = 300
WARN_SPACE = 30 * 2**30
STOP_SPACE = 10 * 2**30
RETRY_DELAYS = (300, 900, 1800)
AUTH_CODES = {'authentication_required', 'account_changed', 'permission_denied', 'checkpoint_conflict'}
TEMPORARY = {'read_failed', 'rate_limited', 'temporarily_rejected', 'translation_cta_failed',
             'swap_download_exhausted'}
PENDING = {'write_intent', 'write_unknown', 'upload_intent', 'upload_unknown'}


class ReadOnlyReplica(ReplicaAPI):
    def request(self, method, path, **kwargs):
        if method != 'GET' and (method, path) != ('POST', '/api/jobs/download/files'):
            raise ReplicaError('confirmation_required', '守护任务不发送 Replica 写请求')
        return super().request(method, path, **kwargs)


class PoolReader:
    test_record = None
    pool_table = pool.POOL

    def __init__(self):
        self.feishu = pool.Feishu()

    def fe(self, method, path, **kwargs):
        return self.feishu.call(method, path, **kwargs)


def read_json(path):
    try:
        value = json.loads(path.read_text())
    except FileNotFoundError:
        return {}
    if not isinstance(value, dict):
        raise ValueError(f'无效的状态文件 {path.name}')
    return value


def file_signature(data):
    return tuple(data.get(key) for key in ('file_token', 'name', 'size'))


def matching_delivery(row, entry):
    fields = row['fields']
    identity = entry.get('identity') or []
    attachments = entry.get('attachments') or []
    live = fields.get('复刻结果') or []
    expected = [(ref.get('file_token'), item.get('name'), item.get('size'))
                for ref, item in zip(attachments, identity)]
    return (pool.text(fields.get('复刻状态')) == '已完成' and bool(expected)
            and len(identity) == len(attachments) == len(live)
            and all(token and name and type(size) is int and size > 0 for token, name, size in expected)
            and [file_signature(item) for item in live] == expected)


def health_service(label):
    domain = f'gui/{os.getuid()}/{label}'
    process = subprocess.run(['/bin/launchctl', 'print', domain], capture_output=True, text=True, timeout=10)
    if process.returncode:
        return 'unavailable'
    state = re.search(r'^\s*state = (.+)$', process.stdout, re.M)
    if not state:
        return 'unknown'
    if state[1] == 'running':
        return 'running'
    if state[1] == 'not running' and not re.search(r'^\s*pid = \d+', process.stdout, re.M):
        return 'stopped'
    return 'starting'


def start_stopped(label):
    if health_service(label) != 'stopped':
        return
    # Launchd owns service startup. Avoid replacing processes or loading a paused service.
    subprocess.run(['/bin/launchctl', 'kickstart', f'gui/{os.getuid()}/{label}'],
                   capture_output=True, timeout=15, check=True)


def alive(pid):
    if type(pid) is not int or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def latest_errors(root, active):
    errors = {}
    if not active:
        return errors
    for path in (root / 'errors').glob('*.json'):
        try:
            entry = read_json(path)
        except (OSError, ValueError):
            continue
        rid = entry.get('record_id')
        if rid in active and entry.get('at', 0) > errors.get(rid, {}).get('at', 0):
            errors[rid] = entry
    return errors


def recovery_error_code(error):
    code = getattr(error, 'code', None)
    if isinstance(error, pool.CommandFailure) and isinstance(error.payload, dict):
        code = error.payload.get('code')
    if str(error) == 'swap_download_exhausted':
        return 'swap_download_exhausted'
    return code or type(error).__name__


def transient_row(row, error):
    fields = row['fields']
    if (pool.text(fields.get('复刻状态')) != '需人工处理'
            or error.get('signature') not in (None, pool.input_signature(row))
            or not error.get('display') or pool.text(fields.get('执行说明')) != error['display']
            or row.get('last_modified_time', 0) / 1000 > error.get('at', 0) + 120):
        return False
    if error.get('signature') is None:
        return error.get('error') == 'swap_download_exhausted'
    return error.get('code') in TEMPORARY or error.get('error') == 'swap_download_exhausted'


def swap_receipt(root, rid, aid):
    confirmed = []
    for path in (root / 'ck').glob(f'{identifier(rid)[-8:]}*.json'):
        if path.stem != rid[-8:] and not path.stem.startswith(rid[-8:] + '-'):
            continue
        ck = read_json(path)
        if ck.get('account_id') != aid:
            continue
        for job, prior in ck.get('video_swaps', {}).items():
            receipt = prior.get('receipt') or {}
            if prior.get('stage') == 'confirmed' and receipt.get('id') == job and receipt.get('queue_ticket'):
                confirmed.append((identifier(job), path.stem, receipt['queue_ticket']))
    if len(confirmed) != 1:
        raise pool.MultiPersonUnsupported('没有可唯一归属本行的已确认换人票据')
    return confirmed[0]


def new_runner(root, reader, api, auth, auth_mode, row, fd):
    runner = pool.Runner(root, reader.feishu, api, auth, dry=False, auth_mode=auth_mode,
                         recover_confirmed=True, claim_fd=fd, selective=pool.has_role_selection(row))
    runner.delivery_only = True
    runner.product = product_value(row['fields'])
    runner.expected_signature = pool.input_signature(row)
    return runner


def recover_swap(root, runner, row, claim):
    rid = row['record_id']
    if claim.get('record_id') != rid:
        raise pool.MultiPersonUnsupported('等待核对原领取记录')
    if not re.fullmatch(r'[a-f0-9]{64}', claim.get('video_key') or ''):
        raise pool.MultiPersonUnsupported('原视频 SHA256 未确认')
    if v2_source_reserved(root, claim['video_key']):
        return False
    bound = pool.claimed_row(row, claim.get('signature'), claim.get('portraits'), runner.selective)
    if not bound:
        raise pool.MultiPersonUnsupported('当前记录与原领取输入不一致')
    group_fd = pool.acquire(pool.group_lock_path(root, claim['video_key']))
    if group_fd is None:
        return False
    try:
        evidence = pool.prepare_pool_source(bound, root, runner.auth)
        if evidence['video_key'] != claim['video_key']:
            raise pool.MultiPersonUnsupported('原素材已变化')
        job, tag, ticket = swap_receipt(root, rid, runner.auth['account_id'])
        current = runner.api.job(job)
        if current.get('id') != job or current.get('queue_ticket') != ticket:
            raise pool.MultiPersonUnsupported('共享任务未匹配原生成票据')
        phase, _ = swap_status(current)
        if phase in {'waiting', 'running'}:
            return False
        if phase != 'ready':
            raise pool.MultiPersonUnsupported('原换人任务尚无可核验成品')
        runner.expected_source_sha = claim['video_key']
        runner.expected_signature = claim['signature']
        runner.recovery_job, runner.recovery_tag = job, tag
        runner.run_row(bound)
    finally:
        os.close(group_fd)
    return True


def recover_translation(root, runner, row):
    rid, fields = row['record_id'], row['fields']
    path = root / 'translation-resume' / f'{identifier(rid)}.json'
    original = read_json(path)
    lang = pool.target_languages(fields)
    current = [pool.LANG[name] for name in lang if name in pool.LANG]
    if (not original or original.get('record_id') != rid or len(lang) != 1 or len(current) != 1
            or original.get('account_id') != runner.auth['account_id']
            or original.get('signature') != runner.expected_signature
            or original.get('language') != current[0]):
        raise pool.MultiPersonUnsupported('译制断点与原行、账号或目标语言不符')
    job = identifier(original['job_id'])
    videos = fields.get('原视频') or []
    if len(videos) == 1:
        video = runner.download(videos[0], runner.source_path(videos[0]))
        if not runner.translation_upload_matches(video, job):
            raise pool.MultiPersonUnsupported('译制任务与原附件的上传回执未匹配')
    elif not original.get('linked_source') or runner.translation_link_binding(row, job) != original['linked_source']:
        raise pool.MultiPersonUnsupported('关联素材缺少与原译制任务绑定的母版证据')
    filename = runner.read_pool_translation(job, current[0])
    runner.recovery_translation = (job, current[0], filename)
    if original.get('video_file') not in {None, filename}:
        raise pool.MultiPersonUnsupported('本地译制成品对应的平台文件已变化')
    existing = original.get('story') or original.get('final')
    if existing:
        runner.translation_file(existing)
    runner.run_row(row)
    return True


class Guard:
    def __init__(self, data, apply, *, now=None, require_product=False):
        self.data, self.apply = data, apply
        self.require_product = require_product
        self.now = time.time() if now is None else now
        self.path = data / 'replica-pool-guard' / 'status.json'
        self.previous = read_json(self.path)
        self.alerts = {}
        self.attempts_path = self.path.with_name('attempts.json')
        self.retries = read_json(self.attempts_path)
        self.stopped = {}
        self.actions = []
        self.health = {}

    def paused(self):
        return self.path.with_name('paused').exists()

    def alert(self, key, message, **details):
        self.alerts[key] = {'message': message, 'first_seen': self.previous.get('alerts', {}).get(
            key, {}).get('first_seen', self.now), **details}

    def save(self):
        result = {'at': self.now, 'mode': 'apply' if self.apply else 'observe', 'health': self.health,
                  'alerts': self.alerts, 'retries': self.retries, 'stopped': self.stopped,
                  'actions': self.actions}
        if self.apply:
            save_private(self.path, result)
        return result

    def inspect_services(self, can_start):
        for role, label in SERVICES.items():
            phase = health_service(label)
            self.health[role] = phase
            if phase == 'running':
                continue
            if phase == 'stopped':
                misses = 1 + self.previous.get('stopped', {}).get(role, 0)
                self.stopped[role] = misses
                if can_start and misses == 3 and not self.paused():
                    self.actions.append({'service': role, 'operation': 'kickstart'})
                    try:
                        start_stopped(label)
                    except (OSError, subprocess.SubprocessError):
                        self.alert(f'service:{role}', '现有 LaunchAgent 启动失败')
                        continue
            self.alert(f'service:{role}', '服务未运行或不可确认，核对 Mini 上的维护状态', phase=phase)
        heartbeats = {
            'swap-scan': (self.data / 'replica-pool-watch/state.json', 300),
            'swap-scheduler': (self.data / SWAP / 'scheduler/status.json', 300),
            'translation-scan': (self.data / TRANSLATE / 'guard-heartbeat.json', 420),
        }
        for role, (path, limit) in heartbeats.items():
            try:
                age = max(0, self.now - path.stat().st_mtime)
                snapshot = read_json(path)
                usable = not (role == 'translation-scan' and snapshot.get('phase') == 'connecting')
                busy = snapshot.get('phase') == 'working' and alive(snapshot.get('pid'))
            except (OSError, ValueError):
                age, usable, busy = None, False, False
            self.health[role] = 'working' if busy else 'fresh' if usable and age <= limit else 'stale'
            if self.health[role] == 'stale':
                self.alert(f'heartbeat:{role}', '监听扫描心跳未更新，核对进程与连接', seconds=age)

    def probe(self, name, mode, expected):
        try:
            if not expected:
                raise ReplicaError('account_changed', '缺少监听已绑定的 Replica 账号')
            api = ReadOnlyReplica.configured(auth_mode=mode, expected_account=expected)
            auth = api.authenticate()
            if auth.get('account_id') != expected:
                raise ReplicaError('account_changed', 'Replica 账号变化')
        except (OSError, ReplicaError) as error:
            code = getattr(error, 'code', 'read_failed')
            self.health[name] = code
            message = ('请人工核对原账号登录或权限' if code in AUTH_CODES else 'Replica 连接暂不可用，等待下轮只读探测')
            self.alert(f'connection:{name}', message, code=code)
            return None
        self.health[name] = 'ok'
        return api, auth

    def inspect_delivery(self, reader, root, rid, row, can_write):
        blocked = False
        for path in (root / 'deliveries' / rid).glob('*.json'):
            entry = read_json(path)
            phase = entry.get('phase')
            if phase not in PENDING:
                continue
            exact = phase.startswith('write_') and matching_delivery(row, entry)
            if exact and can_write and not self.paused():
                fd = pool.acquire(pool.record_lock_path(root, rid))
                if fd is not None:
                    try:
                        entry = read_json(path)
                        fresh = next((r for r in pool.pool_rows(reader) if r['record_id'] == rid), None)
                        if entry.get('phase') in {'write_intent', 'write_unknown'} and fresh and matching_delivery(fresh, entry):
                            save_private(path, {**entry, 'phase': 'complete'})
                            self.actions.append({'record': rid, 'operation': 'confirm_delivery'})
                            continue
                    finally:
                        os.close(fd)
            self.alert(f'{root.name}:{rid}:receipt', '原附件上传或写表结果待核对', phase=phase,
                       matching_readback=exact)
            blocked = True
        return blocked

    def inspect_rows(self, reader, rows, name, mode, authorization, can_write):
        root = self.data / name
        recorded = {row['record_id']: row for row in rows
                    if pool.text(row['fields'].get('需求类型')) == ('替换人物' if name == SWAP else '替换语言')}
        manual = {rid for rid, row in recorded.items() if pool.text(row['fields'].get('复刻状态')) == '需人工处理'}
        failed = latest_errors(root, manual)
        attempted = False
        for rid, row in recorded.items():
            try:
                blocked = self.inspect_delivery(reader, root, identifier(rid), row, can_write)
                fields = row['fields']
                if self.require_product and not has_selected_product(fields):
                    continue
                status = pool.text(fields.get('复刻状态'))
                if pool.uses_v2(row) or pool.text(fields.get('需求状态')) != '已验收':
                    continue
                if status in {'失败', '待补充信息', pool.WAITING_FOR_CAST_INPUT}:
                    self.alert(f'{name}:{rid}:user', '等待人工处理或补充输入', status=status)
                    continue
                transient = transient_row(row, failed.get(rid, {}))
                if status == '需人工处理' and not transient:
                    self.alert(f'{name}:{rid}:user', '当前记录需人工核对', status=status)
                if blocked or fields.get('复刻结果'):
                    continue
                if name == SWAP:
                    claim = read_json(root / 'scheduler' / 'records' / f'{rid}.json')
                    candidate = transient or (status in pool.BUSY and claim.get('phase') in {'orphaned', 'quarantined'})
                else:
                    claim = {}
                    candidate = transient or status in {'翻译中', '拼接中'}
                if not candidate:
                    continue
                key = f'{name}:{rid}:{claim.get("run_id") or pool.input_signature(row)}'
                if self.retries.get(key, {}).get('done'):
                    continue
                if not can_write or not authorization or attempted or self.paused():
                    self.alert(f'{name}:{rid}:verify', '检测到可核对的续接候选', status=status)
                    continue
                fd = pool.acquire(pool.record_lock_path(root, rid))
                if fd is None:
                    continue
                try:
                    api, auth = authorization
                    runner = new_runner(root, reader, api, auth, mode, row, fd)
                    runner.require_product = self.require_product
                    previous = self.retries.get(key) or {}
                    if previous.get('manual') or previous.get('count', 0) >= len(RETRY_DELAYS):
                        self.alert(f'{name}:{rid}:manual', '守护续接需要人工核对原任务', code=previous.get('code'))
                        continue
                    if previous.get('retry_at', 0) > self.now:
                        self.alert(f'{name}:{rid}:manual', '原任务续接等待退避', code=previous.get('code'))
                        continue
                    count = previous.get('count', 0)
                    self.retries[key] = {'count': count + 1, 'retry_at': self.now + RETRY_DELAYS[count]}
                    save_private(self.attempts_path, self.retries)
                    attempted = True
                    try:
                        recovered = (recover_swap(root, runner, row, claim) if name == SWAP else
                                     recover_translation(root, runner, row))
                    except (pool.ClaimReadFailed, pool.ClaimChanged, pool.MultiPersonUnsupported, ReplicaError,
                            OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError) as error:
                        code = recovery_error_code(error)
                        if code == 'translation_pending':
                            self.retries[key] = previous
                            attempted = False
                        else:
                            retry = code in TEMPORARY or isinstance(error, (OSError, pool.ClaimReadFailed,
                                                                         subprocess.TimeoutExpired))
                            self.retries[key].update(code=code, manual=not retry)
                            self.alert(f'{name}:{rid}:manual', '续接未完成，保留原任务和回执', code=code)
                    else:
                        if recovered:
                            fresh = runner.check_claim()
                            if fresh and pool.text(fresh['fields'].get('复刻状态')) == '已完成':
                                self.retries[key].update(done=True)
                                self.actions.append({'record': rid, 'operation': 'deliver_original'})
                            else:
                                self.retries[key].update(manual=True, code='delivery_not_confirmed')
                                self.alert(f'{name}:{rid}:manual', '本轮未确认成品交付')
                        else:
                            self.retries[key] = previous
                            attempted = False
                finally:
                    os.close(fd)
                    save_private(self.attempts_path, self.retries)
            except (OSError, ValueError, KeyError, ReplicaError, RuntimeError) as error:
                self.alert(f'{name}:{rid}:readback', '该行断点或读回需核对', code=type(error).__name__)

    def tick(self):
        free = shutil.disk_usage(self.data).free
        self.health['disk_free_bytes'] = free
        if free < WARN_SPACE:
            self.alert('disk', 'Mini 磁盘余量不足，检查日志和可清理文件', free_bytes=free)
        can_write = self.apply and free >= STOP_SPACE and not self.paused()
        self.inspect_services(can_write)
        try:
            reader = PoolReader()
            rows = pool.pool_rows(reader)
        except (OSError, RuntimeError, ReplicaError, ValueError) as error:
            self.health['feishu'] = 'unavailable'
            self.alert('connection:feishu', '飞书读取失败，保留队列并等待下轮探测', code=type(error).__name__)
            return self.save()
        self.health['feishu'] = 'ok'
        for name, mode, relative, field in (
                (SWAP, 'device', 'scheduler/account.json', 'account_id'),
                (TRANSLATE, 'browser', 'checkpoint.json', 'account_id')):
            try:
                expected = read_json(self.data / name / relative).get(field)
                authorization = self.probe(name, mode, expected)
                self.inspect_rows(reader, rows, name, mode, authorization, can_write)
            except (OSError, ValueError, KeyError) as error:
                self.alert(f'{name}:checkpoint', '读取监听账号或断点失败', code=type(error).__name__)
        return self.save()


def launch_agent(project, apply):
    state = project / 'data/replica-pool-guard'
    return {
        'Label': LABEL, 'WorkingDirectory': str(project), 'StartInterval': INTERVAL,
        'RunAtLoad': True, 'LowPriorityIO': True,
        'EnvironmentVariables': {
            'PATH': '/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin',
            'REPLICA_POOL_DISABLE_BGM': '1',
        },
        'ProgramArguments': [str(project / '.venv/bin/python'), str(project / 'scripts/replica_pool_guard.py'),
                             '--data', str(project / 'data'), '--apply' if apply else '--observe'],
        'StandardOutPath': str(state / 'service.log'), 'StandardErrorPath': str(state / 'service.log'),
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument('--observe', action='store_true', help='只读检查并输出结果')
    mode.add_argument('--apply', action='store_true', help='按原任务回执执行允许的恢复')
    mode.add_argument('--launch-agent', type=Path, help='输出 Mini 上使用的 LaunchAgent plist')
    p.add_argument('--observe-agent', action='store_true', help='生成仅观测的 LaunchAgent')
    p.add_argument('--data', type=Path, default=Path('data'))
    args = p.parse_args()
    if args.launch_agent:
        sys.stdout.buffer.write(plistlib.dumps(launch_agent(args.launch_agent.resolve(), not args.observe_agent)))
        return
    if args.observe:
        print(json.dumps(Guard(args.data, False).tick(), ensure_ascii=False))
        return
    fd = pool.acquire(args.data / 'replica-pool-guard' / 'guard.lock')
    if fd is None:
        return
    try:
        guard = Guard(args.data, True, require_product=True)
        result = guard.tick()
        for key, item in result['alerts'].items():
            if key not in guard.previous.get('alerts', {}):
                print(f"{key} {item['message']}", flush=True)
        for action in result['actions']:
            print(json.dumps(action, ensure_ascii=False), flush=True)
    finally:
        os.close(fd)


if __name__ == '__main__':
    main()
