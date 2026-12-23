"""Versioned, file-scoped Mac mini releases. No imports from the running application."""
import argparse
from contextlib import ExitStack, contextmanager
from datetime import datetime
import errno
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import plistlib
import re
import signal
import socket
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import uuid
from zoneinfo import ZoneInfo

REPO = Path(__file__).resolve().parents[1]
HOME = Path('/Users/ggbond/oliver')
ROOTS = {'daily': HOME/'replica-listener', 'watcher': HOME/'replica-weekly-listener',
         'weekly': HOME/'afizzy-weekly-isolated-20261204.KPSnPOn1'}
STORE = HOME/'ua-releases'
STATE = HOME/'afizzy-state'
CONFIG = 'config/mini_release.json'
ORIGIN = 'https://github.com/Olivr-HZK/ai-.git'
SWAP, TRANSLATE, MAIN, WEEK, BRIDGE, GUARD = (
    'com.oliver.replica-' + s for s in
    ('swap-pool', 'translate-pool', 'watcher', 'weekly-watcher', 'bridge', 'pool-guard'))
WORKERS = {MAIN: STATE/'data/replica-main-table-worker', WEEK: STATE/'data/replica-weekly-table-worker'}
AFMUSE_MAIN = 'com.oliver.replica-afmuse-watcher'
AFMUSE_WEEK = 'com.oliver.replica-weekly-afmuse-watcher'
DOMAIN = f'gui/{os.getuid()}'
PLISTS = Path.home()/'Library/LaunchAgents'


def require(ok, msg):
    if not ok:
        raise RuntimeError(msg)


def read(path):
    return json.loads(path.read_bytes())


def sha(data):
    return hashlib.sha256(data).hexdigest()


def atomic(path, data, mode=0o600):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        tmp = Path(f.name)
        try:
            f.write(data)
            f.flush()
            os.fchmod(f.fileno(), mode)
            os.fsync(f.fileno())
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


def save(path, obj):
    atomic(path, (json.dumps(obj, ensure_ascii=False, sort_keys=True, indent=2) + '\n').encode())


@contextmanager
def lock(path, create=False):
    with path.open('a' if create else 'rb') as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError(f'任务或发布正在执行，未获得锁 {path}') from None
        yield


def git(*args):
    return subprocess.check_output(['git', '-C', str(REPO), *args], timeout=90,
                                   env={**os.environ, 'GIT_TERMINAL_PROMPT': '0'}).decode().strip()


def revision(value):
    require(isinstance(value, str) and re.fullmatch('[a-f0-9]{40}', value), '需要完整提交 SHA')
    return value


def head(check_remote=False):
    require(git('branch', '--show-current') == 'main' and not git('status', '--porcelain'),
            '须在干净的 ua-dev/main 上运行')
    tip = revision(git('rev-parse', 'HEAD'))
    if check_remote:
        require(git('remote', 'get-url', 'origin') == ORIGIN, 'GitHub 地址变化')
        require(git('ls-remote', '--exit-code', 'origin', 'refs/heads/main').split()[0] == tip,
                '当前 main 与 GitHub 不一致，请先同步')
    return tip


def managed(role, name):
    # Do not walk the production tree. Only explicitly scoped paths can be written.
    if not re.fullmatch(r'[A-Za-z0-9_./-]+', name) or any(
            x.startswith('.') or not x for x in name.split('/')):
        return False
    if name == 'ua_workflows/replica_pool_language_append.py':
        return role == 'daily'
    if name == 'ua_workflows/afmuse-brand.png':
        return role in ('daily', 'watcher')
    if name.startswith('ua_workflows/'):
        return name.endswith('.py') and not name.startswith(('ua_workflows/arrow2/', 'ua_workflows/video_enhancer/'))
    if role == 'watcher':
        return name == 'scripts/replica_supervisor.py'
    if role == 'weekly' and name == 'acceptance/embed.py':
        return True
    if name == 'apps/guangdada-direct/browser-readers.js':
        return True
    if name.startswith('config/'):
        return bool(re.fullmatch(r'config/(afizzy_report_products|social_chat_[a-z_]+|replica_main_table|replica_request_pool)\.json', name))
    if role != 'daily':
        return False
    return (name.startswith('skills/social-chat-browser-daily/') and name.endswith(('.md', '.json', '.png'))
            or name in ('docs/afizzy-daily-entry.md', 'docs/afizzy-material-workflow.md',
                        'scripts/afizzy-python', 'scripts/guangdada-direct', 'scripts/material-replica',
                        'scripts/material_replica.py', 'scripts/replica-studio')
            or bool(re.fullmatch(r'scripts/replica_(pool_[a-z_]+|supervisor|cli)\.(py|sh)', name)))


def project(role, original, base, current, promote, retain=()):
    """Freeze differences present at adoption. Explicitly promote a divergent path once."""
    names = {n for n in set(base) | set(original) | set(current) if managed(role, n)}
    require(set(promote) <= names, f'{role} 配置中包含非发布路径')
    require(set(retain) <= names and not set(retain) & set(promote), f'{role} 保留路径配置无效')
    result = {}
    for n in sorted(names):
        if role == 'watcher' and n == 'ua_workflows/afmuse-brand.png' and n not in promote:
            continue  # Previous weekly manifests did not include this product asset.
        value = current.get(n)
        if n in retain:
            if n in original:
                result[role, n] = original[n]
            continue
        if original.get(n) != base.get(n) and n not in promote:
            if n not in original:
                continue  # Not installed for this role at adoption (e.g. weekly-only code).
            require(value == base.get(n), f'{role}/{n} 现网版本不同，合并兼容性后将路径加入 promote')
            value = original.get(n)
        if value is not None:
            result[role, n] = value
    return result


class Sources:
    def __init__(self, temp):
        self.temp, self.roots = Path(temp), {}

    def export(self, commit):
        revision(commit)
        if commit not in self.roots:
            dest = self.temp/commit
            dest.mkdir()
            stream = subprocess.check_output(['git', '-C', str(REPO), 'archive', commit], timeout=120)
            with tarfile.open(fileobj=io.BytesIO(stream)) as archive:
                for m in archive:
                    require((m.isfile() or m.isdir()) and not m.name.startswith('/') and
                            '..' not in Path(m.name).parts, '归档中含不安全路径')
                    archive.extract(m, dest, filter='data')
            self.roots[commit] = dest
        return self.roots[commit]

    def package(self, commit):
        cfg = read(self.export(commit)/CONFIG)
        require(set(cfg['profiles']) == set(ROOTS), '必须覆盖三个运行目录')

        def tree(ref):
            git('merge-base', '--is-ancestor', revision(ref), commit)
            root = self.export(ref)
            return {str(p.relative_to(root)): (p.read_bytes(), bool(p.stat().st_mode & 0o111))
                    for p in root.rglob('*') if p.is_file() and any(
                        managed(role, str(p.relative_to(root))) for role in ROOTS)}
        base, current = tree(cfg['base']), tree(commit)
        package = {}
        for role, settings in cfg['profiles'].items():
            role_current = {**current}
            for name, ref in settings.get('pinned', {}).items():
                require(managed(role, name), f'{role} 固定文件不在发布范围 {name}')
                prior = tree(ref)
                require(name in prior, f'{role} 固定文件不存在 {name}')
                role_current[name] = prior[name]
            package.update(project(role, tree(settings['source']), base, role_current,
                                   settings['promote'], settings.get('retain', [])))
        return package


def manifest(package):
    return {f'{role}/{n}': [sha(data), executable] for (role, n), (data, executable) in sorted(package.items())}


def path_for(roots, key):
    role, name = key
    require(role in ROOTS and managed(role, name), '发布范围外的路径')
    p = roots[role]/name
    require(p.resolve() == p and not p.is_symlink(), f'拒绝经符号链接写入 {p}')
    return p


def observed(p):
    if not p.exists():
        return None
    require(p.is_file() and p.stat().st_nlink == 1, f'不是独立普通文件 {p}')
    return p.read_bytes(), bool(p.stat().st_mode & 0o111)


def verify(roots, expected, keys):
    drift = [str(path_for(roots, k)) for k in sorted(keys) if observed(path_for(roots, k)) != expected.get(k)]
    require(not drift, f'现网文件偏离已登记版本 {drift[:12]}')


def delta(a, b):
    return sorted(k for k in a.keys() | b.keys() if a.get(k) != b.get(k))


def install(roots, before, after, changes, modes, *, recovering=False):
    for key in changes:
        p = path_for(roots, key)
        old, new = before.get(key), after.get(key)
        actual = observed(p)
        if recovering and actual == new:
            continue
        require(actual == old, f'禁止覆盖并发改动 {p}')
        if new is None:
            p.unlink()
        else:
            data, executable = new
            mode = modes.get('/'.join(key), 0o600)
            if bool(mode & 0o111) != executable:
                mode = (mode & ~0o111) | (0o100 if executable else 0)
            atomic(p, data, mode)
        require(observed(p) == new, f'写入校验失败 {p}')


def validate_candidate(source, package, work):
    # Test the full commit, then the imports of each actual runtime projection.
    env = {'PATH': os.environ['PATH'], 'HOME': str(work), 'PYTHON_DOTENV_DISABLED': '1',
           'TMPDIR': str(work), 'PYTHONDONTWRITEBYTECODE': '1'}
    python = STATE/'.venv/bin/python'
    subprocess.run([python, '-B', 'scripts/ci_offline.py'], cwd=source, check=True,
                   env=env, timeout=900, stdout=sys.stderr)
    for role in ROOTS:
        target = work/role
        for (r, n), (data, _) in package.items():
            if r != role and not (role == 'watcher' and r == 'daily' and n.startswith(('config/', 'skills/'))):
                continue
            if n.endswith('.py'):
                compile(data, n, 'exec')
            if n.endswith('.json'):
                json.loads(data)
            if n.endswith('.sh'):
                subprocess.run(['/bin/zsh', '-n'], input=data, check=True, env=env)
            p = target/n
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(data)
        imports = {'daily': 'ua_workflows.afizzy_daily, ua_workflows.replica_main_table, scripts.replica_pool_run, scripts.replica_pool_guard',
                   'watcher': 'ua_workflows.replica_main_table, scripts.replica_supervisor',
                   'weekly': 'ua_workflows.afizzy_weekly, ua_workflows.afizzy_weekly_review, ua_workflows.afizzy_weekly_delivery'}[role]
        code = """import sys
def guard(event, args):
    if event.startswith(('socket.connect','socket.getaddrinfo','socket.sendto','subprocess.Popen','os.system','os.posix_spawn','os.exec')):
        raise RuntimeError('offline imports only')
sys.addaudithook(guard)
import """ + imports
        subprocess.run([python, '-B', '-c', code], cwd=target, check=True, timeout=60, env=env)


# These modules are invoked by the batch collector, never the long-running
# table workers. Collection locks still cover both daily and weekly runs.
REVIEW_MODULES = {
    'ua_workflows/afizzy_daily.py', 'ua_workflows/afizzy_weekly.py',
    'ua_workflows/social_chat_content_policy.py', 'ua_workflows/social_chat_meme_style.py',
    'ua_workflows/social_chat_plugin_handoff.py', 'ua_workflows/social_chat_plugin_review_plan.py',
    'ua_workflows/social_chat_style_tags.py',
}


def only_review_policy(old, new):
    """The workers share the JSON for its Feishu route. Never ignore other edits."""
    if not old or not new or old[1] != new[1]:
        return False
    try:
        left, right = json.loads(old[0]), json.loads(new[0])
        def split(config):
            policy = config['plugin_handoff']['content_review_policy']
            values = policy.pop('version'), policy.pop('female_oriented_appeal')
            return values, json.dumps(config, sort_keys=True)
        old_policy, old_rest = split(left)
        new_policy, new_rest = split(right)
        return old_rest == new_rest and {old_policy, new_policy} == {
            ('male-display-female-oriented-meme-v3', 'required'),
            ('male-display-meme-v4', 'record_only'),
        }
    except (TypeError, KeyError, ValueError, AttributeError):
        return False


def affected_services(before, after):
    changes = delta(before, after)
    # Mixed releases use the full union of service checks. Do not classify
    # watcher scripts, shared runtime helpers or arbitrary config as review code.
    config = ('daily', 'config/social_chat_browser_daily.json')
    if config not in changes or not only_review_policy(before.get(config), after.get(config)):
        return services(changes)
    for key in changes:
        role, path = key
        if key == config or path in REVIEW_MODULES:
            continue
        if role == 'daily' and path.endswith('.md') and managed(role, path):
            continue
        return services(changes)
    return [SWAP] if changes else []


def services(changes):
    labels = {SWAP} if changes else set()
    for role, n in changes:
        if role == 'watcher':
            labels.add(WEEK)
        if role == 'daily' and n.startswith('skills/') and n.endswith('.png'):
            labels.update((MAIN, WEEK))
        if role == 'daily' and n.endswith(('.py', '.sh', '.json')):
            if n.startswith(('scripts/replica_pool_', 'ua_workflows/replica_pool_')):
                labels.add(TRANSLATE)
            elif not n.startswith(('ua_workflows/guangdada_', 'ua_workflows/afizzy_weekly',
                                   'ua_workflows/afizzy_daily', 'ua_workflows/afizzy_recommender')):
                labels.update((MAIN, TRANSLATE))
                if n.startswith(('config/', 'skills/')):
                    labels.add(WEEK)
            if n.startswith(('scripts/replica_supervisor', 'ua_workflows/replica_auth_bridge',
                             'ua_workflows/replica_studio_api', 'ua_workflows/shared/')):
                labels.update((BRIDGE, WEEK))
    if MAIN in labels and AFMUSE_MAIN in WORKERS:
        labels.add(AFMUSE_MAIN)
    if WEEK in labels and AFMUSE_WEEK in WORKERS:
        labels.add(AFMUSE_WEEK)
    return [s for s in (SWAP, TRANSLATE, WEEK, AFMUSE_WEEK, MAIN, AFMUSE_MAIN, BRIDGE) if s in labels]


def launch_state(label):
    r = subprocess.run(['launchctl', 'print', DOMAIN+'/'+label], timeout=15, capture_output=True, text=True)
    if r.returncode == 113 and 'Could not find service' in r.stderr:
        return 'unloaded'
    match = re.search(r'^\s*state = (.+)$', r.stdout, re.M)
    require(r.returncode == 0 and match, f'无法确认服务 {label}')
    return match[1]


def wait_for(predicate, message, timeout=60):
    end = time.monotonic() + timeout
    while not predicate():
        require(time.monotonic() < end, message)
        time.sleep(1)


def processes():
    return subprocess.check_output(['/bin/ps', '-axo', 'pid=,command='], text=True, timeout=15)


def verified_main_unknowns(runtime, progress, audit):
    records = audit.get('records', {})
    require(type(audit.get('checked_at')) in (int, float) and -5 <= time.time() - audit['checked_at'] < 3600,
            '主表未知回执只读核对已过期')
    actual = {}
    for path in (runtime/'items').glob('*.json'):
        content = path.read_bytes()
        record = json.loads(content)
        stage = record.get('stage')
        if stage and stage.endswith('_unknown'):
            require(path.stem == record.get('record_id'), '主表未知回执行标识不符')
            stable = {key: value for key, value in record.items()
                      if key not in {'upload_check_after', 'logo_check_after'}}
            actual[path.stem] = {'stage': stage, 'sha256': sha(content),
                                 'identity_sha256': sha(json.dumps(stable, sort_keys=True).encode())}
    require(records.keys() == actual.keys(), '主表未知回执集合变化')
    counts = progress['counts']
    require(sum(n for stage, n in counts.items() if stage.endswith('_unknown')) == len(actual), '主表未知回执计数变化')
    for rid, saved in actual.items():
        proof = records[rid]
        require(proof.get('stage') == saved['stage']
                and (proof.get('sha256') == saved['sha256']
                     or proof.get('identity_sha256') == saved['identity_sha256'])
                and proof.get('scope_account_verified') is True and proof.get('row_has_result') is False
                and ((saved['stage']=='upload_unknown' and proof.get('http_status')==404)
                     or (saved['stage']=='logo_unknown' and proof.get('running') is False
                         and proof.get('has_result') is False and proof.get('remote') in {'analysis_review','error','interrupted'})),
                '不能确认主表未知回执处于可保留状态 '+rid)


def verify_main_pause(runtime, progress, audit):
    """Check only durable stages that the original watcher can resume after pausing."""
    verified_main_unknowns(runtime, progress, audit)
    terminal = {'verified', 'skipped_existing', 'failed', 'needs_review', 'source_failed',
                'upload_unknown', 'logo_unknown'}
    resumable = {'queued', 'source_ready', 'uploaded', 'analysis_ready', 'logo_accepted', 'logo_ready', 'downloaded'}
    require(all(not amount or stage in terminal | resumable for stage, amount in progress['counts'].items()),
            '主表仍在提交、下载或回填，请等待本次请求收尾')
    if not any(progress['counts'].get(stage, 0) for stage in resumable):
        return
    checkpoints = read(runtime/'cli-state.json')
    uploads = list(checkpoints.get('uploads', {}).values())
    active = {stage: 0 for stage in resumable}
    for path in (runtime/'items').glob('*.json'):
        value = read(path)
        stage = value.get('stage')
        if stage not in resumable:
            continue
        active[stage] += 1
        rid = path.stem
        require(value.get('record_id') == rid, '主表续接记录身份不符')
        receipts = [entry for entry in uploads
                    if entry.get('identity', {}).get('path') == value.get('source_path')]
        if stage in {'queued', 'source_ready'}:
            require(not value.get('job_id') and all(
                entry.get('stage') in {'upload_not_submitted', 'upload_retry'} and entry.get('request_not_applied')
                for entry in receipts), '主表准备中的任务存在待核实上传 '+rid)
            continue
        job = value.get('job_id')
        require(job and len(receipts) == 1 and receipts[0].get('stage') == 'uploaded'
                and receipts[0].get('ids') == [job], '主表在途任务缺少已确认的原视频回执 '+rid)
        if stage in {'logo_accepted', 'logo_ready', 'downloaded'}:
            logo = checkpoints.get('logos', {}).get(job, {})
            require(logo.get('stage') == 'logo_accepted' and logo.get('receipt', {}).get('id') == job
                    and logo.get('receipt', {}).get('last_action') == 'logo_replace',
                    '主表在途任务缺少已确认的原换 Logo 回执 '+rid)
        if stage == 'downloaded':
            # A cooperative pause may interrupt between the verified local
            # download and the first attachment write. Never accept a write intent.
            output = value.get('output') or {}
            path = Path(output.get('path') or '')
            require(not any(value.get(key) for key in ('delivery_kind', 'feishu_token', 'write_batch_id'))
                    and output.get('full_decode_passed') is True
                    and path.is_absolute() and path.resolve().is_relative_to((runtime/'results').resolve())
                    and path.is_file() and type(output.get('size')) is int
                    and path.stat().st_size == output['size'],
                    '主表已下载成片缺少可续接的本地回执 '+rid)
            with path.open('rb') as stream:
                require(hashlib.file_digest(stream, 'sha256').hexdigest() == output.get('sha256'),
                        '主表已下载成片与原回执不符 '+rid)
    require(all(amount == progress['counts'].get(stage, 0) for stage, amount in active.items()),
            '主表在途计数正在变化，请重新核对')


def unclaimed_ready_swap_rows(pool, status):
    ready = status['ready']
    require(isinstance(ready, list) and all(isinstance(rid, str) and re.fullmatch(r'rec[a-zA-Z0-9]+', rid)
                                           for rid in ready), '换人池待领取队列无法核实')
    for rid in ready:
        require(not (pool/'scheduler'/'records'/f'{rid}.json').exists()
                and not (pool/'row-checkpoints'/f'{rid}.json').exists()
                and not (pool/'deliveries'/rid).exists()
                and not any((pool/'ck').glob(f'{rid[-8:]}*.json')),
                f'换人池待领取记录已有领取或业务回执 {rid}')
    return set(ready)


def idle(labels, main_unknowns=None, locked_swap_rows=None):
    now = datetime.now(ZoneInfo('Asia/Shanghai'))
    require(not (150 <= now.hour*60 + now.minute < (510 if now.weekday() == 0 else 390)),
            '临近日采集或周采集调度，请稍后发布')
    ps = processes()
    require(not any(name in ps for name in ('--worker-record ', 'ua_workflows.afizzy_weekly ',
            'ua_workflows.guangdada_direct ', 'ua_workflows.afizzy_daily ', 'acceptance/embed.py ')),
            '检测到工作进程，保留当前执行')
    if TRANSLATE in labels:
        require(not any('replica_pool_run.py' in line and 'replica-pool-translate' in line
                        for line in ps.splitlines()), '等待翻译池本轮自然结束')
    pool = ROOTS['daily']/'data/replica-pool-run'
    status = read(pool/'scheduler/status.json')
    require(-5 <= time.time() - status['at'] < 90 and
            all(not status[k] for k in ('active_groups', 'preparing', 'processes'))
            and not any(status.get(k) for k in ('paused_launch', 'waiting_for_selective_swap')),
            '换人池在忙或心跳过期')
    ready = unclaimed_ready_swap_rows(pool, status)
    if locked_swap_rows is not None:
        require(ready <= locked_swap_rows, '发布期间出现新的待领取换人记录')
    reservations = status.get('reserved') or {}
    for video_key, rid in reservations.items():
        require(isinstance(rid, str) and re.fullmatch(r'rec[a-zA-Z0-9]+', rid), '换人池隔离记录无法核实')
        record = read(pool/'scheduler'/'records'/f'{rid}.json')
        require(record.get('record_id') == rid and record.get('video_key') == video_key
                and record.get('phase') == 'quarantined', '换人池有仍可继续执行的保留任务')
    for label in set(labels) & WORKERS.keys():
        runtime = WORKERS[label]
        progress = read(runtime/'progress.json')
        if label == MAIN and main_unknowns is not None:
            verify_main_pause(runtime, progress, main_unknowns)
            continue
        require(progress.get('all_terminal') is True and not progress.get('reconciliation_pending'),
                f'{label} 有在途任务或正在对账')
        if any(n and stage.endswith('_unknown') for stage, n in progress['counts'].items()):
            require(label == MAIN and main_unknowns is not None,
                    f'{label} 有未知回执，保留原任务，不重放')
            verified_main_unknowns(runtime, progress, main_unknowns)


def schedule_hashes():
    paths = [PLISTS/(s+'.plist') for s in (*WORKERS, SWAP, TRANSLATE, BRIDGE, GUARD)]
    paths += [Path.home()/'.codex/automations'/name/'automation.toml'
              for name in ('automation-3', '5-30', 'afizzy-4', 'replica')]
    return {str(p): sha(p.read_bytes()) for p in paths}


def checkpoint_hashes(labels):
    data = ROOTS['daily']/'data'
    folders = [data/'replica-pool-run']
    if TRANSLATE in labels:
        folders.append(data/'replica-pool-translate')
    folders.extend(WORKERS[k] for k in WORKERS if k in labels)
    return {str(p): sha(p.read_bytes()) for folder in folders for p in folder.rglob('*.json') if p.is_file()}


def swap_processes_running(ps):
    return any(('replica_pool_run.py' in line and 'replica-pool-run' in line)
               or 'replica_pool_watch.py' in line for line in ps.splitlines())


def owned_bridge_processes():
    """Find the dedicated browser broker, excluding command lines that mention it."""
    command = subprocess.check_output(['ps', '-axo', 'pid=,uid=,args='], text=True, timeout=15)
    return [(int(match[1]), int(match[2])) for line in command.splitlines()
            if (match := re.fullmatch(r'\s*(\d+)\s+(\d+)\s+\S*[Pp]ython(?:[0-9.]*)\s+-m\s+'
                                      r'ua_workflows\.replica_auth_bridge\s*', line))]


def stop_owned_bridge():
    """Stop the existing detached broker only after its launchd job has unloaded."""
    brokers = owned_bridge_processes()
    root = ROOTS['daily']
    suffix = hashlib.sha256(str(root).encode()).hexdigest()[:10]
    socket_path = Path(f'/tmp/replica-cli-{os.getuid()}-{suffix}.sock')
    require(launch_state(BRIDGE) == 'unloaded', '认证桥服务仍在运行')
    if brokers:
        require(len(brokers) == 1 and brokers[0][1] == os.getuid(), '无法唯一核对待停止的生产认证桥')
        pid, _ = brokers[0]
        cwd = subprocess.check_output(['/usr/sbin/lsof', '-a', '-p', str(pid), '-d', 'cwd', '-Fn'],
                                      text=True, timeout=15).splitlines()
        sockets = subprocess.check_output(['/usr/sbin/lsof', '-a', '-p', str(pid), '-U', '-Fn'],
                                          text=True, timeout=15).splitlines()
        require(f'n{root}' in cwd and f'n{socket_path}' in sockets and owned_bridge_processes() == brokers,
                '生产认证桥的目录、套接字或进程归属有变化')
        os.kill(pid, signal.SIGTERM)
        wait_for(lambda: not owned_bridge_processes(), '等待认证桥退出超时', 45)
    remove_inactive_bridge_socket(socket_path, STATE/'data/replica-cli/bridge.lock')


def remove_inactive_bridge_socket(path, lockfile):
    if not path.exists() and not path.is_symlink():
        return
    with lock(lockfile):
        original = path.lstat()
        require(stat.S_ISSOCK(original.st_mode) and original.st_uid == os.getuid() and not original.st_mode & 0o077,
                '认证桥套接字归属不符')
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(2)
            require(client.connect_ex(str(path)) == errno.ECONNREFUSED, '认证桥套接字仍有监听者')
        require(path.lstat().st_ino == original.st_ino, '认证桥套接字在检查期间变化')
        path.unlink()


class Mini:
    def __init__(self, labels, token, main_unknowns=None, idle_timeout=0):
        self.labels, self.token = labels, token
        self.main_unknowns = main_unknowns
        self.idle_timeout = idle_timeout
        self.locked_swap_rows = None

    def marker(self, label):
        return WORKERS[label]/'pause-requested'

    def preflight(self):
        deadline = time.monotonic() + self.idle_timeout
        last_wait = None
        while True:
            try:
                idle(self.labels, self.main_unknowns, self.locked_swap_rows)
                break
            except RuntimeError as error:
                message = str(error)
                temporary = message in {
                    '等待翻译池本轮自然结束',
                    '换人池在忙或心跳过期',
                    '主表仍在提交、下载或回填，请等待本次请求收尾',
                    '主表在途计数正在变化，请重新核对',
                }
                remaining = deadline - time.monotonic()
                if not temporary or remaining <= 0:
                    raise
                if message != last_wait:
                    print(message, file=sys.stderr, flush=True)
                    last_wait = message
                time.sleep(min(2, remaining))
        for label in self.labels:
            require(launch_state(label) == 'running', f'服务未运行，保留原状态 {label}')
            plist = read_plist(label)
            root = ROOTS['watcher' if label in (WEEK, AFMUSE_WEEK) else 'daily']
            require(plist['Label'] == label and plist['WorkingDirectory'] == str(root)
                    and any(a.startswith(str(root)+'/') for a in plist['ProgramArguments']),
                    f'服务目录变更 {label}')
            if label in WORKERS:
                require(not self.marker(label).exists(), '已有人工暂停，禁止接管')
        require(launch_state(GUARD) != 'unloaded', '守护未加载')

    @contextmanager
    def locks(self):
        with ExitStack() as stack:
            stack.enter_context(lock(ROOTS['daily']/'data/replica-pool-guard/guard.lock'))
            stack.enter_context(lock(ROOTS['weekly']/'data/afizzy_weekly/workflow.lock'))
            daily = STATE/'data/afizzy_daily'
            for path in sorted(daily.glob('20??-??-??/runtime/*.lock')):
                if path.name in ('task-owner.lock', 'dispatch.lock'):
                    stack.enter_context(lock(path))
            if SWAP in self.labels:
                pool = ROOTS['daily']/'data/replica-pool-run'
                ready = unclaimed_ready_swap_rows(pool, read(pool/'scheduler/status.json'))
                # Use the scheduler's record-lock name while it is still running.
                for rid in sorted(ready):
                    stack.enter_context(lock(pool/'locks'/f'record-{sha(rid.encode())}.lock', create=True))
                self.locked_swap_rows = ready
            try:
                yield
            finally:
                self.locked_swap_rows = None

    @contextmanager
    def write_locks(self):
        # A watcher may need a table lock to finish pausing. Release these before restart.
        with ExitStack() as stack:
            for path in sorted((ROOTS['daily']/'data/locks').glob('feishu-*.lock')):
                stack.enter_context(lock(path))
            yield

    def stop(self):
        for label in self.labels:
            if launch_state(label) == 'unloaded':
                continue
            if label in WORKERS:
                path = self.marker(label)
                if not path.exists():
                    with path.open('x') as f:
                        json.dump({'release': self.token, 'requested_at': time.time()}, f)
                require(read(path).get('release') == self.token, '暂停标记归属变化')
                wait_for(lambda: read(WORKERS[label]/'worker.json').get('finished_at'),
                         f'{label} 未正常退出', 180)
                require(read(WORKERS[label]/'worker.json').get('phase') == 'paused',
                        f'{label} 未确认正常暂停')
            if label == SWAP:
                idle(self.labels, self.main_unknowns, self.locked_swap_rows)
            if label == TRANSLATE:
                require(not any('replica_pool_run.py' in line and 'replica-pool-translate' in line
                                for line in processes().splitlines()), '翻译池开始处理新任务')
            subprocess.run(['launchctl', 'bootout', DOMAIN+'/'+label], check=True, timeout=60)
            wait_for(lambda: launch_state(label) == 'unloaded', '服务未卸载 '+label)
        # launchd may remove the job before the two service children have exited.
        wait_for(lambda: not swap_processes_running(processes()), '等待换人子进程退出超时', 30)
        if BRIDGE in self.labels:
            stop_owned_bridge()
        self.stopped()

    def stopped(self):
        require(all(launch_state(s) == 'unloaded' for s in self.labels), '服务在发布时被重新加载')
        ps = processes()
        require(not swap_processes_running(ps), '仍有换人进程')
        if TRANSLATE in self.labels:
            require(not any('replica_pool_run.py' in line and 'replica-pool-translate' in line
                            for line in ps.splitlines()), '仍有翻译进程')
        for label, folder in WORKERS.items():
            if label in self.labels:
                with lock(folder/'watcher.lock'):
                    require(read(folder/'worker.json').get('finished_at'), '监听未正常退出')
                    if label == MAIN and self.main_unknowns is not None:
                        verify_main_pause(folder, read(folder/'progress.json'), self.main_unknowns)
        if BRIDGE in self.labels:
            require(not owned_bridge_processes(), '认证桥尚未退出')

    def restore(self):
        errors = []
        for label in reversed(self.labels):
            try:
                if label in WORKERS:
                    p = self.marker(label)
                    if p.exists():
                        require(read(p).get('release') == self.token, '不清除其他任务的暂停标记')
                        p.unlink()
                if launch_state(label) == 'unloaded':
                    starting = time.time()
                    subprocess.run(['launchctl', 'bootstrap', DOMAIN, str(PLISTS/(label+'.plist'))],
                                   check=True, timeout=60)
                    if label == BRIDGE:
                        def authenticated():
                            path = STATE/'data/deployment/bridge-supervisor.json'
                            if not path.is_file():
                                return False
                            value = read(path)
                            return value['at'] >= starting and value['phase'] == 'authenticated'
                        wait_for(authenticated, '认证桥未确认原账号会话', 75)
            except Exception as exc:
                errors.append(f'{label}: {exc}')
        require(not errors, str(errors))

    def healthy(self, started):
        def check():
            if not all(launch_state(label) == 'running' for label in self.labels):
                return False
            for label in self.labels:
                if label in WORKERS:
                    worker = read(WORKERS[label]/'worker.json')
                    if worker.get('phase') != 'watching_main_table' or worker.get('finished_at'):
                        return False
                    try:
                        os.kill(int(worker['pid']), 0)
                    except ProcessLookupError:
                        return False
                elif label == BRIDGE:
                    bridge = read(STATE/'data/deployment/bridge-supervisor.json')
                    if bridge['at'] < started or bridge['phase'] != 'authenticated':
                        return False
                elif label == SWAP:
                    if read(ROOTS['daily']/'data/replica-pool-run/scheduler/status.json')['at'] < started:
                        return False
                elif label == TRANSLATE:
                    heartbeat = read(ROOTS['daily']/'data/replica-pool-translate/guard-heartbeat.json')
                    if heartbeat['at'] < started or heartbeat['phase'] not in {'scanned', 'working', 'idle'}:
                        return False
            return True
        wait_for(check, '服务恢复后心跳未通过', 150)


def read_plist(label):
    path = PLISTS/(label+'.plist')
    try:
        cfg = plistlib.loads(path.read_bytes())
        require(isinstance(cfg, dict) and cfg.get('Label') == label and
                isinstance(cfg.get('ProgramArguments'), list) and cfg['ProgramArguments'],
                f'启动配置不完整，禁止停服 {path}')
        return cfg
    except (ValueError, OSError, plistlib.InvalidFileException) as exc:
        raise RuntimeError(f'无法读取启动配置，禁止停服 {path}') from exc


def backup(folder, roots, before, changes):
    modes = {}
    for k in changes:
        if k in before:
            source = path_for(roots, k)
            name = '/'.join(k)
            modes[name] = source.stat().st_mode & 0o777
            dest = folder/'before'/name
            dest.parent.mkdir(parents=True, exist_ok=True)
            atomic(dest, source.read_bytes())
            require(dest.read_bytes() == before[k][0], '备份校验失败 '+name)
    return modes


def transaction(store, roots, before, after, previous, target, controller, *, recover=False,
                schedules=schedule_hashes, checkpoints=checkpoint_hashes):
    changes = delta(before, after)
    keys = before.keys() | after.keys()
    pending = store/'pending.json'
    current = store/'current.json'
    job = read(pending) if recover else None
    if not recover:
        require(not pending.exists(), '上次发布尚未完成，请先 recover')
        verify(roots, before, keys)
    folder = store/controller.token
    if not changes:
        require(not recover, '没有可恢复的变更')
        save(current, target)
        return
    if not recover:
        folder.mkdir()
        job = {'id': controller.token, 'previous': previous, 'target': target,
               'paths': changes, 'phase': 'prepared', 'schedules': schedules(),
               'modes': backup(folder, roots, before, changes)}
        if getattr(controller, 'main_unknowns', None):
            save(folder/'main-unknowns-readback.json', controller.main_unknowns)
        save(folder/'intent.json', job)

    def phase(value):
        job['phase'] = value
        save(pending, job)
        save(folder/'receipt.json', job)

    def finish(value):
        phase(value)
        pending.unlink()

    def resume():
        started = time.time()
        controller.restore()
        controller.healthy(started)

    def undo():
        stage = job['phase']
        if stage in ('committed', 'reverted'):
            verify(roots, after if stage == 'committed' else before, keys)
            pending.unlink()
            return
        if stage == 'restarting':
            # Never interrupt new business when compensating a failed health check.
            controller.stop()
        if stage in ('writing', 'restarting', 'reverting'):
            with controller.write_locks():
                controller.stopped()
                phase('reverting')
                install(roots, after, before, changes, job['modes'], recovering=True)
        verify(roots, before, keys)
        phase('restoring')
        resume()
        save(current, previous)
        finish('reverted')

    with controller.locks():
        if recover:
            undo()
            return
        controller.preflight()
        verify(roots, before, keys)
        phase('stopping')
        try:
            controller.stop()
            with controller.write_locks():
                controller.stopped()
                frozen = checkpoints(controller.labels)
                job['protected_count'] = len(frozen)
                job['protected_hash'] = sha(json.dumps(frozen, sort_keys=True).encode())
                verify(roots, before, keys)
                phase('writing')
                install(roots, before, after, changes, job['modes'])
                verify(roots, after, keys)
                controller.stopped()
                require(schedules() == job['schedules'] and checkpoints(controller.labels) == frozen,
                        '调度或回执在停机期间变化')
            phase('restarting')
            resume()
            verify(roots, after, keys)
            require(schedules() == job['schedules'], '调度发生变化')
            save(current, target)
            finish('committed')
        except BaseException:
            try:
                undo()
            except BaseException as error:
                raise RuntimeError(f'未完成恢复，已保留 {pending}。核对现场后运行 recover。{error}') from error
            raise


def build_state(commit, package, history):
    return {'commit': commit, 'files': manifest(package), 'history': history}


def previous_state(source, record):
    package = source.package(revision(record['commit']))
    require(manifest(package) == record['files'], '已登记文件清单与 Git 历史不一致')
    return package


def execute(action, source, work, main_unknowns=None, idle_timeout=0):
    pending = STORE/'pending.json'
    current = STORE/'current.json'
    if action == 'recover':
        job = read(pending)
        require(re.fullmatch('[0-9a-f]{32}', job['id']), '无效事务编号')
        old, new = job['previous'], job['target']
        a, b = previous_state(source, old), previous_state(source, new)
        labels = affected_services(a, b)
        transaction(STORE, ROOTS, a, b, old, new, Mini(labels, job['id'], main_unknowns), recover=True)
        return {'status': 'recovered', 'commit': read(current)['commit']}
    require(not pending.exists(), '上次发布没有结束，请先执行 recover')
    tip = head(action == 'deploy')
    old = read(current) if current.exists() else None
    if action == 'rollback':
        require(old and old['history'], '当前是首次登记的基线，没有更早的受管版本')
        commit, history = old['history'][-1], old['history'][:-1]
    else:
        commit = tip
        history = old['history'] if old else []
    if old and action == 'deploy':
        git('merge-base', '--is-ancestor', old['commit'], tip)
    b = source.package(commit)
    a = previous_state(source, old) if old else b
    changes = delta(a, b)
    keys = a.keys() | b.keys()
    verify(ROOTS, a, keys)
    if action == 'deploy' and old and changes:
        history = history + [old['commit']]
    target = build_state(commit, b, history)
    labels = affected_services(a, b)
    result = {'status': 'verified' if old else 'baseline_matches', 'current': old and old['commit'],
              'target': commit, 'managed_files': len(b), 'changes': ['/'.join(k) for k in changes],
              'affected_services': labels, 'previous': history[-1] if history else None}
    if action == 'status':
        warnings = []
        for label in (*WORKERS, SWAP, TRANSLATE, BRIDGE, GUARD):
            try:
                read_plist(label)
            except RuntimeError as exc:
                warnings.append(str(exc))
        if warnings:
            result['warnings'] = warnings
        if changes:
            try:
                Mini(labels, '', main_unknowns).preflight()
            except (RuntimeError, OSError, ValueError, KeyError) as error:
                result['blocked'] = str(error)
        return result
    if action == 'deploy' and old == target:
        return {**result, 'status': 'unchanged'}
    controller = Mini(labels, '', main_unknowns, idle_timeout)
    if changes:
        for role, name in changes:
            require(path_for(ROOTS, (role, name)).parent.is_dir(),
                    f'目标目录尚未准备 {role}/{name}')
        controller.preflight()
    validate_candidate(source.export(commit), b, work)
    require(head(action == 'deploy') == tip, '验证时 main 发生变化')
    verify(ROOTS, a, keys)
    if action == 'check':
        if changes:
            Mini(labels, '', main_unknowns).preflight()
        return {**result, 'status': 'checked'}
    token = uuid.uuid4().hex
    if not changes:
        # Register an exact match outside all running directories, without stopping services.
        before = schedule_hashes()
        states = {label: launch_state(label) for label in (*WORKERS, SWAP, TRANSLATE, BRIDGE)}
        require(set(states.values()) == {'running'}, '生产监听未全部运行')
        require(before == schedule_hashes(), '调度发生变化')
        save(STORE/(token+'.json'), {'commit': commit, 'source_files': len(b),
                                     'services': states, 'schedules': before, 'writes': 0})
    controller.token = token
    transaction(STORE, ROOTS, a, b, old, target, controller)
    return {**result, 'status': 'registered' if not changes else 'rolled_back' if action == 'rollback'
            else 'deployed', 'id': token, 'current': commit}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('status', 'check', 'deploy', 'rollback', 'recover'))
    parser.add_argument('--preserve-main-unknowns', type=Path, help='核验并保留主表已隔离的原未知回执')
    parser.add_argument('--wait-for-idle', type=int, default=0, metavar='SECONDS',
                        help='部署前等待暂时的在途操作停止，期间不重试任何业务请求')
    args = parser.parse_args()
    require(0 <= args.wait_for_idle <= 900 and (args.action == 'deploy' or not args.wait_for_idle),
            '仅部署支持 0 到 900 秒的自然收尾等待')
    os.umask(0o077)
    require(socket.gethostname() == 'GGdeMac-mini.local' and REPO == HOME/'ua-dev' and
            Path(sys.prefix) == REPO/'.venv', '请使用 Mini 的 ~/oliver/ua-dev/scripts/mini-release')
    for p in (*ROOTS.values(), STATE, STORE):
        require(p.resolve() == p and (p == STORE or p.is_dir()), f'部署位置不符 {p}')
    for r in ('daily', 'watcher'):
        for name in ('.env', '.venv', 'data/deployment', 'data/replica-cli', 'data/replica-main-table-worker'):
            require((ROOTS[r]/name).resolve(strict=True) == STATE/name, f'持久数据路径变化 {r}/{name}')
    for name in ('config', 'skills'):
        require((ROOTS['watcher']/name).resolve(strict=True) == ROOTS['daily']/name, '周监听共享路径变化')
    require((ROOTS['weekly']/'.env').resolve(strict=True) == STATE/'.env', '周采集环境路径变化')
    if (PLISTS/(AFMUSE_MAIN+'.plist')).exists():
        read_plist(AFMUSE_MAIN)
        WORKERS[AFMUSE_MAIN] = STATE/'data/replica-main-table-afmuse-worker'
    if (PLISTS/(AFMUSE_WEEK+'.plist')).exists():
        read_plist(AFMUSE_WEEK)
        WORKERS[AFMUSE_WEEK] = STATE/'data/replica-weekly-table-afmuse-worker'
    STORE.mkdir(exist_ok=True, mode=0o700)
    require(STORE.stat().st_uid == os.getuid() and not STORE.stat().st_mode & 0o077,
            '发布记录目录权限不安全')
    for sig in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, lambda *_: sys.exit(1))
    with lock(STORE/'release.lock', create=True), tempfile.TemporaryDirectory(dir=STORE) as tmp:
        audit = read(args.preserve_main_unknowns) if args.preserve_main_unknowns else None
        print(json.dumps(execute(args.action, Sources(tmp), Path(tmp), audit, args.wait_for_idle),
                         ensure_ascii=False, indent=2))


if __name__ == '__main__':
    try:
        main()
    except (RuntimeError, OSError, subprocess.SubprocessError, ValueError, KeyError) as e:
        print(f'发布检查未通过 {e}', file=sys.stderr)
        sys.exit(1)
