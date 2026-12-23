import json
"""Exercise the actual publisher on isolated paths. Never contact launchd or the network."""
from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock
import os
import sys
import time

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import mini_release as release


class Controller:
    labels = [release.SWAP]

    def __init__(self, token='a'*32):
        self.token = token
        self.calls = []
        self.failure = None

    def step(self, name):
        self.calls.append(name)
        if self.failure == name:
            self.failure = None
            raise RuntimeError('failure at ' + name)

    def locks(self):
        return nullcontext()

    def write_locks(self):
        return nullcontext()

    def preflight(self):
        self.step('preflight')

    def stop(self):
        self.step('stop')

    def stopped(self):
        self.step('stopped')

    def restore(self):
        self.step('restore')

    def healthy(self, started):
        self.step('health')


@pytest.fixture
def fixture(tmp_path):
    roots = {r: tmp_path/r for r in release.ROOTS}
    before, after = {}, {}
    for role, folder in roots.items():
        (folder/'ua_workflows').mkdir(parents=True)
        (folder/'data').mkdir()
        (folder/'data/receipt.json').write_bytes(b'unchanged')
        key = role, 'ua_workflows/shared_module.py'
        before[key], after[key] = (b'old', False), (b'new', False)
    before['weekly', 'ua_workflows/removed.py'] = b'old', False
    after['daily', 'ua_workflows/added.py'] = b'new', False
    release.install(roots, {}, before, before, {})
    store = tmp_path/'releases'
    store.mkdir()
    old = release.build_state('a'*40, before, [])
    new = release.build_state('b'*40, after, ['a'*40])
    release.save(store/'current.json', old)
    yield store, roots, before, after, old, new
    for d in roots.values():
        assert (d/'data/receipt.json').read_bytes() == b'unchanged'


def apply(bundle, controller, **kw):
    release.transaction(*bundle, controller, schedules=lambda: {'launch': 'same'},
                        checkpoints=kw.pop('checkpoints', lambda _: {}), **kw)


def test_release_and_manual_rollback(fixture):
    store, roots, a, b, old, new = fixture
    c = Controller()
    apply(fixture, c)
    assert c.calls == ['preflight', 'stop', 'stopped', 'stopped', 'restore', 'health']
    assert release.read(store/'current.json') == new
    assert (store/c.token/'before/weekly/ua_workflows/removed.py').read_bytes() == b'old'
    release.verify(roots, b, a.keys() | b.keys())
    apply((store, roots, b, a, new, old), Controller('b'*32))
    release.verify(roots, a, a.keys() | b.keys())
    assert release.read(store/'current.json') == old and not (store/'pending.json').exists()


def test_register_and_repeat_without_stopping(fixture):
    store, roots, a, _, old, _ = fixture
    c = Controller()
    for prior in [None, old]:
        apply((store, roots, a, a, prior, old), c)
    assert not c.calls


@pytest.mark.parametrize('failure', ['preflight', 'stop', 'stopped', 'restore', 'health'])
def test_failure_restores_before_and_services(fixture, failure):
    store, roots, a, b, old, _ = fixture
    c = Controller()
    c.failure = failure
    with pytest.raises(RuntimeError, match='failure at'):
        apply(fixture, c)
    release.verify(roots, a, a.keys() | b.keys())
    assert not (store/'pending.json').exists()
    assert release.read(store/'current.json') == old
    if failure == 'preflight':
        assert c.calls == ['preflight']
    else:
        assert c.calls[-2:] == ['restore', 'health']


def test_checkpoint_change_rolls_back_code_only(fixture):
    store, roots, a, b, *_ = fixture
    with pytest.raises(RuntimeError, match='回执'):
        apply(fixture, Controller(), checkpoints=Mock(side_effect=[{'receipt': 'a'}, {'receipt': 'b'}]))
    release.verify(roots, a, a.keys() | b.keys())


def test_interrupted_write_can_recover(fixture, monkeypatch):
    store, roots, a, b, old, _ = fixture
    c = Controller()
    write = release.atomic
    def broken(path, data, *args):
        if path.name == 'shared_module.py' and 'before' not in path.parts:
            raise OSError('disk')
        write(path, data, *args)
    monkeypatch.setattr(release, 'atomic', broken)
    c.stopped = Mock(side_effect=[None, RuntimeError('power loss')])
    with pytest.raises(RuntimeError, match='power loss'):
        apply(fixture, c)
    assert (store/'pending.json').exists()
    monkeypatch.setattr(release, 'atomic', write)
    apply(fixture, Controller(), recover=True)
    release.verify(roots, a, a.keys() | b.keys())
    assert not (store/'pending.json').exists() and release.read(store/'current.json') == old


@pytest.mark.parametrize('mode', ['drift', 'symlink', 'hardlink'])
def test_refuse_local_changes_and_links(fixture, mode):
    store, roots, a, *_ = fixture
    p = release.path_for(roots, next(iter(a)))
    target = roots['daily']/'data/receipt.json'
    p.unlink()
    if mode == 'drift':
        p.write_bytes(b'drift')
    elif mode == 'symlink':
        p.symlink_to(target)
    else:
        os.link(target, p)
    c = Controller()
    with pytest.raises(RuntimeError):
        apply(fixture, c)
    assert not c.calls


def test_source_profiles_and_protected_paths():
    py = 'ua_workflows/afizzy_daily.py'
    for path in ['.env', 'data/foo.py', '.venv/bin/python', 'ua_workflows/../data/test.py',
                 'config/production.json', 'scripts/mini_release.py', '/tmp/f.py', 'acceptance/embedding-cache/x']:
        assert not any(release.managed(r, path) for r in release.ROOTS)
    assert release.managed('weekly', 'acceptance/embed.py')
    assert not release.managed('watcher', 'config/social_chat_browser_daily.json')
    current = {py: b'main'}
    assert release.project('daily', {py: b'live'}, current, current, [])['daily', py] == b'live'
    with pytest.raises(RuntimeError, match='promote'):
        release.project('daily', {py: b'live'}, current, {py: b'other'}, [])
    assert release.project('daily', {py: b'live'}, current, current, [py])['daily', py] == b'main'


def test_lock_contention_and_service_scope(tmp_path):
    p = tmp_path/'lock'
    with release.lock(p, create=True), pytest.raises(RuntimeError):
        with release.lock(p):
            pytest.fail('concurrent release')
    assert release.services([]) == []
    assert release.services([('weekly', 'acceptance/embed.py')]) == [release.SWAP]
    assert release.WEEK in release.services([('watcher', 'scripts/replica_supervisor.py')])
    assert release.BRIDGE in release.services([('daily', 'ua_workflows/replica_auth_bridge.py')])


def test_live_preflight_blocks_processing_and_stale_status(monkeypatch):
    monkeypatch.setattr(release, 'processes', lambda: '')
    clock = Mock()
    clock.now.return_value.hour, clock.now.return_value.minute = 15, 0
    clock.now.return_value.weekday.return_value = 3
    monkeypatch.setattr(release, 'datetime', clock)
    status = dict(at=time.time(), active_groups=[], preparing=[], processes={}, ready=[])
    monkeypatch.setattr(release, 'read', lambda path: status)
    release.idle([release.SWAP])
    for key, value in [('at', 0), ('processes', {'a': 7}), ('active_groups', ['a']), ('ready', ['a'])]:
        monkeypatch.setattr(release, 'read', lambda path: {**status, key: value})
        with pytest.raises(RuntimeError, match='换人池'):
            release.idle([release.SWAP])
    reserved = {**status, 'reserved': {'source1': 'recHeld'}}
    record = {'record_id': 'recHeld', 'video_key': 'source1', 'phase': 'quarantined'}
    monkeypatch.setattr(release, 'read', lambda path: record if path.name == 'recHeld.json' else reserved)
    release.idle([release.SWAP])
    record['phase'] = 'orphaned'
    with pytest.raises(RuntimeError, match='保留任务'):
        release.idle([release.SWAP])
    clock.now.return_value.hour = 3
    with pytest.raises(RuntimeError, match='调度'):
        release.idle([release.SWAP])


def test_ready_swap_rows_can_be_paused_only_before_any_claim_or_receipt(monkeypatch, tmp_path):
    pool = tmp_path/'data/replica-pool-run'
    (pool/'scheduler/records').mkdir(parents=True)
    (pool/'ck').mkdir()
    rid = 'recUnclaimed'
    status = dict(at=time.time(), active_groups=[], preparing=[], processes={}, ready=[rid])
    monkeypatch.setitem(release.ROOTS, 'daily', tmp_path)
    monkeypatch.setattr(release, 'processes', lambda: '')
    monkeypatch.setattr(release, 'read', lambda _: status)
    clock = Mock()
    clock.now.return_value.hour, clock.now.return_value.minute = 15, 0
    clock.now.return_value.weekday.return_value = 3
    monkeypatch.setattr(release, 'datetime', clock)
    release.idle([release.SWAP], locked_swap_rows={rid})
    with pytest.raises(RuntimeError, match='新的待领取'):
        release.idle([release.SWAP], locked_swap_rows=set())
    claim = pool/'scheduler'/'records'/f'{rid}.json'
    claim.write_text('{}')
    with pytest.raises(RuntimeError, match='已有领取或业务回执'):
        release.idle([release.SWAP], locked_swap_rows={rid})
    claim.unlink()
    (pool/'ck'/f'{rid[-8:]}-original-video.json').write_text('{}')
    with pytest.raises(RuntimeError, match='已有领取或业务回执'):
        release.idle([release.SWAP], locked_swap_rows={rid})


def test_deploy_preflight_waits_for_writes_and_still_rejects_unknown_receipts(monkeypatch):
    transient = RuntimeError('主表仍在提交、下载或回填，请等待本次请求收尾')
    blocked = RuntimeError('不能确认主表未知回执处于可保留状态 recBlocked')
    idle = Mock(side_effect=[transient, blocked])
    delay = Mock()
    monkeypatch.setattr(release, 'idle', idle)
    monkeypatch.setattr(release.time, 'sleep', delay)
    with pytest.raises(RuntimeError, match='未知回执'):
        release.Mini([release.MAIN], 'example', idle_timeout=5).preflight()
    delay.assert_called_once()
    assert idle.call_count == 2


def test_main_release_protects_afmuse_only_when_enrolled(monkeypatch, tmp_path):
    change = [('daily', 'ua_workflows/replica_main_table.py')]
    assert release.AFMUSE_MAIN not in release.services(change)
    monkeypatch.setitem(release.WORKERS, release.AFMUSE_MAIN, tmp_path)
    assert release.AFMUSE_MAIN in release.services(change)
    assert release.AFMUSE_MAIN not in release.services([('weekly', 'acceptance/embed.py')])


def test_weekly_release_protects_the_enrolled_afmuse_watcher(monkeypatch, tmp_path):
    change = [('watcher', 'ua_workflows/replica_main_table.py')]
    assert release.AFMUSE_WEEK not in release.services(change)
    monkeypatch.setitem(release.WORKERS, release.AFMUSE_WEEK, tmp_path)
    assert release.AFMUSE_WEEK in release.services(change)
    assert release.AFMUSE_WEEK not in release.services([('daily', 'ua_workflows/replica_main_table.py')])


def test_release_stops_only_the_detached_bridge_with_its_production_socket(monkeypatch):
    root = release.ROOTS['daily']
    uid = release.os.getuid()
    digest = release.hashlib.sha256(str(root).encode()).hexdigest()[:10]
    live = [(7236, uid)]
    stopped = []
    monkeypatch.setattr(release, 'owned_bridge_processes', lambda: list(live))
    monkeypatch.setattr(release, 'launch_state', lambda label: 'unloaded')
    monkeypatch.setattr(release, 'remove_inactive_bridge_socket', lambda *args: None)
    monkeypatch.setattr(release.subprocess, 'check_output',
                        lambda args, **kwargs: (f'p7236\nfcwd\nn{root}\n' if 'cwd' in args
                                                else f'p7236\nf7\nn/tmp/replica-cli-{uid}-{digest}.sock\n'))

    def stop(pid, sig):
        stopped.append((pid, sig))
        live.clear()

    monkeypatch.setattr(release.os, 'kill', stop)
    release.stop_owned_bridge()
    assert stopped == [(7236, release.signal.SIGTERM)]
    live.extend([(7236, uid), (7237, uid)])
    with pytest.raises(RuntimeError, match='无法唯一核对'):
        release.stop_owned_bridge()
    assert len(stopped) == 1


def test_release_only_removes_a_disconnected_owned_bridge_socket(monkeypatch):
    with TemporaryDirectory(dir='/tmp', prefix='mini-') as folder:
        lockfile = Path(folder)/'bridge.lock'
        lockfile.touch()
        path = Path(folder)/'bridge.sock'
        with release.socket.socket(release.socket.AF_UNIX) as server:
            server.bind(str(path))
        path.chmod(0o600)
        probe = Mock()
        monkeypatch.setattr(release.socket, 'socket', lambda *args: nullcontext(probe))
        probe.connect_ex.return_value = 0
        with pytest.raises(RuntimeError, match='仍有监听者'):
            release.remove_inactive_bridge_socket(path, lockfile)
        probe.connect_ex.return_value = release.errno.ECONNREFUSED
        release.remove_inactive_bridge_socket(path, lockfile)
        assert not path.exists()


def test_weekly_change_is_only_routed_to_installed_role():
    path = 'ua_workflows/afizzy_weekly.py'
    base, new = {path: b'base'}, {path: b'next'}
    assert release.project('watcher', {}, base, new, []) == {}
    assert release.project('daily', {}, base, new, []) == {}
    assert release.project('weekly', {path: b'prior'}, base, new, [path]) == {('weekly', path): b'next'}
    assert release.project('weekly', {path: b'prior'}, base, new, [], [path]) == {('weekly', path): b'prior'}


def test_watchers_with_unknowns_block_only_affected_release(monkeypatch):
    clock = Mock()
    clock.now.return_value.hour, clock.now.return_value.minute = 15, 0
    clock.now.return_value.weekday.return_value = 3
    monkeypatch.setattr(release, 'datetime', clock)
    monkeypatch.setattr(release, 'processes', lambda: '')
    status = dict(at=time.time(), active_groups=[], preparing=[], processes={}, ready=[])
    progress = {'all_terminal': True, 'counts': {'upload_unknown': 1}}
    monkeypatch.setattr(release, 'read', lambda path: progress if path.name == 'progress.json' else status)
    release.idle([release.SWAP])
    with pytest.raises(RuntimeError, match='未知回执'):
        release.idle([release.SWAP, release.MAIN])


def test_main_unknown_exception_requires_audited_byte_exact_parked_tasks(tmp_path):
    (tmp_path / 'items').mkdir()
    item = tmp_path / 'items/recKnown.json'
    item.write_text('{"record_id":"recKnown","stage":"upload_unknown"}')
    audit = {'checked_at': time.time(), 'records': {'recKnown': {
        'sha256': release.sha(item.read_bytes()), 'stage': 'upload_unknown',
        'http_status': 404, 'row_has_result': False, 'scope_account_verified': True}}}
    progress = {'counts': {'upload_unknown': 1}}
    release.verified_main_unknowns(tmp_path, progress, audit)
    item.write_text(item.read_text() + '\n')
    with pytest.raises(RuntimeError, match='可保留状态'):
        release.verified_main_unknowns(tmp_path, progress, audit)
    stable = release.read(item)
    audit['records']['recKnown']['identity_sha256'] = release.sha(json.dumps(stable, sort_keys=True).encode())
    release.save(item, {**stable, 'upload_check_after': time.time()})
    release.verified_main_unknowns(tmp_path, progress, audit)
    release.save(item, {**stable, 'request_id': 'different-request'})
    with pytest.raises(RuntimeError, match='可保留状态'):
        release.verified_main_unknowns(tmp_path, progress, audit)


def test_cooperative_main_pause_keeps_confirmed_inflight_job_without_replaying(tmp_path):
    (tmp_path/'items').mkdir()
    release.save(tmp_path/'items/recActive.json', {
        'record_id': 'recActive', 'stage': 'logo_accepted', 'job_id': 'replica-job', 'source_path': '/source.mp4'})
    path = tmp_path/'cli-state.json'
    ck = {'uploads': {'key': {'stage': 'uploaded', 'ids': ['replica-job'], 'identity': {'path': '/source.mp4'}}},
          'logos': {'replica-job': {'stage': 'logo_accepted',
                                  'receipt': {'id': 'replica-job', 'last_action': 'logo_replace'}}}}
    release.save(path, ck)
    audit = {'checked_at': time.time(), 'records': {}}
    progress = {'counts': {'logo_accepted': 1}}
    release.verify_main_pause(tmp_path, progress, audit)
    ck['logos']['replica-job']['stage'] = 'logo_intent'
    release.save(path, ck)
    with pytest.raises(RuntimeError, match='缺少已确认的原换 Logo 回执'):
        release.verify_main_pause(tmp_path, progress, audit)


def test_main_pause_only_accepts_an_intact_download_with_no_attachment_write(tmp_path):
    (tmp_path/'items').mkdir()
    (tmp_path/'results').mkdir()
    output = tmp_path/'results/video.mp4'
    output.write_bytes(b'verified video')
    item = {'record_id': 'recDownloaded', 'stage': 'downloaded', 'job_id': 'job1', 'source_path': '/file.mp4',
            'output': {'path': str(output), 'size': output.stat().st_size, 'full_decode_passed': True,
                       'sha256': release.sha(output.read_bytes())}}
    item_path = tmp_path/'items/recDownloaded.json'
    release.save(item_path, item)
    release.save(tmp_path/'cli-state.json', {
        'uploads': {'u': {'stage': 'uploaded', 'ids': ['job1'], 'identity': {'path': '/file.mp4'}}},
        'logos': {'job1': {'stage': 'logo_accepted', 'receipt': {'id': 'job1', 'last_action': 'logo_replace'}}},
    })
    progress = {'counts': {'downloaded': 1}}
    audit = {'checked_at': time.time(), 'records': {}}
    release.verify_main_pause(tmp_path, progress, audit)
    release.save(item_path, {**item, 'feishu_token': 'already-uploaded'})
    with pytest.raises(RuntimeError, match='缺少可续接'):
        release.verify_main_pause(tmp_path, progress, audit)
    release.save(item_path, item)
    output.write_bytes(b'untrusted data')
    with pytest.raises(RuntimeError, match='与原回执不符'):
        release.verify_main_pause(tmp_path, progress, audit)


def test_manual_pause_preserved(monkeypatch, tmp_path):
    worker = tmp_path/'pause-requested'
    worker.write_text('already paused')
    monkeypatch.setattr(release, 'WORKERS', {release.MAIN: tmp_path})
    monkeypatch.setattr(release, 'launch_state', lambda _: 'running')
    monkeypatch.setattr(release, 'idle', lambda *_: None)
    root = str(release.ROOTS['daily'])
    monkeypatch.setattr(release, 'read_plist', lambda label: {
        'WorkingDirectory': root, 'Label': label, 'ProgramArguments': [root+'/start']})
    controller = release.Mini([release.MAIN], 'a'*32)
    with pytest.raises(RuntimeError, match='人工暂停'):
        controller.preflight()
    assert worker.read_text() == 'already paused'


def test_invalid_agent_never_stopped(monkeypatch, tmp_path):
    monkeypatch.setattr(release, 'PLISTS', tmp_path)
    (tmp_path/(release.MAIN+'.plist')).write_text('["python","watcher"]')
    with pytest.raises(RuntimeError, match='禁止停服'):
        release.read_plist(release.MAIN)


def test_commands_from_baseline_through_rollback(fixture, monkeypatch):
    store, roots, a, b, old, new = fixture
    (store/'current.json').unlink()
    monkeypatch.setattr(release, 'ROOTS', roots)
    monkeypatch.setattr(release, 'STORE', store)
    tip = old['commit']
    source = Mock()
    source.package.side_effect = {old['commit']: a, new['commit']: b}.__getitem__
    monkeypatch.setattr(release, 'head', lambda check_remote=False: tip)
    monkeypatch.setattr(release, 'git', Mock())
    monkeypatch.setattr(release, 'Mini', lambda labels, token, main_unknowns=None, idle_timeout=0: Controller(token))
    monkeypatch.setattr(release, 'launch_state', lambda _: 'running')
    monkeypatch.setattr(release, 'schedule_hashes', lambda: {})
    monkeypatch.setattr(release, 'validate_candidate', Mock())
    transaction = release.transaction
    monkeypatch.setattr(release, 'transaction', lambda *args, **kw: transaction(
        *args, **kw, schedules=lambda: {}, checkpoints=lambda _: {}))

    def run(action):
        return release.execute(action, source, store)['status']

    assert run('deploy') == 'registered'
    assert release.read(store/'current.json') == old
    tip = new['commit']
    assert run('check') == 'checked'
    assert run('deploy') == 'deployed'
    assert run('deploy') == 'unchanged'
    assert release.read(store/'current.json') == new
    release.verify(roots, b, a.keys() | b.keys())
    assert run('rollback') == 'rolled_back'
    assert release.read(store/'current.json') == old
    release.verify(roots, a, a.keys() | b.keys())
    with pytest.raises(RuntimeError, match='基线'):
        run('rollback')


def test_batch_review_policy_does_not_restart_live_replica_workers():
    key = ('daily', 'config/social_chat_browser_daily.json')
    def package(version, appeal, table='original'):
        data = {'plugin_handoff': {'content_review_policy': {
            'version': version, 'female_oriented_appeal': appeal, 'real_person': 'exclude'}},
            'feishu': {'table_id': table}}
        return {key: (json.dumps(data).encode(), False),
                ('watcher', 'ua_workflows/social_chat_content_policy.py'): (version.encode(), False)}
    old = package('male-display-female-oriented-meme-v3', 'required')
    current = package('male-display-meme-v4', 'record_only')
    assert release.affected_services(old, current) == [release.SWAP]
    assert release.affected_services(current, old) == [release.SWAP]
    assert release.affected_services(old, old) == []
    for mixed in (package('unknown', 'record_only'), package('male-display-meme-v4', 'record_only', 'other'),
                  {**current, ('daily', 'ua_workflows/replica_main_table.py'): (b'changed', False)},
                  {**current, key: (b'{}', False)}, {**current, key: (b'{', False)}, {}):
        labels = release.affected_services(old, mixed)
        assert release.MAIN in labels and release.WEEK in labels and release.TRANSLATE in labels


def test_stop_waits_for_swap_children_but_rechecks_before_install(monkeypatch):
    child = '123 python scripts/replica_pool_watch.py'
    run = '456 python scripts/replica_pool_run.py --run-dir data/replica-pool-run'
    translate = '789 python scripts/replica_pool_run.py --run-dir data/replica-pool-translate'
    monkeypatch.setattr(release, 'launch_state', lambda _: 'unloaded')
    snapshots = Mock(side_effect=[child, run, translate, translate, child])
    monkeypatch.setattr(release, 'processes', snapshots)
    monkeypatch.setattr(time, 'sleep', lambda _: None)
    controller = release.Mini([release.SWAP], 'test')
    controller.stop()
    assert snapshots.call_count == 4
    with pytest.raises(RuntimeError, match='仍有换人进程'):
        controller.stopped()
