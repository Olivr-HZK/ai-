"""Exercise the actual publisher on isolated paths. Never contact launchd or the network."""
from contextlib import nullcontext
from pathlib import Path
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
    clock.now.return_value.hour = 3
    with pytest.raises(RuntimeError, match='调度'):
        release.idle([release.SWAP])
