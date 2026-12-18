"""Real flock claims and controlled processes exercise the continuous dispatcher."""
from concurrent.futures import Future, ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import threading
from unittest.mock import Mock, patch

import pytest

from ua_workflows.replica_pool_scheduler import (
    PoolScheduler, acquire, claimed_row, eligible, group_lock_path, held, input_signature, record_lock_path,
)
from ua_workflows.replica_pool_state import source_reservation_path
from ua_workflows.replica_studio_api import save_private
from scripts import replica_pool_run as pool


def row(rid, source='A', status='', **fields):
    return {'record_id': rid, 'fields': {'需求名称': rid, '需求类型': '替换人物',
            '需求状态': '已验收', '复刻状态': status,
            '原视频': [{'file_token': rid + '-token', 'name': source + '.mp4', 'size': 1}],
            '人物参考图': [{'file_token': rid + '-picture', 'name': 'person.png', 'size': 1}], **fields}}


class ImmediatePool:
    def submit(self, function, *args):
        future = Future()
        try: future.set_result(function(*args))
        except Exception as error: future.set_exception(error)
        return future

    def shutdown(self, **kwargs): pass


class Process:
    serial = 0
    def __init__(self, admission, record_fd, group_fd):
        Process.serial += 1; self.pid = 10000 + Process.serial
        self.returncode = None; self.admission = admission
        # dup, like inherited child FDs, keeps the open-file-description lock.
        self.fds = [os.dup(record_fd), os.dup(group_fd)]

    def poll(self): return self.returncode

    def finish(self, result=True):
        if result:
            path = Path(self.admission['result_path']); path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text('{"phase":"finished"}')
        for fd in self.fds: os.close(fd)
        self.fds = []; self.returncode = 0


@pytest.fixture
def setup(tmp_path):
    records = [row('a1'), row('a2'), row('b', 'B')]
    launched = []
    def launch(record, admission, *fds):
        process = Process(admission, *fds); launched.append((record, process)); return process
    def prepare(record):
        key = record['fields']['原视频'][0]['name']
        return {'video_key': key, 'source_path': None}
    scheduler = PoolScheduler(tmp_path, lambda: records, prepare, launch, max_workers=2,
                              preparers=ImmediatePool(), clock=lambda: 100)
    yield scheduler, records, launched, prepare, launch
    for _, process in launched:
        if process.fds: process.finish()
    scheduler.close()


def tick(scheduler, count=3):
    for _ in range(count): scheduler.tick()


def test_mandatory_product_leaves_approved_rows_idle_until_selected(setup):
    scheduler, rows, launched, *_ = setup
    scheduler.require_product = True
    tick(scheduler)
    assert launched == [] and scheduler.ready == {}
    rows[0]['fields']['产品'] = 'afmuse'
    tick(scheduler)
    assert [row['record_id'] for row, _ in launched] == ['a1']


def test_v2_reservation_survives_worker_exit_and_blocks_only_the_same_source(setup):
    scheduler, _, launched, *_ = setup
    same_source, other_source = 'a' * 64, 'b' * 64
    scheduler.prepare = lambda record: {'video_key': other_source if record['record_id'] == 'b' else same_source}
    reservation = source_reservation_path(scheduler.root, same_source)
    save_private(reservation, {'record_id': 'v2-row', 'stage': 'generation'})
    tick(scheduler)
    assert [record['record_id'] for record, _ in launched] == ['b']
    assert not held(group_lock_path(scheduler.root, same_source))
    reservation.unlink()
    tick(scheduler)
    assert [record['record_id'] for record, _ in launched] == ['b', 'a1']


def test_different_sources_run_together_while_same_source_waits(setup):
    scheduler, rows, launched, *_ = setup
    tick(scheduler)
    assert [r['record_id'] for r, _ in launched] == ['a1', 'b']
    assert held(record_lock_path(scheduler.root, 'a1'))
    assert not held(record_lock_path(scheduler.root, 'a2'))
    assert held(group_lock_path(scheduler.root, 'A.mp4'))


def test_waiting_same_source_does_not_fill_a_worker_slot(setup):
    scheduler, rows, launched, *_ = setup
    tick(scheduler)
    rows.append(row('c', 'C'))
    rows[2]['fields']['复刻状态'] = '已完成'; launched[1][1].finish()
    tick(scheduler)
    assert [r['record_id'] for r, _ in launched] == ['a1', 'b', 'c']


def test_same_source_next_row_starts_after_result_delivery(setup):
    scheduler, rows, launched, *_ = setup
    tick(scheduler)
    rows[0]['fields']['复刻状态'] = '已完成'; launched[0][1].finish()
    tick(scheduler)
    assert [r['record_id'] for r, _ in launched] == ['a1', 'b', 'a2']


def test_browser_auth_breaker_pauses_only_selective_rows_and_resumes_when_ready(tmp_path):
    from ua_workflows.replica_role_selection import ROLE_SELECTION_FIELD

    now = [1000.0]
    bridge = [None]  # Bridge initially down
    records = [
        row('sel1', 'S1', **{ROLE_SELECTION_FIELD: ['C1']}),
        row('sel2', 'S2', **{ROLE_SELECTION_FIELD: ['C1']}),
        row('ord1', 'O1'),
    ]
    launched = []

    def launch(record, admission, *fds):
        proc = Process(admission, *fds)
        launched.append((record, proc))
        return proc

    def prepare(record):
        return {'video_key': record['fields']['原视频'][0]['name'], 'source_path': None}

    scheduler = PoolScheduler(
        tmp_path, lambda: records, prepare, launch, max_workers=3,
        preparers=ImmediatePool(), clock=lambda: now[0], selective=True,
        can_launch=lambda rec, ts: pool.browser_auth_ready(tmp_path, rec, ts, probe_bridge=lambda: bridge[0]),
    )
    try:
        tick(scheduler)
        # Ordinary device-mode row launches normally; both selective rows are circuit-broken.
        assert [r['record_id'] for r, _ in launched] == ['ord1']
        status = json.loads((tmp_path / 'scheduler' / 'status.json').read_text())
        assert set(status['paused_launch'].get('read_failed', [])) == {'sel1', 'sel2'}

        # Bridge recovers, but cooldown still active until now + 180s -> still paused.
        bridge[0] = {'authenticated': True}
        now[0] += 60
        tick(scheduler)
        assert [r['record_id'] for r, _ in launched] == ['ord1']

        # After cooldown expires, probe succeeds, breaker clears, and selective rows launch.
        now[0] += 130
        tick(scheduler)
        assert {r['record_id'] for r, _ in launched} == {'ord1', 'sel1', 'sel2'}
        assert not pool.browser_auth_breaker_path(tmp_path).exists()
    finally:
        for _, proc in launched:
            if proc.fds:
                proc.finish()
        scheduler.close()


def test_cast_input_wait_releases_source_and_later_claims_current_attachments(setup):
    scheduler, rows, launched, *_ = setup
    tick(scheduler)
    first = rows[0]['fields']
    first['复刻状态'] = pool.WAITING_FOR_CAST_INPUT
    launched[0][1].finish()
    tick(scheduler)
    assert [r['record_id'] for r, _ in launched] == ['a1', 'b', 'a2']
    first['人物参考图'] = [{'file_token': 'new-order', 'name': 'updated.png', 'size': 5}]
    tick(scheduler)
    assert len(launched) == 3
    first['复刻状态'] = '继续执行'
    rows[1]['fields']['复刻状态'] = '已完成'
    launched[2][1].finish()
    tick(scheduler)
    assert launched[3][0]['record_id'] == 'a1'
    assert launched[3][1].admission['portraits'] == first['人物参考图']
    assert not launched[3][1].admission['recover']


def test_waiting_for_selective_swap_does_not_claim_or_serialize_another_demand(setup):
    scheduler, rows, launched, *_ = setup
    rows[0]['fields']['要替换的人物'] = ['C2']
    rows[0]['fields']['复刻状态'] = '继续执行'
    rows[1]['fields']['要替换的人物'] = []
    tick(scheduler)
    assert [record['record_id'] for record, _ in launched] == ['a2', 'b']
    status = json.loads((scheduler.folder / 'status.json').read_text())
    assert status['waiting_for_selective_swap'] == ['a1']
    assert 'a1' not in scheduler.jobs


def test_selection_added_after_preparation_is_held_before_launch(setup):
    scheduler, rows, launched, *_ = setup
    scheduler.tick()
    assert 'a1' in scheduler.preparing
    rows[0]['fields']['要替换的人物'] = ['C2']
    tick(scheduler)
    assert [record['record_id'] for record, _ in launched] == ['a2', 'b']
    assert 'a1' not in scheduler.ready and 'a1' not in scheduler.jobs


def test_active_scan_accepts_new_video_without_waiting_for_running_video(setup):
    scheduler, rows, launched, *_ = setup
    del rows[1:]
    tick(scheduler); assert len(launched) == 1
    rows.append(row('new', 'NEW'))
    tick(scheduler)
    assert len(launched) == 2 and launched[0][1].returncode is None


def test_controller_restart_preserves_inherited_claims_and_capacity(setup):
    scheduler, rows, launched, prepare, launch = setup
    tick(scheduler)
    restarted = PoolScheduler(scheduler.root, lambda: rows, prepare, launch, max_workers=2,
                              preparers=ImmediatePool())
    rows.append(row('c', 'C')); tick(restarted)
    assert len(launched) == 2
    assert restarted.jobs['a1']['phase'] == 'running'
    restarted.close()


def test_orphaned_worker_gets_recovery_admission_not_a_second_normal_admission(setup):
    scheduler, rows, launched, *_ = setup
    tick(scheduler)
    rows[0]['fields']['复刻状态'] = '换人中'
    launched[0][1].finish(result=False)
    tick(scheduler)
    assert len(launched) == 3
    assert launched[-1][1].admission['recover'] is True


def test_unowned_busy_row_is_not_reset_or_dispatched(setup):
    scheduler, rows, launched, *_ = setup
    rows[:] = [row('old', status='换人中'), row('new', 'B')]
    tick(scheduler)
    assert [r['record_id'] for r, _ in launched] == ['new']
    assert rows[0]['fields']['复刻状态'] == '换人中'


def test_explicit_adoption_recovers_only_same_input_and_source(setup):
    scheduler, rows, launched, *_ = setup
    rows[:] = [row('old', status='换人中')]
    scheduler.adopt(rows[0], 'A.mp4'); tick(scheduler)
    assert launched[0][1].admission['recover'] is True
    with pytest.raises(ValueError): scheduler.adopt(rows[0], 'A.mp4')


def test_changed_recovery_source_is_held_without_launch(setup):
    scheduler, rows, launched, *_ = setup
    rows[:] = [row('old', status='换人中')]
    scheduler.adopt(rows[0], 'different-sha'); tick(scheduler)
    assert not launched
    assert scheduler.jobs['old']['error'] == 'source changed during recovery'


def test_cancel_during_preparation_is_not_dispatched(setup):
    scheduler, rows, launched, *_ = setup
    scheduler.tick()
    for r in rows: r['fields']['复刻状态'] = '待补充信息'
    tick(scheduler)
    assert not launched


def test_stale_eligible_snapshot_after_finish_does_not_replay(setup):
    scheduler, rows, launched, *_ = setup
    rows[:] = rows[:1]; tick(scheduler)
    launched[0][1].finish(); tick(scheduler, 6)
    assert len(launched) == 1
    rows[0]['fields']['复刻状态'] = '需人工处理'; scheduler.tick()
    rows[0]['fields']['复刻状态'] = '继续执行'; tick(scheduler)
    assert len(launched) == 2


def test_completed_result_survives_parent_restart_and_stale_snapshot(setup):
    scheduler, rows, launched, prepare, launch = setup
    rows[:] = rows[:1]; tick(scheduler); launched[0][1].finish()
    restarted = PoolScheduler(scheduler.root, lambda: rows, prepare, launch, preparers=ImmediatePool())
    tick(restarted)
    assert len(launched) == 1
    restarted.close()


def test_uncertain_worker_holds_its_video_but_other_videos_continue(setup):
    scheduler, rows, launched, *_ = setup
    tick(scheduler)
    process = launched[0][1]
    path = Path(process.admission['result_path']); path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('{"phase":"uncertain"}'); process.finish(result=False)
    rows[0]['fields']['复刻状态'] = '需人工处理'
    tick(scheduler)
    assert len(launched) == 2
    assert scheduler.jobs['a1']['phase'] == 'quarantined'
    # A stale empty status is not an acknowledgement to repeat anything.
    rows[0]['fields']['复刻状态'] = ''; tick(scheduler)
    assert len(launched) == 2
    rows[0]['fields']['复刻状态'] = '继续执行'; tick(scheduler)
    assert len(launched) == 3 and launched[-1][1].admission['recover'] is True


def test_worker_limit_is_bounded_across_distinct_sources(setup):
    scheduler, rows, launched, *_ = setup
    rows[:] = [row(str(i), str(i)) for i in range(8)]
    tick(scheduler, 8)
    assert len(launched) == 2


def test_changed_inputs_while_preparing_are_not_dispatched(setup):
    scheduler, rows, launched, prepare, _ = setup
    rows[:] = rows[:1]
    class PendingPool(ImmediatePool):
        def __init__(self): self.futures = []
        def submit(self, function, *args):
            future = Future(); self.futures.append(future); return future
    pending = PendingPool(); scheduler.preparers = pending
    scheduler.tick()
    rows[0]['fields']['人物参考图'][0]['file_token'] = 'changed'
    pending.futures[0].set_result(prepare(rows[0]))
    scheduler.tick()
    assert not launched and len(pending.futures) == 2
    pending.futures[1].set_result(prepare(rows[0])); scheduler.tick()
    assert len(launched) == 1


def test_controller_lock_prevents_duplicate_scanning_or_account_access(tmp_path):
    import argparse
    root = tmp_path / 'run'
    fd = acquire(root / 'scheduler/controller.lock')
    args = argparse.Namespace(run_dir=str(root), plan=False, only=None, redo_unverified=False,
                              types='替换人物', scan_interval=10)
    try:
        with patch.object(pool, 'scheduler_account') as auth:
            pool.run_watch(args)
        auth.assert_not_called()
    finally:
        os.close(fd)


def test_pool_search_paginates_and_rejects_repeated_cursors():
    reader = Mock(test_record=None, pool_table=pool.POOL)
    reader.fe.side_effect = [{'items': [row('a')], 'has_more': True, 'page_token': 'page2'},
                             {'items': [row('b')], 'has_more': False}]
    assert [r['record_id'] for r in pool.pool_rows(reader)] == ['a', 'b']
    reader.fe.side_effect = [{'items': [], 'has_more': True, 'page_token': 'same'}] * 2
    with pytest.raises(RuntimeError, match='分页'):
        pool.pool_rows(reader)


def test_test_pool_reads_only_the_pinned_record():
    reader = Mock(test_record='rec136', pool_table=pool.TEST_POOL)
    reader.fe.return_value = {'record': row('rec136')}
    assert pool.pool_rows(reader) == [row('rec136')]
    reader.fe.assert_called_once_with(
        'GET', f'bitable/v1/apps/{pool.APP}/tables/{pool.TEST_POOL}/records/rec136',
        params={'user_id_type': 'open_id'},
    )
    reader.fe.return_value = {'record': row('another')}
    with pytest.raises(ValueError, match='ID'):
        pool.pool_rows(reader)


def test_selective_opt_in_claims_current_roles_without_freezing_stale_references(setup):
    scheduler, rows, launched, *_ = setup
    scheduler.selective = True
    selected = rows[0]
    selected['fields']['要替换的人物'] = ['C3']
    tick(scheduler)
    assert [record['record_id'] for record, _ in launched] == ['a1', 'b']
    admission = launched[0][1].admission
    assert claimed_row(selected, admission['signature'], admission['portraits'], True)
    selected['fields']['人物参考图'][0]['file_token'] = 'new-picture'
    assert claimed_row(selected, admission['signature'], admission['portraits'], True) is None
    selected['fields']['人物参考图'] = admission['portraits']
    selected['fields']['要替换的人物'] = ['C2']
    assert claimed_row(selected, admission['signature'], admission['portraits'], True) is None


def test_preparation_does_not_block_scans(setup):
    scheduler, rows, launched, prepare, _ = setup
    gate = threading.Event(); entered = threading.Event()
    def slow(record): entered.set(); gate.wait(2); return prepare(record)
    real = ThreadPoolExecutor(max_workers=2)
    scheduler.preparers = real; scheduler.prepare = slow
    try:
        scheduler.tick(); assert entered.wait(1)
        rows.append(row('added', 'C'))
        scheduler.tick()
        assert not launched
    finally:
        gate.set(); real.shutdown(wait=True)


def test_signature_ignores_temp_urls_but_binds_reference_order_and_tokens():
    value = row('a'); signature = input_signature(value)
    value['fields']['原视频'][0]['url'] = 'https://temporary.invalid/new'
    assert input_signature(value) == signature
    value['fields']['人物参考图'][0]['file_token'] = 'new-token'
    assert input_signature(value) != signature


@pytest.mark.parametrize('status', ['已完成', '换人中', '待补充信息', '失败', '需人工处理', '拼接中'])
def test_protected_statuses_are_not_eligible(status):
    assert not eligible(row('a', status=status))


def test_actual_source_bytes_group_alias_filenames_and_tokens(tmp_path):
    auth = {'account_id': 'offline'}
    one = row('a', 'first-name'); two = row('b', 'renamed')
    def download(self, att, destination):
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(b'identical actual media'); return destination
    with patch.object(pool, 'Feishu'), patch.object(pool.Runner, 'download', download):
        a = pool.prepare_pool_source(one, tmp_path, auth)
        b = pool.prepare_pool_source(two, tmp_path, auth)
    assert a['source_path'] != b['source_path']
    assert a['video_key'] == b['video_key'] == hashlib.sha256(b'identical actual media').hexdigest()


def test_service_cleanup_does_not_match_translation_worker():
    import re
    shell = (Path(__file__).resolve().parents[1] / 'scripts/replica_pool_service.sh').read_text()
    pattern = next(line.split('"')[1] for line in shell.splitlines() if 'pkill -f "scripts/replica_pool_run.py' in line)
    pattern = pattern.replace('[[:space:]]', r'\s')
    assert re.search(pattern, 'python scripts/replica_pool_run.py --auth-mode device --run-dir data/replica-pool-run --watch')
    assert not re.search(pattern, 'python scripts/replica_pool_run.py --auth-mode device --run-dir data/replica-pool-translate --types 替换语言')


@pytest.mark.parametrize('change', ['none', 'inputs', 'source', 'frozen_refs', 'clear_product'])
def test_real_worker_entry_checks_admission_and_uses_its_own_checkpoint(tmp_path, change):
    import argparse
    record = row('recWorker', 产品='afizzy')
    source = tmp_path / 'source.mp4'; source.write_bytes(b'prepared source')
    key = hashlib.sha256(source.read_bytes()).hexdigest()
    result_path = tmp_path / 'worker-result.json'
    admission = {'record_id': record['record_id'], 'signature': input_signature(record),
                 'video_key': key, 'source_path': str(source), 'run_id': 'run-one',
                 'recover': False, 'result_path': str(result_path)}
    folder = tmp_path / 'scheduler/records'; folder.mkdir(parents=True)
    if change == 'frozen_refs':
        admission['portraits'] = [a.copy() for a in record['fields']['人物参考图']]
    (folder / 'recWorker.json').write_text(json.dumps(admission))
    record_fd = acquire(record_lock_path(tmp_path, 'recWorker'))
    group_fd = acquire(group_lock_path(tmp_path, key))
    args = argparse.Namespace(run_dir=str(tmp_path), worker_record='recWorker', auth_mode='device',
                              claim_fd=record_fd, group_fd=group_fd, test_record=None,
                              reuse_selective_evidence=None, selective_swap=False)
    seen = []
    def execute(runner, current):
        assert runner.ck.path == tmp_path / 'row-checkpoints/recWorker.json'
        assert held(record_lock_path(tmp_path, 'recWorker'))
        assert held(group_lock_path(tmp_path, key))
        if change == 'frozen_refs':
            assert current['fields']['人物参考图'][0]['file_token'] == 'recWorker-picture'
        seen.append(current['record_id'])
        return 'finished'
    if change in {'inputs', 'frozen_refs'}: record['fields']['人物参考图'][0]['file_token'] = 'changed'
    if change == 'clear_product': record['fields'].pop('产品')
    if change == 'source': source.write_bytes(b'changed source')
    with patch.object(pool, 'scheduler_account', return_value=(Mock(), {'account_id': 'offline'})), \
         patch.object(pool, 'Feishu'), patch.object(pool, 'pool_rows', return_value=[record]), \
         patch.object(pool, 'source_audio_error', return_value=''), \
         patch.object(pool, 'execute_row', side_effect=execute):
        if change == 'source':
            with pytest.raises(RuntimeError, match='SHA256'):
                pool.run_worker(args)
        else:
            pool.run_worker(args)
    assert seen == (['recWorker'] if change in {'none', 'frozen_refs'} else [])
    assert not held(record_lock_path(tmp_path, 'recWorker'))
    assert not held(group_lock_path(tmp_path, key))
    assert json.loads(result_path.read_text())['phase'] == {
        'source': 'uncertain', 'inputs': 'superseded', 'none': 'finished',
        'frozen_refs': 'finished', 'clear_product': 'superseded'}[change]


def test_parallel_workers_only_read_existing_account_pin(tmp_path):
    import argparse
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from scripts import replica_pool_run as pool
    pin = tmp_path / 'scheduler/account.json'
    pin.parent.mkdir()
    pin.write_text('{"account_id":"offline"}')
    original = pin.read_bytes()
    barrier = threading.Barrier(3)
    api = Mock()
    def authenticate():
        barrier.wait(timeout=5)
        return {'account_id': 'offline'}
    api.authenticate.side_effect = authenticate
    args = argparse.Namespace(run_dir=str(tmp_path), auth_mode='device')
    with patch.object(pool.ReplicaAPI, 'configured', return_value=api), \
         patch.object(pool, 'save_private', side_effect=AssertionError('worker must not write pin')) as save:
        with ThreadPoolExecutor(max_workers=3) as workers:
            results = list(workers.map(lambda _: pool.scheduler_account(args, paid=True), range(3)))
    assert all(auth['account_id'] == 'offline' for _, auth in results)
    assert pin.read_bytes() == original
    assert not pin.with_suffix('.json.tmp').exists()
    save.assert_not_called()


def test_worker_with_missing_pin_cannot_create_or_authenticate(tmp_path):
    import argparse
    from scripts import replica_pool_run as pool
    with patch.object(pool.ReplicaAPI, 'configured') as configure:
        with pytest.raises(RuntimeError, match='账号绑定缺失'):
            pool.scheduler_account(argparse.Namespace(run_dir=str(tmp_path), auth_mode='device'), paid=True)
    configure.assert_not_called()
    assert not (tmp_path / 'scheduler/account.json').exists()


def test_controller_creates_account_pin_before_launch(tmp_path):
    import argparse
    from scripts import replica_pool_run as pool
    api = Mock(); api.authenticate.return_value = {'account_id': 'offline'}
    with patch.object(pool.ReplicaAPI, 'configured', return_value=api):
        pool.scheduler_account(argparse.Namespace(run_dir=str(tmp_path), auth_mode='device'))
    assert json.loads((tmp_path / 'scheduler/account.json').read_text()) == {'account_id': 'offline'}


def test_account_pin_conflict_prevents_authentication(tmp_path):
    import argparse
    (tmp_path / 'scheduler').mkdir()
    (tmp_path / 'scheduler/account.json').write_text('{"account_id":"one"}')
    (tmp_path / 'checkpoint.json').write_text('{"account_id":"another"}')
    with patch.object(pool.ReplicaAPI, 'configured') as configured:
        with pytest.raises(RuntimeError, match='账号与原断点'):
            pool.scheduler_account(argparse.Namespace(run_dir=str(tmp_path), auth_mode='device'))
    configured.assert_not_called()


def test_no_audio_video_is_detected_before_paid_work(tmp_path):
    import shutil
    import subprocess
    ffmpeg = shutil.which('ffmpeg')
    if not ffmpeg: pytest.skip('ffmpeg required')
    path = tmp_path / 'silent-no-track.mp4'
    subprocess.run([ffmpeg, '-v', 'error', '-f', 'lavfi', '-i', 'color=c=blue:s=32x32:r=30',
                    '-t', '0.2', '-an', '-c:v', 'libx264', '-pix_fmt', 'yuv420p', str(path)], check=True)
    assert '没有音轨' in pool.source_audio_error(path)


@pytest.mark.parametrize('reviewed', [True, False])
def test_continue_rechecks_changed_quarantined_input_without_replaying_old_claim(setup, reviewed):
    scheduler, rows, launched, *_ = setup
    old = row('old', 'OLD')
    rows[:] = [row('old', 'NEW', '继续执行'), row('next', 'OLD')]
    scheduler.save('old', {'record_id': 'old', 'phase': 'quarantined', 'signature': input_signature(old),
                           'video_key': 'OLD.mp4', 'seen_blocked': True})
    scheduler.review_change = Mock(return_value=reviewed)
    tick(scheduler, 5)
    assert scheduler.review_change.called
    if reviewed:
        current = launched[0][1].admission
        assert current['signature'] == input_signature(rows[0]) and current['video_key'] == 'NEW.mp4'
        assert not current['recover']
        assert launched[1][0]['record_id'] == 'next'
    else:
        assert not launched and scheduler.jobs['old']['video_key'] == 'OLD.mp4'


def test_busy_row_without_claim_is_reported_only_after_grace_and_never_dispatched(setup):
    scheduler, rows, launched, *_ = setup
    scheduler.clock = lambda: 1000
    scheduler.report_unowned = Mock()
    rows[:] = [row('old', status='换人中'), row('new', status='换人中')]
    rows[0]['last_modified_time'] = 100000
    rows[1]['last_modified_time'] = 999000
    scheduler.tick()
    scheduler.report_unowned.assert_called_once_with(rows[0])
    assert not launched


@pytest.mark.parametrize('phase,status', [('superseded', '换人中'), ('orphaned', '拼接中'),
                                          ('quarantined', ''), ('superseded', '继续执行')])
def test_recovery_keeps_claimed_references_unless_continue_selects_new_inputs(setup, phase, status):
    scheduler, rows, launched, *_ = setup
    old = row('old', status='换人中')
    rows[:] = [row('old', status=status)]
    rows[0]['fields']['人物参考图'][0]['file_token'] = 'replacement'
    scheduler.save('old', {'record_id': 'old', 'phase': phase, 'signature': input_signature(old),
                           'video_key': 'A.mp4', 'portraits': old['fields']['人物参考图']})
    scheduler.review_change = Mock(return_value=True)
    tick(scheduler, 5)
    if phase == 'quarantined' and status != '继续执行':
        assert not launched
        return
    assert len(launched) == 1
    claim = launched[0][1].admission
    expected = rows[0] if status == '继续执行' else old
    assert claim['signature'] == input_signature(expected)
    assert claim['portraits'] == expected['fields']['人物参考图']
    assert claim['refresh'] == (status == '继续执行')


def test_revoked_approval_does_not_refresh_edited_busy_row(setup):
    scheduler, rows, launched, *_ = setup
    rows[:] = [row('old', 'NEW', '换人中', 需求状态='修改中')]
    scheduler.save('old', {'phase': 'superseded', 'signature': 'old', 'video_key': 'OLD'})
    scheduler.review_change = Mock(return_value=True)
    tick(scheduler, 4)
    assert not launched
    scheduler.review_change.assert_not_called()


def test_existing_pin_allows_scan_during_outage_but_worker_requires_platform_auth(tmp_path):
    import argparse
    pin = tmp_path / 'scheduler/account.json'
    pin.parent.mkdir()
    pin.write_text('{"account_id":"offline"}')
    args = argparse.Namespace(run_dir=str(tmp_path), auth_mode='device')
    api = Mock()
    api.authenticate.side_effect = pool.ReplicaError('read_failed', 'network')
    with patch.object(pool.ReplicaAPI, 'configured', return_value=api):
        _, auth = pool.scheduler_account(args, scan_only=True)
        assert auth['account_id'] == 'offline'
        api.authenticate.assert_not_called()
        with pytest.raises(pool.ReplicaError):
            pool.scheduler_account(args, paid=True)
    assert not api.swap_video.called


def test_worker_connection_wait_retries_only_after_delay(setup):
    scheduler, rows, launched, *_ = setup
    rows[:] = rows[:1]
    tick(scheduler)
    proc = launched[0][1]
    result = Path(proc.admission['result_path'])
    result.parent.mkdir(exist_ok=True, parents=True)
    result.write_text('{"phase":"connection_wait"}')
    proc.finish(result=False)
    tick(scheduler, 4)
    assert len(launched) == 1 and scheduler.jobs['a1']['phase'] == 'connection_wait'
    scheduler.clock = lambda: 161
    tick(scheduler)
    assert len(launched) == 2


def test_connection_outage_explained_once_without_changing_user_selection(tmp_path):
    pin = tmp_path / 'scheduler/account.json'
    pin.parent.mkdir()
    pin.write_text('{"account_id":"offline"}')
    current = row('a', status='继续执行')
    claim = {'record_id': 'a', 'signature': input_signature(current)}
    reader = Mock()
    def update(table, rid, changes):
        assert set(changes) == {'执行说明'}
        current['fields'].update(changes)
    reader.put.side_effect = update
    with patch.object(pool, 'Feishu'), patch.object(pool, 'Runner', return_value=reader), \
         patch.object(pool, 'pool_rows', return_value=[current]):
        pool.explain_connection_wait(tmp_path, claim)
        pool.explain_connection_wait(tmp_path, claim)
    assert reader.put.call_count == 1
    assert current['fields']['复刻状态'] == '继续执行' and '60 秒' in current['fields']['执行说明']


def test_wait_note_names_blocker_once_and_preserves_other_slots(setup):
    scheduler, rows, launched, *_ = setup
    notes = []
    def report(record, note):
        notes.append((record['record_id'], note))
        record['fields']['执行说明'] = note
    scheduler.report_wait = report
    tick(scheduler, 6)
    assert notes == [('a2', '同源排队：与「a1」使用同一原视频，等待该记录回填完成。')]
    assert [r['record_id'] for r, _ in launched] == ['a1', 'b']
    rows[0]['fields']['复刻状态'] = '已完成'; launched[0][1].finish()
    tick(scheduler)
    assert launched[-1][0]['record_id'] == 'a2'


def test_queue_note_preserves_concurrent_input_or_status_edits(tmp_path):
    from copy import deepcopy
    r = row('waiting')
    reader = Mock(dir=tmp_path, pool_table=pool.POOL, selective=False)
    for field, value in [('复刻状态', '已完成'), ('需求状态', '修改中'), ('人物参考图', []), ('执行说明', '人工说明')]:
        current = deepcopy(r['fields']); current[field] = value
        reader.record.return_value = current
        pool.report_wait(reader, r, '同源排队：等待')
    reader.put.assert_not_called()
    reader.record.return_value = r['fields']
    pool.report_wait(reader, r, '同源排队：等待')
    reader.put.assert_called_once_with(pool.POOL, 'waiting', {'执行说明': '同源排队：等待'})
