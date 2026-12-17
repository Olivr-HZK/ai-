from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from scripts import replica_pool_guard as guard
from scripts import replica_pool_run as pool
from scripts.replica_pool_watch import append_watch_log
from ua_workflows.replica_studio_api import ReplicaError, save_private


RID = 'recTestRecovery'
JOB = 'job-original'
ACCOUNT = 'account-original'
ATTACHMENT = {'file_token': 'original-token', 'name': 'original.mp4', 'size': 5}
DELIVERED = {'file_token': 'result-token', 'name': 'result.mp4', 'size': 12}


def row(*, status='翻译中', kind='替换语言', result=None):
    return {'record_id': RID, 'last_modified_time': 100_000, 'fields': {
        '需求状态': '已验收', '需求类型': kind, '复刻状态': status, '原视频': [ATTACHMENT],
        '目标语言': ['西班牙语'], '复刻结果': result or [], '需求名称': '测试需求',
    }}


def test_readonly_api_denies_mutations_before_touching_session():
    session = Mock()
    api = guard.ReadOnlyReplica(session, confirm_paid=True)
    for method, path in [('POST', '/api/jobs'), ('POST', '/api/jobs/job/actions/translate'),
                         ('POST', '/api/jobs/job/actions/videos'), ('PUT', '/api/jobs/job/cast')]:
        with pytest.raises(ReplicaError, match='不发送 Replica 写请求'):
            api.request(method, path)
    session.request.assert_not_called()


@pytest.mark.parametrize('new_read_matches', [True, False])
def test_unknown_write_only_confirms_exact_attachment_readback(tmp_path, monkeypatch, new_read_matches):
    runner = guard.Guard(tmp_path, True, now=300)
    root = tmp_path / guard.TRANSLATE
    path = root / 'deliveries' / RID / 'journal.json'
    entry = {'phase': 'write_unknown', 'identity': [{'name': DELIVERED['name'], 'size': DELIVERED['size']}],
             'attachments': [{'file_token': DELIVERED['file_token']}]}
    save_private(path, entry)
    current = row(status='已完成', result=[DELIVERED])
    fresh = current if new_read_matches else row(status='已完成', result=[{**DELIVERED, 'size': 11}])
    monkeypatch.setattr(pool, 'pool_rows', lambda reader: [fresh])
    assert runner.inspect_delivery(object(), root, RID, current, True) is not new_read_matches
    assert guard.read_json(path)['phase'] == ('complete' if new_read_matches else 'write_unknown')


def test_unknown_upload_blocks_recovery_even_if_platform_is_reachable(tmp_path, monkeypatch):
    root = tmp_path / guard.TRANSLATE
    path = root / 'deliveries' / RID / 'journal.json'
    save_private(path, {'phase': 'upload_unknown', 'identity': [], 'attachments': []})
    run = Mock(side_effect=AssertionError('must not recover with unknown upload'))
    monkeypatch.setattr(guard, 'new_runner', run)
    watcher = guard.Guard(tmp_path, True, now=300)
    watcher.inspect_rows(None, [row()], guard.TRANSLATE, 'browser', (object(), {}), True)
    run.assert_not_called()
    assert watcher.alerts[f'{guard.TRANSLATE}:{RID}:receipt']['phase'] == 'upload_unknown'


def test_manual_cases_remain_manual_and_changed_error_is_not_retried(tmp_path, monkeypatch):
    root = tmp_path / guard.TRANSLATE
    previous = row(status='需人工处理')
    previous['fields']['执行说明'] = '平台失败，请核对'
    path = root / 'errors' / 'context.json'
    save_private(path, {'record_id': RID, 'at': 100, 'signature': pool.input_signature(previous),
                        'code': 'translation_cta_failed', 'display': '旧内容'})
    run = Mock(side_effect=AssertionError('must not recover manual cases'))
    monkeypatch.setattr(guard, 'new_runner', run)
    watcher = guard.Guard(tmp_path, True, now=300)
    for blocked in (previous, row(status='失败'), row(status='待补充信息')):
        watcher.inspect_rows(None, [blocked], guard.TRANSLATE, 'browser', (object(), {}), True)
    run.assert_not_called()
    assert f'{guard.TRANSLATE}:{RID}:user' in watcher.alerts


@pytest.mark.parametrize('error', [ReplicaError('read_failed', 'temporary'),
                                  RuntimeError('swap_download_exhausted'),
                                  pool.CommandFailure(['download'], {'code': 'rate_limited'}, 'diagnostic.json')])
def test_retry_is_bounded_and_persisted_across_ticks(tmp_path, monkeypatch, error):
    runner = Mock()
    monkeypatch.setattr(guard, 'new_runner', Mock(return_value=runner))
    recover = Mock(side_effect=error)
    monkeypatch.setattr(guard, 'recover_translation', recover)
    for time in (100, 101, 400, 401, 1300, 1301, 3100, 5000):
        watcher = guard.Guard(tmp_path, True, now=time)
        watcher.inspect_rows(None, [row()], guard.TRANSLATE, 'browser', (object(), {}), True)
    assert recover.call_count == 3
    assert next(iter(watcher.retries.values()))['count'] == 3


def test_worker_lock_blocks_the_watchdog(tmp_path, monkeypatch):
    root = tmp_path / guard.TRANSLATE
    fd = pool.acquire(pool.record_lock_path(root, RID))
    assert fd is not None
    run = Mock()
    monkeypatch.setattr(guard, 'new_runner', run)
    try:
        guard.Guard(tmp_path, True).inspect_rows(None, [row()], guard.TRANSLATE, 'browser', (object(), {}), True)
    finally:
        guard.os.close(fd)
    run.assert_not_called()


@pytest.fixture
def translation(tmp_path):
    job = {'id': JOB, 'last_action': 'translate', 'revision': 8, 'status': 'completed', 'translation': {
        'source_language': 'en', 'languages': {'es': {'input': 'original', 'parts': ['text', 'voice'],
            'status': 'completed', 'video_file': 'es.mp4', 'trim_removed': ['cta']}}}}
    api = Mock()
    api.job.return_value = job
    runner = pool.Runner(tmp_path, None, api, {'account_id': ACCOUNT}, dry=False)
    attempt = {'stage': 'accepted', 'receipt': {'id': JOB, 'revision': 3, 'last_action': 'translate'},
               'options': {'languages': ['es'], 'parts': ['text', 'voice'], 'input': 'original',
                           'trim': {'remove_cta': True, 'remove_gameplay': False}}}
    runner.ck.put('translations', JOB, {'attempts': [attempt]})
    runner.delivery_only = True
    return runner, attempt, job


def test_confirmed_translation_resumes_download_and_delivery_without_submit(tmp_path, translation, monkeypatch):
    runner, _, _ = translation
    media = tmp_path / 'verified.mp4'
    media.write_bytes(b'translated media')
    runner.download_pool_translation = Mock(return_value=media)
    runner.translate = Mock(side_effect=AssertionError('no translation submission'))
    runner.put = Mock()
    runner.cta_for = Mock(return_value=(media, 'es'))
    runner.assemble = Mock(return_value=media)
    runner.deliver_swap = Mock()
    progress = tmp_path / 'resume.json'
    runner.finish_pool_translation(row(), 'es', progress, {'job_id': JOB}, resume_only=True)
    runner.download_pool_translation.assert_called_once_with(JOB, 'es')
    runner.translate.assert_not_called()
    runner.deliver_swap.assert_called_once()
    assert guard.read_json(progress)['video_file'] == 'es.mp4'


def test_unknown_translation_reads_platform_but_never_submits(tmp_path, translation):
    runner, attempt, _ = translation
    attempt['stage'] = 'translation_unknown'
    runner.ck.put('translations', JOB, {'attempts': [attempt]})
    runner.download_pool_translation = Mock()
    runner.translate = Mock()
    with pytest.raises(ReplicaError) as captured:
        runner.finish_pool_translation(row(), 'es', tmp_path / 'resume.json', {'job_id': JOB}, resume_only=True)
    assert captured.value.code == 'result_unknown'
    runner.api.job.assert_called_once_with(JOB)
    runner.download_pool_translation.assert_not_called()
    runner.translate.assert_not_called()


def test_guard_rejects_foreign_swap_ticket_before_any_runner_action(tmp_path, monkeypatch):
    active = row(status='换人中', kind='替换人物')
    claim = {'record_id': RID, 'video_key': 'e' * 64, 'signature': pool.input_signature(active)}
    runner = Mock(selective=False, auth={'account_id': ACCOUNT})
    runner.api.job.return_value = {'id': JOB, 'queue_ticket': 'wrong'}
    monkeypatch.setattr(pool, 'prepare_pool_source', lambda *args: {'video_key': claim['video_key']})
    monkeypatch.setattr(guard, 'swap_receipt', lambda *_: (JOB, 'tag', 'original'))
    with pytest.raises(pool.MultiPersonUnsupported, match='原生成票据'):
        guard.recover_swap(tmp_path, runner, active, claim)
    runner.run_row.assert_not_called()


def test_guard_waits_during_happywan_retrying_and_delivers_when_ready(tmp_path, monkeypatch):
    active = row(status='需人工处理', kind='替换人物')
    claim = {'record_id': RID, 'video_key': 'e' * 64, 'signature': pool.input_signature(active)}
    runner = Mock(selective=False, auth={'account_id': ACCOUNT})
    monkeypatch.setattr(pool, 'prepare_pool_source', lambda *args: {'video_key': claim['video_key']})
    monkeypatch.setattr(guard, 'swap_receipt', lambda *_: (JOB, 'tag', 'original'))

    runner.api.job.return_value = {
        'id': JOB, 'queue_ticket': 'original', 'status': 'error', 'retrying': True,
        'dashboard': {'running': False, 'has_error': True},
        'segments': [{'index': 1, 'start_s': 0, 'end_s': 8, 'video_file': None}],
    }
    assert guard.recover_swap(tmp_path, runner, active, claim) is False
    runner.run_row.assert_not_called()

    runner.api.job.return_value = {
        'id': JOB, 'queue_ticket': 'original', 'status': 'completed', 'retrying': False,
        'dashboard': {'running': False, 'has_error': False},
        'segments': [{'index': 1, 'start_s': 0, 'end_s': 8, 'video_file': 'swap/hw.mp4',
                      'video_model': 'happywan_apiverse'}],
    }
    assert guard.recover_swap(tmp_path, runner, active, claim) is True
    runner.run_row.assert_called_once()


def test_only_loaded_and_stopped_service_can_kickstart(tmp_path, monkeypatch):
    for state, should_start in [('unavailable', False), ('running', False), ('stopped', True)]:
        monkeypatch.setattr(guard, 'health_service', lambda label: state)
        start = Mock()
        monkeypatch.setattr(guard, 'start_stopped', start)
        watcher = guard.Guard(tmp_path, True, now=300)
        watcher.previous['stopped'] = {key: 2 for key in guard.SERVICES}
        watcher.inspect_services(True)
        assert start.called is should_start


def test_watch_log_rotation_preserves_previous_log(tmp_path):
    path = tmp_path / 'watch.log'
    append_watch_log(path, 'previous')
    append_watch_log(path, 'current', limit=1)
    assert path.read_text() == 'current\n'
    assert path.with_suffix('.log.1').read_text() == 'previous\n'


def test_maintenance_and_low_disk_disallow_mutations(tmp_path, monkeypatch):
    monkeypatch.setattr(guard, 'PoolReader', Mock(side_effect=RuntimeError))
    for low_space in (True, False):
        monkeypatch.setattr(guard.shutil, 'disk_usage', lambda _: SimpleNamespace(
            free=guard.STOP_SPACE - 1 if low_space else guard.WARN_SPACE + 1))
        watcher = guard.Guard(tmp_path, True, now=300)
        if not low_space:
            watcher.path.parent.mkdir(parents=True, exist_ok=True)
            watcher.path.with_name('paused').touch()
        watcher.inspect_services = Mock()
        watcher.tick()
        watcher.inspect_services.assert_called_once_with(False)
