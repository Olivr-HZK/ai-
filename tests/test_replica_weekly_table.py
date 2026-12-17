from copy import deepcopy
from hashlib import sha256
from unittest.mock import Mock, patch

import pytest

from test_replica_main_table import SCHEMA, row
from ua_workflows import replica_main_table as main
from ua_workflows import replica_submit_capacity as capacity
from ua_workflows import replica_weekly_table as weekly
from ua_workflows.afizzy_table_context import TableContext, schema_digest
from ua_workflows.replica_studio_api import ReplicaError, save_private


def schema():
    return [{**field, 'field_id': f'fldWeekly{index}'} for index, field in enumerate(SCHEMA)]


def settings():
    target = {'app_token': 'AnotherBase', 'table_id': 'tblWeeklyTarget',
              'base_url': 'https://fixture.feishu.cn/base/AnotherBase', 'schema_sha256': schema_digest(schema())}
    return {**main.config(), **target, 'workflow_id': 'afizzy-weekly-tool', 'image_logo_enabled': False,
            'fields': {f['field_name']: f['field_id'] for f in schema()}}


def runner(tmp_path, monkeypatch):
    monkeypatch.setattr(weekly, 'RUNTIME', tmp_path / 'weekly')
    worker = main.MainRunner.__new__(main.MainRunner)
    worker.settings = settings()
    worker.weekly_table = weekly.context(worker.settings)
    worker.route = worker.destination_route()
    worker.state = main.MainState(weekly.RUNTIME, worker.settings)
    worker.refresh_feishu = Mock()
    worker._guard = Mock()
    worker._guard.__enter__ = Mock()
    worker._guard.__exit__ = Mock()
    worker.now = lambda: 100
    worker._video_check_after = 0
    worker.api = Mock()
    worker.checkpoint = Mock()
    worker.checkpoint.get.return_value = {}
    worker.api.translation_settings.return_value = {'available': True, 'enabled': ['ja', 'de']}
    return worker


def test_weekly_route_never_reads_or_writes_old_table(tmp_path, monkeypatch):
    worker = runner(tmp_path, monkeypatch)
    table = worker.weekly_table
    worker.validate_destination_fields(schema())
    old = f'bitable/v1/apps/{main.APP}/tables/{main.TABLE}'
    client = main.MainTableFeishu.__new__(main.MainTableFeishu)
    client.weekly_table = table
    with patch.object(main.ReplicaFeishu, 'call', return_value={'records': [row()]}) as call:
        assert client.call('GET', table.route + '/records/recMain')['record'] == row()
        call.assert_called_once_with('POST', table.route + '/records/batch_get', json={'record_ids': ['recMain']})
        call.reset_mock()
        with pytest.raises(ValueError, match='其他表'):
            client.call('PUT', old + '/records/recMain', json={'fields': {}})
        call.assert_not_called()
    with pytest.raises(ValueError, match='schema'):
        worker.validate_destination_fields(SCHEMA)


def test_same_record_id_has_separate_runtime_and_account(tmp_path, monkeypatch):
    worker = runner(tmp_path, monkeypatch)
    legacy = main.MainState(tmp_path / 'legacy', main.config())
    assert legacy.root != worker.state.root
    assert legacy.scope['table_id'] != worker.state.scope['table_id']
    with pytest.raises(ValueError, match='独立'):
        main.MainState(legacy.root, worker.settings)
    with pytest.raises(ValueError, match='another workflow'):
        main.MainState(worker.state.root, {**worker.settings, 'expected_account': 'another'})
    with pytest.raises(ValueError):
        TableContext.weekly({**worker.settings, 'table_id': 'tblKXqqPOYqk3XPd'})


def test_weekly_empty_unverified_and_foreign_existing_logo_never_claim(tmp_path, monkeypatch):
    worker = runner(tmp_path, monkeypatch)
    request = row(action='替换语言')
    worker.requested_rows = lambda: [request]
    worker.feishu = Mock()
    worker.feishu.call.return_value = {'record': deepcopy(request)}
    worker._write_fields = Mock()
    with patch.object(weekly, 'delivered_source', return_value=None):
        worker._admit()
    worker._write_fields.assert_not_called()
    worker.api.translation_settings.assert_not_called()
    request['fields'][main.TYPE] = None
    with patch.object(weekly, 'delivered_source', return_value={'record_id': 'recMain'}):
        worker.requested_rows = lambda: []
        worker._admit()
        request = row(action='替换语言')
        request['fields'][main.RESULT] = [{'file_token': 'foreign', 'name': 'logo.mp4', 'size': 10}]
        request['fields'][main.JOB] = 'foreign'
        worker.requested_rows = lambda: [request]
        worker.feishu.call.return_value = {'record': deepcopy(request)}
        worker._admit()
    worker.api.job.assert_not_called()
    worker._write_fields.assert_not_called()


def test_weekly_voice_and_original_input_require_logo_proof(tmp_path, monkeypatch):
    worker = runner(tmp_path, monkeypatch)
    request = row(action='替换语言')
    worker.requested_rows = lambda: [request]
    worker.feishu = Mock()
    worker.feishu.call.return_value = {'record': deepcopy(request)}

    def write_fields(rid, changes):
        request['fields'].update(changes)
        return request

    worker._write_fields = write_fields
    proof = {'scope_sha256': 'a' * 64, 'record_id': 'recMain',
             'attachment_sha256s': [sha256(b'src').hexdigest()]}
    with patch.object(weekly, 'delivered_source', return_value=proof):
        worker._admit()
    item = worker.state.items['recMain']
    value = worker.state.get('recMain')
    value['job_id'] = 'job-logo'
    worker.state.put('recMain', value)
    assert worker.translation_options_for(value) == (['voice'], {'remove_cta': False, 'remove_gameplay': False})
    with patch('ua_workflows.replica_main_translation.translate_voice_many') as paid:
        assert worker.submit_translation('job-logo', item)['results'][0]['code'] == 'invalid_translation'
        paid.assert_not_called()
        value.update(logo_prerequisite_complete=True, translation_input_proof={
            'matches_logo': True, 'selected_video_file': 'logo.mp4', 'input': 'original', 'duration_seconds': 8})
        worker.state.put('recMain', value)
        worker.api.job.return_value = {'source_file': 'logo.mp4'}
        worker.submit_translation('job-logo', item)
        paid.assert_called_once_with(worker.api, ['job-logo'], worker.checkpoint, ['ja'])


@pytest.mark.parametrize('kind,action', [('图片', '替换语言'), ('图片', '替换logo'), ('Playable', '替换logo'),
                                          ('视频', '替换人物')])
def test_unsupported_weekly_request_never_creates_work(kind, action):
    item = row(action=action)
    item['fields']['素材类型'] = kind
    item['fields'][main.LANGUAGE] = ['日语']
    with pytest.raises(main.DemandBlocked):
        main.plan(item, week=settings())


def test_shared_capacity_rejects_concurrent_and_retains_unknown(tmp_path, monkeypatch):
    conf = tmp_path / 'capacity.json'
    monkeypatch.setattr(capacity, 'CAPACITY', conf)
    account = 'fixture-account'
    save_private(conf, {'accounts': {account: 1}})
    first = Mock(account=account)
    second = Mock(account=account)
    for api in (first, second):
        api.task_history.return_value = {'tasks': []}
        api.job.return_value = {'revision': 1, 'status': 'ready'}
    with pytest.raises(ReplicaError, match='unknown'):
        with capacity.account_dispatch(first, '/api/jobs/job1/actions/logo_replace', {}) as intent:
            assert intent['job'] == 'job1'
            with pytest.raises(ReplicaError) as error:
                with capacity.account_dispatch(second, '/api/jobs/job2/actions/logo_replace', {}):
                    pytest.fail('shared slot lock allowed concurrent dispatch')
            assert error.value.code == 'temporarily_rejected'
            raise ReplicaError('result_unknown', 'unknown')
    with pytest.raises(ReplicaError, match='核准容量'):
        with capacity.account_dispatch(second, '/api/jobs/job2/actions/logo_replace', {}):
            pytest.fail('unknown original dispatch was replayed')
    second.job.return_value = {'revision': 2, 'status': 'completed', 'last_action': 'logo_replace',
                               'logo_replace_view': {'state': 'replaced'}}
    with capacity.account_dispatch(second, '/api/jobs/job2/actions/logo_replace', {}) as intent:
        assert intent['job'] == 'job2'


def test_weekly_transport_rechecks_schema_before_update(tmp_path, monkeypatch):
    worker = runner(tmp_path, monkeypatch)
    client = main.MainTableFeishu.__new__(main.MainTableFeishu)
    client.weekly_table = worker.weekly_table
    client.listing = Mock(return_value=SCHEMA)
    with patch.object(main.ReplicaFeishu, 'call') as backend:
        with pytest.raises(ValueError, match='schema'):
            client.call('PUT', worker.route + '/records/recMain', json={'fields': {main.JOB: 'job'}})
        backend.assert_not_called()
        client.listing.assert_called_once_with(worker.route + '/fields')
