"""Readable failures from real response shapes; no network or paid operations."""
import json
from unittest.mock import Mock, patch

import pytest

from ua_workflows.replica_error_messages import describe_error, progress_error, CommandFailure
from ua_workflows.replica_studio_api import ReplicaError
from scripts import replica_pool_run as pool


@pytest.mark.parametrize('raw,cause', [
    ('The request failed because the output audio may be related to copyright restrictions. Request id: secret-id', '输出音频可能涉及版权限制'),
    ('apiverse 视频接口拒绝了请求（10005）：API Key 无效', '平台接口返回鉴权失败'),
    ('The input image may contain sensitive information. https://example.invalid/private.png', '图片内容审核未通过'),
    ('IMAGE_SAFETY', '图片内容审核未通过'),
    ('task_busy: Wait for the active task before replacing its reference', '上一条任务仍在处理'),
    ('Feishu HTTP 400 code=99991663 Invalid access token', '凭证已失效'),
    ('TooManyRequest', '限流'),
    ('ReadTimeout HTTPSConnectionPool https://example.invalid/path?token=secret', '无法确认原任务'),
    ('Output file does not contain any stream', '没有可提取的音轨'),
    ('ffmpeg exited with non-zero status 1 /Users/private/output.mp4', '媒体处理或视频完整性校验未通过'),
])
def test_provider_errors_explain_cause_without_raw_payload(raw, cause):
    result = describe_error(raw, stage='swap')
    assert result.startswith('换人视频生成未完成：')
    assert cause in result
    assert '；' in result
    for forbidden in ('Request id', 'secret', 'https://', '/Users/', 'HTTP 400', 'Traceback'):
        assert forbidden not in result


def test_nested_status_response_keeps_reason_from_beginning_not_last_300_bytes():
    payload = {'operation': 'status', 'results': [{'ok': False, 'code': 'step_failed',
               'job': {'error': 'output audio may be related to copyright restrictions',
                       'source_story': {'padding': 'x' * 4000}}}]}
    err = CommandFailure(('status', 'job', '--wait-for', 'swap'), payload, '/local/diagnostic.json')
    assert '输出音频可能涉及版权限制' in describe_error(err)
    assert 'step_failed' not in describe_error(err)
    assert describe_error(err).startswith('换人视频生成未完成：')


def test_historical_events_and_successful_results_cannot_change_diagnosis():
    payload = {'error': 'API Key 无效', 'events': [{'message': 'copyright restrictions'}],
               'results': [{'ok': True, 'job': {'error': 'copyright restrictions'}}]}
    assert '鉴权失败' in describe_error(payload)
    assert '版权' not in describe_error(payload)


@pytest.mark.parametrize('stage', ['upload_unknown', 'logo_unknown', 'image_unknown', 'write_unknown', 'attachment_unknown'])
def test_unknown_receipt_never_recommends_resubmission_even_with_provider_error(stage):
    result = progress_error({'stage': stage, 'error': 'API Key 无效'})
    assert '是否成功尚未确认' in result
    assert '请勿重复提交' in result
    assert '继续执行' not in result and '再重试' not in result


def test_upload_receipt_404_names_the_lookup_stage():
    result = describe_error({'code': 'result_unknown', 'message': 'Replica source upload receipt not found (HTTP 404)'},
                            stage='upload')
    assert '查询原上传回执返回 404' in result
    assert '上传是否成功尚未确认' in result


def test_validation_preserves_positions_and_genders():
    result = describe_error('第1张应该是女，第5张应该是男', stage='validation', trusted=True)
    assert '第1张应该是女，第5张应该是男' in result
    assert '修正本行信息' in result


def test_unrecognized_truncated_response_is_honest_and_does_not_guess():
    result = describe_error('CLI 失败: ull, "erased": null, "code": "step_failed"} request_id=secret')
    assert '未取得可确认的具体失败原因' in result
    assert '人工核对原任务' in result
    assert 'secret' not in result and 'null' not in result


def test_unknown_chinese_payload_never_leaks_identifiers_or_urls():
    result = describe_error('平台失败：{"error":"未知","token":"secret"} https://example.invalid', trusted=True)
    assert '未取得可确认' in result
    assert 'secret' not in result and 'example' not in result


def test_typed_error_code_is_available_to_formatter():
    assert '登录或接口凭证已失效' in describe_error(ReplicaError('authentication_required', 'Run login first'))


def test_cli_saves_full_response_and_extracts_nested_failure(tmp_path):
    runner = pool.Runner(tmp_path, Mock(), Mock(), {'account_id': 'offline'}, False)
    payload = {'operation': 'status', 'results': [{'ok': False, 'code': 'step_failed',
               'job': {'error': 'apiverse API Key 无效', 'trailing': 'z' * 3000}}]}
    response = Mock(returncode=2, stdout=json.dumps(payload), stderr='original diagnostic')
    with patch.object(pool.subprocess, 'run', return_value=response) as cli, patch.object(pool.time, 'sleep'):
        with pytest.raises(CommandFailure) as error:
            runner.cli('status', 'job', '--wait-for', 'swap')
    assert cli.call_count == 3  # Only the existing read retries; no generation.
    assert '鉴权失败' in describe_error(error.value)
    logs = list((tmp_path / 'errors').glob('*.json'))
    assert len(logs) == 3
    saved = json.loads(logs[0].read_text())
    assert saved['payload'] == payload and saved['stdout'] == response.stdout
    assert saved['stderr'] == 'original diagnostic'
    assert logs[0].stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize('exception,expected_status,reason', [
    (pool.PlatformRejected('output audio may be related to copyright restrictions. Request id: secret'), '失败', '输出音频可能涉及版权限制'),
    (CommandFailure(('status', 'job', '--wait-for', 'swap'), {'code': 'step_failed'}, 'local'), '需人工处理', '未取得可确认的具体失败原因'),
    (pool.MultiPersonUnsupported('上次生成回执未知，只能只读核对原任务，禁止重新提交'), '需人工处理', '请勿重复提交'),
])
def test_pool_writeback_and_notification_use_same_readable_explanation(tmp_path, exception, expected_status, reason):
    runner = pool.Runner(tmp_path, Mock(), Mock(), {'account_id': 'offline'}, False)
    runner.run_row = Mock(side_effect=exception)
    runner.put, runner.notify = Mock(), Mock()
    row = {'record_id': 'offline-row', 'fields': {'需求名称': '离线记录'}}
    pool.execute_row(runner, row)
    fields = runner.put.call_args.args[2]
    assert fields['复刻状态'] == expected_status and reason in fields['执行说明']
    assert '复刻结果' not in fields
    assert 'secret' not in fields['执行说明'] and 'step_failed' not in fields['执行说明']
    if runner.notify.called:
        assert fields['执行说明'] in runner.notify.call_args.args[1]
    runner.api.swap_video.assert_not_called()


@pytest.mark.parametrize('reason,status', [('copyright restrictions', '失败'), ('IMAGE_SAFETY', '失败'),
                                           ('fal.ai 深度视频接口连接失败：[Errno 110] Connection timed out', '失败'),
                                           ('result_unknown copyright restrictions', '需人工处理'),
                                           ('SSL handshake timed out', '需人工处理')])
def test_pool_uses_one_status_and_explanation_across_paths(reason, status):
    cases = [pool.PlatformRejected(reason), RuntimeError(reason),
             CommandFailure(('status', 'job', '--wait-for', 'analysis'), {'error': reason}, 'offline')]
    pairs = [pool.pool_failure(e, rejected=isinstance(e, pool.PlatformRejected)) for e in cases]
    assert pairs[0] == pairs[1] == pairs[2]
    assert pairs[0][1]['复刻状态'] == status
    if 'fal.ai' in reason:
        assert '外部深度视频服务（fal.ai）' in pairs[0][1]['执行说明']
        assert '稍后继续查询' not in pairs[0][1]['执行说明']
