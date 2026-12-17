from scripts.replica_pool_audio_fallback import PAUSED, RESUME, pause_reason, reconcile
from ua_workflows.replica_pool_scheduler import eligible
from ua_workflows.replica_studio_api import save_private


def test_only_pre_upload_audio_pause_with_bound_windows_can_resume():
    fields = {'需求类型': '替换人物', '需求状态': '已验收', '复刻状态': PAUSED,
              '执行说明': '上传前音频检查暂停。分离后无法核对全部关键对白，需试听确认。需核对 1.56–2.96、10.02–13.1 秒。'}
    row = {'record_id': 'recExample', 'fields': fields}
    assert pause_reason(row)[2] == [[1.56, 2.96], [10.02, 13.1]]
    assert pause_reason({**row, 'fields': {**fields, '复刻结果': [{'name': '已有.mp4'}]}}) is None
    assert pause_reason({**row, 'fields': {**fields, '执行说明': '成片音频复核暂停。'}}) is None
    assert pause_reason({**row, 'fields': {**fields, '执行说明': '原上传回执未知。'}}) is None
    assert RESUME == '未启动'
    assert eligible({**row, 'fields': {**fields, '复刻状态': RESUME}})


def test_unknown_write_checks_same_row_without_replaying(tmp_path):
    rid = 'recExample'
    journal = tmp_path / 'attempt.json'
    fields = {'复刻状态': RESUME, '执行说明': '音频已核对'}
    save_private(journal, {'record_id': rid, 'run_id': 'old', 'status': 'write_unknown', 'fields': fields})
    save_private(tmp_path / 'scheduler' / 'records' / (rid + '.json'), {'run_id': 'old'})

    class FeishuReadback:
        observed = {'复刻状态': PAUSED}

        def call(self, method, path):
            assert method == 'GET'
            assert path.endswith('/records/' + rid)
            return {'record': {'record_id': rid, 'fields': self.observed}}

    fe = FeishuReadback()
    assert reconcile(fe, rid, tmp_path, journal) == 'write_unknown'
    fe.observed = fields
    assert reconcile(fe, rid, tmp_path, journal) == 'released'
