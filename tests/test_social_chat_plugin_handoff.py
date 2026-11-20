import copy
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import zipfile

import pytest

from ua_workflows import social_chat_browser_daily as daily


def archive(path, report=True, unsafe=False):
    with zipfile.ZipFile(path, 'w') as z:
        if report:
            z.writestr('下载报告.md', '# 下载报告\n日期下限2026-10-25\n')
        z.writestr('../escape.mp4' if unsafe else '媒体/video/01.mp4', b'not-decoded-by-intake')
    return path


def test_default_prepare_waits_for_package_without_browser_or_daily_fsm(tmp_path, monkeypatch):
    def forbidden():
        raise AssertionError('Browser FSM must not be initialized')
    monkeypatch.setattr(daily, 'fsm', forbidden)
    cfg = daily.load(daily.CONFIG)
    assert cfg['collection_mode'] == 'plugin-handoff-v1' and cfg['execution'] == 'manual'
    result = daily.prepare('2026-10-25', tmp_path, cfg)
    assert result['status'] == 'WAITING_PACKAGE' and result['browser_started'] is False
    scope = daily.load(tmp_path / 'scope.json')
    assert scope['ranking'] == {'mode': 'all'}
    assert 'image_replication_after_ingestion' not in scope
    assert '无需用户另行提醒' not in (tmp_path / 'handoff-task.md').read_text()
    assert scope['content_review_policy']['version'] == cfg['plugin_handoff']['content_review_policy']['version']
    from ua_workflows.social_chat_plugin_review_plan import POLICY
    assert scope['processing_policy']==POLICY
    assert not (tmp_path / 'daily-machine').exists() and not (tmp_path / 'tasks').exists()
    assert not (tmp_path / 'browser-task.txt').exists()


def test_multi_zip_handoff_checks_crc_and_keeps_scope_and_duplicate_receipt(tmp_path):
    cfg = daily.load(daily.CONFIG)
    base = tmp_path / 'run'
    daily.prepare('2026-10-25', base, cfg)
    before = (base / 'scope.json').read_bytes()
    first = archive(tmp_path / 'one.zip')
    result = daily.prepare('2026-10-25', base, cfg, source_zips=[first, first])
    assert result['status'] == 'PACKAGE_RECEIVED' and result['packages'] == 1
    doc = daily.load(base / 'handoff.json')
    assert doc['packages'][0]['crc_verified'] is True
    assert doc['packages'][0]['date_metadata_and_download_ledger_checked'] is False
    assert doc['review_status'] == 'not_certified_by_intake'
    assert not doc['collection_complete_21_apps'] and not doc['feishu_written_by_intake']
    receipt = (base / 'handoff.json').read_bytes()
    changed = copy.deepcopy(cfg); changed['ranking']['count'] = 50
    daily.prepare('2026-10-25', base, changed, source_zips=[first])
    assert (base / 'scope.json').read_bytes() == before
    assert (base / 'handoff.json').read_bytes() == receipt
    second = tmp_path / 'two.zip'
    with zipfile.ZipFile(second, 'w') as z:
        z.writestr('下载报告.md', '# 第二包原始报告')
        z.writestr('媒体/image/01.jpg', b'original-image')
    assert daily.prepare('2026-10-25', base, cfg, source_zips=[second])['packages'] == 2
    assert (base / 'scope.json').read_bytes() == before
    with pytest.raises(ValueError, match='different scope'):
        daily.prepare('2026-10-24', base, cfg)
    first.write_bytes(b'changed')
    with pytest.raises(ValueError, match='ZIP changed'):
        daily.prepare('2026-10-25', base, cfg)


@pytest.mark.parametrize('problem', ['no_report', 'unsafe', 'not_zip', 'scheduled'])
def test_bad_or_scheduled_handoff_does_not_create_scope(tmp_path, problem):
    cfg = daily.load(daily.CONFIG); base = tmp_path / 'run'
    path = archive(tmp_path / 'input.zip', report=problem != 'no_report', unsafe=problem == 'unsafe')
    if problem == 'not_zip':
        path.write_bytes(b'not-a-zip')
    with pytest.raises(ValueError):
        daily.prepare('2026-10-25', base, cfg, source_zips=[path],
                      execution_origin='scheduled' if problem == 'scheduled' else 'manual')
    assert not (base / 'scope.json').exists()


def test_old_browser_scope_resumes_under_new_default_without_migration(tmp_path):
    cfg = daily.load(daily.CONFIG); old = copy.deepcopy(cfg)
    old['collection_mode'] = 'direct-browser-v1'
    daily.prepare('2026-10-25', tmp_path, old)
    files = [tmp_path / 'scope.json', tmp_path / 'daily-machine/state.json', tmp_path / 'browser-task.txt']
    before = [p.read_bytes() for p in files]
    assert daily.prepare('2026-10-25', tmp_path, cfg)['status'] == 'resume_existing'
    assert [p.read_bytes() for p in files] == before
    assert not (tmp_path / 'handoff.json').exists()


def test_cli_default_entry_accepts_plugin_zip_without_browser(tmp_path):
    path = archive(tmp_path / 'input.zip'); base = tmp_path / 'run'
    result = subprocess.run([sys.executable, 'scripts/run_social_chat_browser_daily.py', 'prepare',
        '--date', '2026-10-25', '--run-dir', str(base), '--source-zip', str(path)],
        cwd=daily.ROOT, capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)['status'] == 'PACKAGE_RECEIVED'
    assert not (base / 'daily-machine').exists()


def test_legacy_handoff_does_not_gain_new_processing_order(tmp_path):
    from ua_workflows.social_chat_plugin_handoff import prepare
    cfg=daily.load(daily.CONFIG)
    daily.prepare('2026-10-25',tmp_path,cfg)
    scope=daily.load(tmp_path/'scope.json');scope.pop('processing_policy')
    daily.save(tmp_path/'scope.json',scope)
    receipt=daily.load(tmp_path/'handoff.json')
    receipt['scope_sha256']=hashlib.sha256(json.dumps(scope,sort_keys=True,ensure_ascii=False).encode()).hexdigest()
    daily.save(tmp_path/'handoff.json',receipt)
    before=(tmp_path/'scope.json').read_bytes()
    prepare('2026-10-25',tmp_path,cfg)
    assert (tmp_path/'scope.json').read_bytes()==before
    assert 'processing_policy' not in daily.load(tmp_path/'scope.json')


def test_cli_pre_review_requires_new_policy_and_received_zip(tmp_path):
    cfg=daily.load(daily.CONFIG);daily.prepare('2026-10-25',tmp_path,cfg)
    result=subprocess.run([sys.executable,'scripts/run_social_chat_browser_daily.py','pre-review','--run-dir',str(tmp_path)],
        cwd=daily.ROOT,capture_output=True,text=True,timeout=20)
    assert result.returncode==2 and 'Receive the original plugin ZIP' in result.stderr
    assert not (tmp_path/'pre-review/plan.json').exists()


def test_enabled_replication_scope_still_requires_manual_trigger(tmp_path):
    cfg = daily.load(daily.CONFIG)
    cfg['plugin_handoff']['image_replication_after_ingestion']['enabled'] = True
    daily.prepare('2026-10-31', tmp_path, cfg)
    scope = daily.load(tmp_path / 'scope.json')
    assert scope['replication_trigger'] == 'manual'
    policy = scope['image_replication_after_ingestion']
    assert policy == cfg['plugin_handoff']['image_replication_after_ingestion']
    assert policy['trigger'] == 'manual_request_after_verified_ingestion'
    assert policy['attachment_field_id'] == 'fld6ygGkqD'
    reference = daily.ROOT / policy['brand_reference']['path']
    assert hashlib.sha256(reference.read_bytes()).hexdigest() == policy['brand_reference']['sha256']
    task = (tmp_path / 'handoff-task.md').read_text()
    assert '用户手动触发' in task and 'image-replication.md' in task
    assert '历史scope的自动启用标记不构成新启动授权' in task
    assert '无需用户另行提醒' not in task
    # Intake still has no side effect and does not certify generation or sync.
    assert not daily.load(tmp_path / 'handoff.json')['feishu_written_by_intake']
    assert not (tmp_path / 'replicas').exists()


def test_replication_policy_is_not_added_to_existing_legacy_scope(tmp_path):
    cfg = daily.load(daily.CONFIG)
    legacy = copy.deepcopy(cfg)
    legacy['plugin_handoff'].pop('image_replication_after_ingestion')
    daily.prepare('2026-10-31', tmp_path, legacy)
    files = [tmp_path / name for name in ['scope.json', 'handoff.json', 'handoff-task.md']]
    original = [p.read_bytes() for p in files]
    daily.prepare('2026-10-31', tmp_path, cfg)
    assert [p.read_bytes() for p in files] == original
    assert 'image_replication_after_ingestion' not in daily.load(files[0])


def test_replication_reference_mismatch_fails_before_creating_scope(tmp_path):
    cfg = copy.deepcopy(daily.load(daily.CONFIG))
    cfg['plugin_handoff']['image_replication_after_ingestion']['enabled'] = True
    cfg['plugin_handoff']['image_replication_after_ingestion']['brand_reference']['sha256'] = '0' * 64
    with pytest.raises(ValueError, match='brand reference changed'):
        daily.prepare('2026-10-31', tmp_path, cfg)
    assert not (tmp_path / 'scope.json').exists()


def test_existing_handoff_keeps_pinned_replication_when_config_changes(tmp_path):
    cfg = daily.load(daily.CONFIG)
    cfg['plugin_handoff']['image_replication_after_ingestion']['enabled'] = True
    daily.prepare('2026-10-31', tmp_path, cfg)
    original = (tmp_path / 'scope.json').read_bytes()
    modified = copy.deepcopy(cfg)
    modified['plugin_handoff']['image_replication_after_ingestion']['enabled'] = False
    daily.prepare('2026-10-31', tmp_path, modified)
    assert (tmp_path / 'scope.json').read_bytes() == original
    assert daily.load(tmp_path / 'scope.json')['image_replication_after_ingestion']['enabled']
    assert '无需用户另行提醒' not in (tmp_path / 'handoff-task.md').read_text()


@pytest.mark.parametrize('target,previous', [('2026-11-03', '2026-11-02'), ('2027-01-01', '2026-12-31')])
def test_new_scope_pins_previous_calendar_day_template_review(tmp_path, target, previous):
    cfg = daily.load(daily.CONFIG)
    daily.prepare(target, tmp_path, cfg)
    scope = daily.load(tmp_path / 'scope.json')
    assert scope['previous_day_template_dedupe'] == {
        **cfg['plugin_handoff']['previous_day_template_dedupe'], 'reference_date': previous}
    assert scope['previous_day_template_dedupe']['method'] == 'bound_visual_evidence'
    assert scope['previous_day_template_dedupe']['duplicate'] == 'exclude_current'
    task = (tmp_path / 'handoff-task.md').read_text()
    assert previous in task and '不能用封面向量' in task
    assert '建立当天新基线' in task and '入表回执不可验证' in task and '不因估值高替换历史' in task
    assert 'load_delivered_history' in task and '已核实同产品双端合并' in task
    receipt = daily.load(tmp_path / 'handoff.json')
    assert receipt['review_status'] == 'not_certified_by_intake'
    original = [(tmp_path / name).read_bytes() for name in ['scope.json', 'handoff.json', 'handoff-task.md']]
    # Resume uses the pinned target and policy even if the current config changes.
    changed = copy.deepcopy(cfg)
    changed['plugin_handoff']['previous_day_template_dedupe']['history_days'] = 7
    daily.prepare(target, tmp_path, changed)
    assert [(tmp_path / name).read_bytes() for name in ['scope.json', 'handoff.json', 'handoff-task.md']] == original


def test_existing_scope_does_not_gain_previous_day_template_policy(tmp_path):
    cfg = daily.load(daily.CONFIG)
    legacy = copy.deepcopy(cfg)
    legacy['plugin_handoff'].pop('previous_day_template_dedupe')
    daily.prepare('2026-11-02', tmp_path, legacy)
    files = [tmp_path / name for name in ['scope.json', 'handoff.json', 'handoff-task.md']]
    original = [p.read_bytes() for p in files]
    daily.prepare('2026-11-02', tmp_path, cfg)
    assert [p.read_bytes() for p in files] == original
    assert 'previous_day_template_dedupe' not in daily.load(files[0])


def test_unsupported_previous_day_template_policy_rejected_before_intake(tmp_path):
    cfg = copy.deepcopy(daily.load(daily.CONFIG))
    cfg['plugin_handoff']['previous_day_template_dedupe']['history_days'] = 7
    with pytest.raises(ValueError, match='previous-day template'):
        daily.prepare('2026-11-03', tmp_path, cfg)
    assert not (tmp_path / 'scope.json').exists()


def test_default_handoff_has_no_automatic_replication(tmp_path):
    cfg = daily.load(daily.CONFIG)
    assert not cfg['plugin_handoff']['image_replication_after_ingestion']['enabled']
    daily.prepare('2026-11-05', tmp_path, cfg)
    scope = daily.load(tmp_path / 'scope.json')
    assert scope['replication_trigger'] == 'manual'
    assert 'image_replication_after_ingestion' not in scope


def test_cross_platform_mapping_is_frozen_into_new_scope(tmp_path):
    from ua_workflows import social_chat_browser_daily as daily
    config = daily.load(daily.CONFIG)
    config['plugin_handoff']['cross_platform_merge'] = {'enabled': True}
    daily.prepare('2026-11-09', tmp_path / 'on', config)
    scope = daily.load(tmp_path / 'on' / 'scope.json')
    assert scope['cross_platform_product_mapping']['version'] == 'report-product-aliases-v1'
    assert any(p['name'] == 'Tizz' for p in scope['cross_platform_product_mapping']['products'])
    config['plugin_handoff']['cross_platform_merge'] = {'enabled': False}
    daily.prepare('2026-11-09', tmp_path / 'off', config)
    # The new processing/template policy requires the frozen mapping even if an
    # old optional-cover flag remains in an edited config.
    assert daily.load(tmp_path / 'off' / 'scope.json')['cross_platform_product_mapping'] == scope['cross_platform_product_mapping']
