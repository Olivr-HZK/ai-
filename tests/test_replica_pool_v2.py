from concurrent.futures import ThreadPoolExecutor

import pytest

from ua_workflows.replica_cast_analysis import freeze_cast
from ua_workflows.replica_pool_scheduler import claimed_row, eligible, input_signature
from ua_workflows.replica_pool_state import ActionJournal
from ua_workflows.replica_pool_v2 import store_analysis, store_generation
from ua_workflows.replica_role_selection import bind_reference_order, freeze_generation, freeze_row_generation


def test_journal_grants_one_dispatch_and_reconciles_original_attempt(tmp_path):
    journal = ActionJournal(tmp_path, 'rec1', 'analysis1', 'generation1')
    intent = {'job_id': 'job1', 'plan_sha256': 'a' * 64}
    with ThreadPoolExecutor(max_workers=4) as pool:
        created = list(pool.map(lambda _: journal.begin('generate', intent), range(8)))
    assert created.count(True) == 1
    journal.observe('generate', intent, 'unknown', {'error': 'timeout'})
    restored = ActionJournal(tmp_path, 'rec1', 'analysis1', 'generation1')
    assert not restored.begin('generate', intent)
    assert restored.read('generate')['stage'] == 'unknown'
    receipt = {'ticket': 'ticket1'}
    final = restored.observe('generate', intent, 'confirmed', receipt)
    assert final['earlier_observations'] == [{'error': 'timeout'}]
    assert restored.observe('generate', intent, 'confirmed', receipt) == final
    with pytest.raises(ValueError, match='cannot be overwritten'):
        restored.observe('generate', intent, 'confirmed', {'ticket': 'other'})
    with pytest.raises(ValueError, match='intent changed'):
        restored.begin('generate', {**intent, 'plan_sha256': 'b' * 64})


def _cast(previews=None, *, baseline=True):
    job = {
        'id': 'job1', 'revision': 7, 'step_states': {'analysis': 'done'},
        'cast_members': [{'source_id': sid, 'source_name': name, 'portrait_file': f'references/{sid}.png'}
                         for sid, name in (('C3', 'Boyfriend'), ('C1', 'Woman'), ('C2', 'Santa'))],
        'analysis': {'gemini': {'on_screen_characters': [{'id': 'C2', 'appearance': 'White beard'}]}},
    }
    media = {'source_sha256': 'a' * 64, 'master_sha256': 'b' * 64, 'prepared_sha256': 'c' * 64}
    return freeze_cast(job, account_id='account1', record_id='rec1', analysis_id='analysis1',
                       media=media, previews=previews,
                       baselines={sid: _keep(sid) for sid in ('C1', 'C2', 'C3')} if baseline else None)


def test_cast_joins_by_id_and_excludes_current_target_portraits():
    snapshot = _cast(baseline=False)
    assert [r['source_id'] for r in snapshot['roles']] == ['C1', 'C2', 'C3']
    assert snapshot['roles'][1]['description'] == 'White beard'
    assert all(r['preview'] is None for r in snapshot['roles'])
    assert all(r['baseline_reference'] is None for r in snapshot['roles'])
    assert 'portrait_file' not in str(snapshot)
    evidence = {'job_id': 'job2', 'source_id': 'C2', 'kind': 'native_source_verified',
                'sha256': 'b' * 64, 'evidence': 'example verified media'}
    with pytest.raises(ValueError, match='does not belong'):
        _cast({'C2': evidence})


def _replace(sid):
    return {'source_id': sid, 'reference_token': f'token-{sid}',
            'reference_sha256': 'e' * 64, 'upload_sha256': 'f' * 64}


def _keep(sid):
    return {'job_id': 'job1', 'source_id': sid, 'kind': 'baseline_sha256', 'identity': 'd' * 64}


def _plan(snapshot, **changes):
    options = {
        'job_id': 'job1', 'confirmation_id': 'confirmation1', 'replacements': [_replace('C2')],
        'keep_evidence': {sid: _keep(sid) for sid in ('C1', 'C3')},
        'capability': 'SELECTIVE_BASELINE_VERIFIED', 'audio_manifest_sha256': 'a' * 64,
        'audio_rights_decision': 'verified_original_bgm', 'confirmed_roles': ['C1', 'C2', 'C3'],
    }
    return freeze_generation(snapshot, **(options | changes))


def test_freeze_selected_roles_without_attachment_order_and_require_keep_evidence():
    snapshot = _cast()
    plan = _plan(snapshot)
    assert [plan['roles'][sid]['action'] for sid in ('C1', 'C2', 'C3')] == ['keep', 'replace', 'keep']
    first = _plan(snapshot, replacements=[_replace('C3'), _replace('C1')], keep_evidence={'C2': _keep('C2')})
    second = _plan(snapshot, replacements=[_replace('C1'), _replace('C3')], keep_evidence={'C2': _keep('C2')})
    assert first['plan_sha256'] == second['plan_sha256']


@pytest.mark.parametrize(('changes', 'message'), [
    ({'confirmed_roles': []}, 'needs confirmation'),
    ({'job_id': 'job2'}, 'superseded'),
    ({'capability': 'SELECTIVE_UNSUPPORTED'}, 'not verified'),
    ({'keep_evidence': {}}, 'own verified keep evidence'),
    ({'keep_evidence': {'C1': _keep('C3'), 'C3': _keep('C3')}}, 'does not match'),
    ({'keep_evidence': {'C1': {**_keep('C1'), 'identity': 'a' * 64}, 'C3': _keep('C3')}}, 'frozen analysis baseline'),
    ({'replacements': [_replace('C2'), _replace('C2')]}, 'duplicate replacement'),
    ({'audio_rights_decision': 'unverified'}, 'confirmed audio decision'),
])
def test_blocks_generation_plans_missing_contract_evidence(changes, message):
    with pytest.raises(ValueError, match=message):
        _plan(_cast(), **changes)


@pytest.mark.parametrize('v2_fields', [
    {'要替换的人物': ['C3', 'C1']}, {'换人模式': '指定角色'}, {'分析版本': 'analysis1'},
])
def test_v1_guard_protects_explicit_v2_rows_even_after_old_claim(v2_fields):
    original = {'fields': {'需求类型': '替换人物', '需求状态': '已验收', '复刻状态': '继续执行'}}
    newer = {'fields': {**original['fields'], **v2_fields}}
    assert eligible(original)
    assert not eligible(newer)
    assert claimed_row(newer, input_signature(original), []) is None


def test_same_row_reference_order_uses_numeric_roles_and_empty_selection_means_all():
    roles = ['C10', 'C1', 'C2']
    assert bind_reference_order(roles, ['C10', 'C2'], ['first', 'second']) == {'C2': 'first', 'C10': 'second'}
    assert bind_reference_order(roles, [], ['first', 'second', 'third']) == {
        'C1': 'first', 'C2': 'second', 'C10': 'third',
    }


@pytest.mark.parametrize(('selection', 'references', 'message'), [
    (['C4'], ['a'], '不在当前分析清单'),
    (['C2', 'C2'], ['a', 'b'], '重复'),
    (['C11'], ['a'], 'C1 到 C10'),
    (['C1', 'C3'], ['a'], '需要 2 张参考图'),
    ([], ['a', 'b'], '需要 3 张参考图'),
])
def test_same_row_reference_validation(selection, references, message):
    with pytest.raises(ValueError, match=message):
        bind_reference_order(['C1', 'C3', 'C2'], selection, references)


def test_same_row_partial_plan_is_still_held_without_a_verified_backend():
    snapshot = _cast()
    with pytest.raises(ValueError, match='not verified'):
        freeze_row_generation(
            snapshot, selected=['C3', 'C1'],
            references=[{k: v for k, v in _replace(sid).items() if k != 'source_id'} for sid in ('C1', 'C3')],
            job_id='job1', confirmation_id='confirmation1', keep_evidence={'C2': _keep('C2')},
            capability='SELECTIVE_UNSUPPORTED', audio_manifest_sha256='a' * 64,
            audio_rights_decision='confirmed_no_bgm', confirmed_roles=['C1', 'C2', 'C3'],
        )


def test_store_generation_is_bound_to_frozen_analysis_and_content(tmp_path):
    snapshot = _cast()
    plan = _plan(snapshot)
    with pytest.raises(ValueError, match='exact verified analysis'):
        store_generation(tmp_path, snapshot, plan)
    analysis_path = store_analysis(tmp_path, snapshot)
    assert store_analysis(tmp_path, snapshot) == analysis_path
    generation_path = store_generation(tmp_path, snapshot, plan)
    assert generation_path.parent.name == plan['plan_sha256']
    assert store_generation(tmp_path, snapshot, plan) == generation_path
    with pytest.raises(ValueError, match='does not match its identity'):
        store_generation(tmp_path, snapshot, {**plan, 'replica_job_id': 'other'})
