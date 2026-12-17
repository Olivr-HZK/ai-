from pathlib import Path

import pytest

from ua_workflows.replica_pool_state import digest, sha256_file, v2_source_reserved
from ua_workflows.replica_pool_v2 import PoolV2, ReadbackRequired
from ua_workflows.replica_role_selection import freeze_generation, freeze_row_generation


REQUEST = {'record_id': 'rec1', 'analysis_id': 'analysis1', 'account_id': 'account1', 'approval_id': 'approval1',
           'source_sha256': 'a' * 64, 'master_sha256': 'b' * 64, 'prepared_sha256': 'c' * 64,
           'audio_manifest_sha256': 'd' * 64}
WINDOWS = [{'start_s': 0, 'end_s': 2}, {'start_s': 2, 'end_s': 5}]


class Adapter:
    """Normalized mock with independent write and readback operations."""

    def __init__(self, tmp_path, lose=None):
        self.tmp_path = tmp_path
        self.calls, self.reads, self.receipts = [], [], {}
        self.lose = lose
        self.can_reconcile = True
        self.result_ready = True
        self.approved = True
        self.confirmation = None
        self.revision = 7
        self.postprocess_error = False
        self.windows = WINDOWS
        self.roles = {sid: 'e' * 64 for sid in ('C1', 'C2', 'C3')}
        self.baselines = {sid: {'job_id': 'job1', 'source_id': sid, 'kind': 'baseline_sha256', 'identity': value}
                          for sid, value in self.roles.items()}

    def approval(self, record_id):
        assert record_id == REQUEST['record_id']
        return {'approved': self.approved, 'analysis_authorized': True,
                'analysis_request_sha256': digest(REQUEST), 'generation_plan_sha256': self.confirmation}

    def dispatch(self, action, intent):
        self.calls.append(action)
        receipt = {k: v for k, v in intent.items() if k not in {'snapshot', 'path'}}
        if action == 'upload-analysis':
            receipt['job_id'] = 'job1'
        elif action.startswith('portrait-'):
            assert intent['revision'] == self.revision
            self.roles[intent['source_id']] = intent['upload_sha256']
            self.revision += 1
        elif action == 'generate':
            assert intent['revision'] == self.revision
            receipt['queue_ticket'] = 'ticket1'
        elif action == 'deliver':
            assert sha256_file(intent['path']) == intent['sha256']
            receipt['attachment_id'] = 'attachment1'
        self.receipts[action] = receipt
        if action == self.lose:
            raise TimeoutError('fixture lost the response after applying the request')
        return receipt

    def reconcile(self, action, intent):
        self.reads.append(action)
        return self.receipts.get(action) if self.can_reconcile else None

    def analysis(self, job_id):
        return {
            'job_id': job_id, 'account_id': REQUEST['account_id'], 'prepared_sha256': REQUEST['prepared_sha256'],
            'job': {'id': job_id, 'revision': self.revision, 'step_states': {'analysis': 'done'},
                    'segments': WINDOWS, 'cast_members': [{'source_id': sid} for sid in ('C3', 'C1', 'C2')]},
            'baselines': self.baselines,
        }

    def role_state(self, job_id):
        return {'job_id': job_id, 'account_id': REQUEST['account_id'], 'prepared_sha256': REQUEST['prepared_sha256'],
                'snapshot_sha256': self.receipts['publish-cast']['snapshot_sha256'],
                'revision': self.revision, 'roles': self.roles.copy()}

    def generation_result(self, job_id, ticket):
        if not self.result_ready:
            return None
        return {**self.receipts['generate'], 'job_id': job_id, 'queue_ticket': ticket,
                'role_identities': self.roles.copy(),
                'segments': [{**window, 'file': f'file-{i}.mp4'} for i, window in enumerate(self.windows)]}

    def postprocess(self, result, plan):
        self.calls.append('postprocess')
        if self.postprocess_error:
            raise OSError('fixture render interrupted')
        path = self.tmp_path / 'verified.mp4'
        path.write_bytes(b'normalized adapter proof fixture')
        return {'verified': True, 'queue_ticket': result['queue_ticket'], 'plan_sha256': plan['plan_sha256'],
                'path': str(path), 'sha256': sha256_file(path), 'bytes': path.stat().st_size}


def _pool(tmp_path, adapter):
    return PoolV2(tmp_path, adapter, enabled=True, selective_capability='SELECTIVE_BASELINE_VERIFIED', multisegment=True)


def _confirm(adapter, snapshot, confirmation='confirmation1'):
    plan = freeze_generation(
        snapshot, job_id='job1', confirmation_id=confirmation,
        replacements=[{'source_id': 'C2', 'reference_token': 'portrait2',
                       'reference_sha256': 'f' * 64, 'upload_sha256': '1' * 64}],
        keep_evidence={sid: adapter.baselines[sid] for sid in ('C1', 'C3')},
        capability='SELECTIVE_BASELINE_VERIFIED', audio_manifest_sha256=REQUEST['audio_manifest_sha256'],
        audio_rights_decision='confirmed_no_bgm', confirmed_roles=('C1', 'C2', 'C3'))
    adapter.confirmation = plan['plan_sha256']
    return plan


@pytest.mark.parametrize('selection', [[], ['C3', 'C2', 'C1']])
def test_same_row_all_roles_finish_without_selective_backend_capability(tmp_path, selection):
    adapter = Adapter(tmp_path)
    adapter.baselines = {}
    pool = PoolV2(tmp_path, adapter, enabled=True, multisegment=True)
    analysis = pool.run_analysis(REQUEST)
    assert analysis['phase'] == 'awaiting_confirmation'
    assert not v2_source_reserved(tmp_path, REQUEST['source_sha256'])
    snapshot = analysis['snapshot']
    plan = freeze_row_generation(
        snapshot, selected=selection,
        references=[{'reference_token': f'portrait{i}', 'reference_sha256': 'f' * 64,
                     'upload_sha256': str(i) * 64} for i in range(1, 4)],
        job_id='job1', confirmation_id='all-roles', keep_evidence={}, capability=None,
        audio_manifest_sha256=REQUEST['audio_manifest_sha256'], audio_rights_decision='confirmed_no_bgm',
        confirmed_roles=('C1', 'C2', 'C3'),
    )
    adapter.confirmation = plan['plan_sha256']
    assert pool.run_generation(REQUEST, snapshot, plan)['phase'] == 'completed'
    assert pool.run_generation(REQUEST, snapshot, plan)['phase'] == 'completed'
    assert adapter.roles == {f'C{i}': str(i) * 64 for i in range(1, 4)}
    assert adapter.calls == ['upload-analysis', 'publish-cast', 'portrait-C1', 'portrait-C2',
                             'portrait-C3', 'generate', 'postprocess', 'deliver']


def test_two_stage_isolated_acceptance_keeps_other_roles_and_recovers_after_restart(tmp_path):
    adapter = Adapter(tmp_path)
    pool = _pool(tmp_path, adapter)
    analysis = pool.run_analysis(REQUEST)
    assert analysis['phase'] == 'awaiting_confirmation'
    assert not v2_source_reserved(tmp_path, REQUEST['source_sha256'])
    assert adapter.calls == ['upload-analysis', 'publish-cast']
    snapshot = analysis['snapshot']
    assert [role['source_id'] for role in snapshot['roles']] == ['C1', 'C2', 'C3']
    plan = _confirm(adapter, snapshot)
    adapter.result_ready = False
    assert pool.run_generation(REQUEST, snapshot, plan)['phase'] == 'swapping'
    assert v2_source_reserved(tmp_path, REQUEST['source_sha256'])
    adapter.result_ready = True
    restarted = _pool(tmp_path, adapter)
    result = restarted.run_generation(REQUEST, snapshot, plan)
    assert result['phase'] == 'completed'
    assert result['delivery']['attachment_id'] == 'attachment1'
    assert adapter.roles == {'C1': 'e' * 64, 'C2': '1' * 64, 'C3': 'e' * 64}
    assert not v2_source_reserved(tmp_path, REQUEST['source_sha256'])
    assert restarted.run_generation(REQUEST, snapshot, plan) == result
    assert adapter.calls == ['upload-analysis', 'publish-cast', 'portrait-C2', 'generate', 'postprocess', 'deliver']
    newer = _confirm(adapter, snapshot, 'confirmation2')
    with pytest.raises(ValueError, match='earlier confirmation'):
        restarted.run_generation(REQUEST, snapshot, newer)
    assert adapter.calls.count('generate') == 1


@pytest.mark.parametrize('action', ['upload-analysis', 'publish-cast', 'portrait-C2', 'generate', 'deliver'])
def test_lost_responses_only_reconcile_the_original_action(tmp_path, action):
    adapter = Adapter(tmp_path, lose=action)
    pool = _pool(tmp_path, adapter)
    if action in {'upload-analysis', 'publish-cast'}:
        run = lambda: pool.run_analysis(REQUEST)
        end_phase = 'awaiting_confirmation'
    else:
        snapshot = pool.run_analysis(REQUEST)['snapshot']
        plan = _confirm(adapter, snapshot)
        run = lambda: pool.run_generation(REQUEST, snapshot, plan)
        end_phase = 'completed'
    with pytest.raises(ReadbackRequired, match=action):
        run()
    assert v2_source_reserved(tmp_path, REQUEST['source_sha256'])
    adapter.can_reconcile = False
    with pytest.raises(ReadbackRequired, match=action):
        run()
    assert adapter.calls.count(action) == 1
    adapter.can_reconcile = True
    assert run()['phase'] == end_phase
    assert adapter.calls.count(action) == 1
    assert not v2_source_reserved(tmp_path, REQUEST['source_sha256'])


def test_freeze_approval_baseline_and_timeline_before_side_effects(tmp_path):
    adapter = Adapter(tmp_path)
    with pytest.raises(PermissionError, match='disabled'):
        PoolV2(tmp_path, adapter).run_analysis(REQUEST)
    pool = _pool(tmp_path, adapter)
    adapter.approved = False
    with pytest.raises(PermissionError, match='approval'):
        pool.run_analysis(REQUEST)
    assert not adapter.calls
    adapter.approved = True
    snapshot = pool.run_analysis(REQUEST)['snapshot']
    plan = _confirm(adapter, snapshot)
    with pytest.raises(ValueError, match='complete output timeline'):
        PoolV2(tmp_path, adapter, enabled=True).run_generation(REQUEST, snapshot, plan)
    with pytest.raises(ValueError, match='keep has not been verified'):
        PoolV2(tmp_path, adapter, enabled=True, multisegment=True).run_generation(REQUEST, snapshot, plan)
    adapter.roles['C1'] = '9' * 64
    with pytest.raises(ValueError, match='current image differs'):
        pool.run_generation(REQUEST, snapshot, plan)
    assert adapter.calls == ['upload-analysis', 'publish-cast']


def test_incomplete_result_and_local_render_failure_do_not_resubmit(tmp_path):
    adapter = Adapter(tmp_path)
    pool = _pool(tmp_path, adapter)
    snapshot = pool.run_analysis(REQUEST)['snapshot']
    plan = _confirm(adapter, snapshot)
    adapter.windows = WINDOWS[:1]
    with pytest.raises(ValueError, match='complete frozen timeline'):
        pool.run_generation(REQUEST, snapshot, plan)
    assert adapter.calls.count('generate') == 1 and 'deliver' not in adapter.calls
    adapter.windows = WINDOWS
    adapter.postprocess_error = True
    with pytest.raises(OSError, match='render interrupted'):
        pool.run_generation(REQUEST, snapshot, plan)
    adapter.postprocess_error = False
    adapter.approved = False
    with pytest.raises(PermissionError, match='approval'):
        pool.run_generation(REQUEST, snapshot, plan)
    assert 'deliver' not in adapter.calls
    adapter.approved = True
    assert pool.run_generation(REQUEST, snapshot, plan)['phase'] == 'completed'
    assert adapter.calls.count('generate') == 1 and adapter.calls.count('deliver') == 1


def test_rollback_allows_reading_an_unresolved_ticket_but_starts_no_new_actions(tmp_path):
    adapter = Adapter(tmp_path, lose='generate')
    enabled = _pool(tmp_path, adapter)
    snapshot = enabled.run_analysis(REQUEST)['snapshot']
    plan = _confirm(adapter, snapshot)
    with pytest.raises(ReadbackRequired, match='generate'):
        enabled.run_generation(REQUEST, snapshot, plan)

    disabled = PoolV2(tmp_path, adapter, selective_capability='SELECTIVE_BASELINE_VERIFIED', multisegment=True)
    with pytest.raises(PermissionError, match='disabled for new actions'):
        disabled.run_generation(REQUEST, snapshot, plan)
    assert adapter.reads == ['generate']
    assert v2_source_reserved(tmp_path, REQUEST['source_sha256'])
    assert adapter.calls == ['upload-analysis', 'publish-cast', 'portrait-C2', 'generate']
