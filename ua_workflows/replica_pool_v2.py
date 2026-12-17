"""V2 stage coordinator. Adapters return verified readbacks, not raw API responses."""
from __future__ import annotations

from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path

from ua_workflows.replica_cast_analysis import freeze_cast, segment_windows
from ua_workflows.replica_pool_scheduler import acquire, group_lock_path, record_lock_path
from ua_workflows.replica_pool_state import ActionJournal, digest, require_sha256, sha256_file, source_reservation_path
from ua_workflows.replica_role_selection import AUDIO_DECISIONS, SELECTIVE_CAPABILITIES
from ua_workflows.replica_studio_api import identifier, save_private


def _identity(data, key):
    identity = require_sha256(data.get(key))
    if data.get('schema_version') != 2 or identity != digest({k: v for k, v in data.items() if k != key}):
        raise ValueError('Frozen data does not match its identity')
    return identity


def _analysis_path(root, snapshot):
    return (Path(root) / 'v2' / 'rows' / identifier(snapshot['parent_record_id'])
            / identifier(snapshot['analysis_id']) / 'analysis.json')


def _save_frozen(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_suffix('.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if path.exists():
            if json.loads(path.read_text()) != value:
                raise ValueError('A frozen version already exists with different content')
        else:
            save_private(path, value)
    return path


def store_analysis(root, snapshot):
    _identity(snapshot, 'snapshot_sha256')
    return _save_frozen(_analysis_path(root, snapshot), snapshot)


def store_generation(root, snapshot, plan):
    analysis_identity = _identity(snapshot, 'snapshot_sha256')
    plan_identity = _identity(plan, 'plan_sha256')
    if (plan.get('workflow_version') != 'explicit-role-selection-v2'
            or plan.get('analysis_id') != snapshot['analysis_id']
            or plan.get('replica_job_id') != snapshot['replica_job_id']
            or plan.get('cast_snapshot_sha256') != analysis_identity):
        raise ValueError('Confirmation is tied to a different analysis')
    path = _analysis_path(root, snapshot)
    if not path.is_file() or json.loads(path.read_text()) != snapshot:
        raise ValueError('Save the exact verified analysis before recording confirmation')
    return _save_frozen(path.parent / 'generations' / plan_identity / 'plan.json', plan)


class ReadbackRequired(RuntimeError):
    """An action has already started and requires a verified readback."""


class DefiniteRejection(RuntimeError):
    """The transport verified that the service did not apply the request."""


def _expect(actual, expected):
    if not isinstance(actual, dict) or any(actual.get(key) != value for key, value in expected.items()):
        raise ValueError('Readback does not match this action')
    return actual


def _request_identity(request):
    for field in ('record_id', 'analysis_id', 'account_id', 'approval_id'):
        identifier(request[field])
    for field in ('source_sha256', 'master_sha256', 'prepared_sha256', 'audio_manifest_sha256'):
        require_sha256(request[field])
    return digest(request)


class PoolV2:
    """Coordinate normalized Replica and Feishu operations behind explicit capability gates.

    The adapter reads current approval, job and result state, dispatches actions, and
    reconciles existing actions. Production adapters are deliberately left unregistered
    until the real contracts and access are verified.
    """

    def __init__(self, root, adapter, *, enabled=False, selective_capability=None, multisegment=False):
        self.root = Path(root)
        self.adapter = adapter
        self.enabled = enabled
        self.selective_capability = selective_capability
        self.multisegment = multisegment

    @contextmanager
    def _lease(self, request, stage, identity):
        record_id, source = request['record_id'], request['source_sha256']
        path = source_reservation_path(self.root, source)
        if not self.enabled and not path.exists():
            raise PermissionError('V2 is disabled')
        fds = []
        try:
            for lock_path in (record_lock_path(self.root, record_id), group_lock_path(self.root, source)):
                fd = acquire(lock_path)
                if fd is None:
                    raise BlockingIOError('Record or source is already running')
                fds.append(fd)
            owner = {'record_id': record_id, 'analysis_id': request['analysis_id'], 'stage': stage, 'identity': identity}
            if path.exists() and json.loads(path.read_text()) != owner:
                raise BlockingIOError('Source is waiting for an earlier V2 action to be reconciled')
            if not self.enabled and not path.exists():
                raise PermissionError('V2 is disabled')
            for entry in (self.root / 'scheduler' / 'records').glob('*.json'):
                legacy = json.loads(entry.read_text())
                if (legacy.get('video_key') == source and legacy.get('phase') in
                        {'running', 'launch_intent', 'orphaned', 'quarantined', 'superseded', 'connection_wait'}):
                    raise BlockingIOError('Source belongs to an active or unresolved V1 record')
            yield path, owner
        finally:
            for fd in reversed(fds):
                os.close(fd)

    def _authorize(self, request, generation=None):
        if not self.enabled:
            raise PermissionError('V2 is disabled for new actions')
        fields = self.adapter.approval(request['record_id'])
        expected = {'approved': True, 'analysis_request_sha256': _request_identity(request)}
        if generation is None:
            expected['analysis_authorized'] = True
        else:
            expected['generation_plan_sha256'] = generation
        try:
            _expect(fields, expected)
        except ValueError as error:
            raise PermissionError('Current approval or frozen inputs changed') from error

    def _action(self, journal, lease, request, action, intent, expected, *, id_field=None, generation=None):
        def checked(receipt):
            receipt = _expect(receipt, expected)
            if id_field:
                identifier(receipt.get(id_field))
            return receipt

        entry = journal.read(action)
        if entry is not None:
            if entry['intent_sha256'] != digest(intent):
                raise ValueError('Original action has different inputs')
            if entry['stage'] == 'confirmed':
                return checked(entry['receipt'])
            if entry['stage'] == 'rejected':
                raise DefiniteRejection(entry['receipt']['reason'])
            receipt = self.adapter.reconcile(action, intent)
            if receipt is None:
                raise ReadbackRequired(action)
            checked(receipt)
            journal.observe(action, intent, 'confirmed', receipt)
            return receipt
        self._authorize(request, generation)
        path, owner = lease
        _save_frozen(path, owner)
        if not journal.begin(action, intent):
            raise ReadbackRequired(action)
        try:
            receipt = checked(self.adapter.dispatch(action, intent))
        except DefiniteRejection as error:
            journal.observe(action, intent, 'rejected', {'reason': str(error)})
            path.unlink(missing_ok=True)
            raise
        except Exception as error:
            journal.observe(action, intent, 'unknown', {'error_type': type(error).__name__})
            raise ReadbackRequired(action) from error
        journal.observe(action, intent, 'confirmed', receipt)
        return receipt

    def run_analysis(self, request):
        identity = _request_identity(request)
        rid, aid = request['record_id'], request['analysis_id']
        journal = ActionJournal(self.root, rid, aid)
        with self._lease(request, 'analysis', identity) as lease:
            _save_frozen(journal.directory / 'request.json', request)
            binding = {'record_id': rid, 'analysis_id': aid, 'account_id': request['account_id'],
                       'prepared_sha256': request['prepared_sha256']}
            intent = {**binding, 'request_sha256': identity}
            upload = self._action(journal, lease, request, 'upload-analysis', intent, binding, id_field='job_id')
            job_id = upload['job_id']
            _save_frozen(self.root / 'v2' / 'job-owners' / (job_id + '.json'), binding)
            stored = journal.directory / 'analysis.json'
            if stored.is_file():
                snapshot = json.loads(stored.read_text())
                _identity(snapshot, 'snapshot_sha256')
                _expect(snapshot, {'replica_job_id': job_id, 'parent_record_id': rid, 'analysis_id': aid,
                                   'account_id': request['account_id'], 'source_sha256': request['source_sha256'],
                                   'master_sha256': request['master_sha256'], 'prepared_sha256': request['prepared_sha256']})
            else:
                observed = self.adapter.analysis(job_id)
                if observed is None:
                    return {'phase': 'analyzing', 'job_id': job_id}
                _expect(observed, {'job_id': job_id, 'account_id': request['account_id'],
                                   'prepared_sha256': request['prepared_sha256']})
                _expect(observed['job'], {'id': job_id})
                snapshot = freeze_cast(observed['job'], account_id=request['account_id'], record_id=rid, analysis_id=aid,
                                       media=request, previews=observed.get('previews'), baselines=observed.get('baselines'))
                store_analysis(self.root, snapshot)
            publication = {'record_id': rid, 'analysis_id': aid, 'job_id': job_id,
                           'snapshot_sha256': snapshot['snapshot_sha256'],
                           'role_ids': [role['source_id'] for role in snapshot['roles']]}
            self._action(journal, lease, request, 'publish-cast', {**publication, 'snapshot': snapshot}, publication)
            lease[0].unlink(missing_ok=True)
            return {'phase': 'awaiting_confirmation', 'snapshot': snapshot}

    def _verify_job(self, snapshot, confirmed_roles):
        state = self.adapter.role_state(snapshot['replica_job_id'])
        _expect(state, {'job_id': snapshot['replica_job_id'], 'account_id': snapshot['account_id'],
                        'prepared_sha256': snapshot['prepared_sha256']})
        revision = state.get('revision')
        if (type(revision) is not int or revision < snapshot['analysis_revision']
                or state.get('snapshot_sha256') != snapshot['snapshot_sha256']):
            raise ValueError('The analyzed Job version changed')
        if set(state['roles']) != {role['source_id'] for role in snapshot['roles']}:
            raise ValueError('The analyzed role set changed')
        for sid, identity in confirmed_roles.items():
            if state['roles'][sid] != identity:
                raise ValueError(f'{sid} current image differs from the frozen plan')
        return revision

    def run_generation(self, request, snapshot, plan):
        identity = _request_identity(request)
        rid, aid = request['record_id'], request['analysis_id']
        _expect(snapshot, {'parent_record_id': rid, 'analysis_id': aid, 'account_id': request['account_id'],
                           **{field: request[field] for field in ('source_sha256', 'master_sha256', 'prepared_sha256')}})
        plan_id = _identity(plan, 'plan_sha256')
        _expect(plan, {'audio_manifest_sha256': request['audio_manifest_sha256']})
        identifier(plan.get('confirmation_id'))
        if plan.get('audio_rights_decision') not in AUDIO_DECISIONS:
            raise ValueError('This delivery needs a confirmed audio decision')
        windows = snapshot['segment_windows_ms']
        if not windows or (len(windows) > 1 and not self.multisegment):
            raise ValueError('The complete output timeline is not enabled')
        analysis_journal = ActionJournal(self.root, rid, aid)
        published = analysis_journal.read('publish-cast')
        if (not published or published['stage'] != 'confirmed'
                or published['receipt']['snapshot_sha256'] != snapshot['snapshot_sha256']
                or digest(json.loads((analysis_journal.directory / 'request.json').read_text())) != identity):
            raise ValueError('Generation requires the original published analysis')

        expected_role_ids = {role['source_id'] for role in snapshot['roles']}
        if set(plan['roles']) != expected_role_ids:
            raise ValueError('Generation has an incomplete role plan')
        frozen = {role['source_id']: role.get('baseline_reference') for role in snapshot['roles']}
        keep = {}
        replace = {}
        for sid, role in plan['roles'].items():
            if role['action'] == 'keep':
                proof = frozen[sid] or {}
                if (role.get('kind') != SELECTIVE_CAPABILITIES.get(self.selective_capability)
                        or proof.get('kind') != role['kind'] or proof.get('identity') != role['identity']):
                    raise ValueError('Selective keep has not been verified for this role')
                keep[sid] = role['identity']
            elif role['action'] == 'replace':
                identifier(role['reference_token'])
                require_sha256(role['reference_sha256'])
                replace[sid] = require_sha256(role['upload_sha256'])
            else:
                raise ValueError('Role action is invalid')
        if not replace:
            raise ValueError('Generation needs a replacement')

        journal = ActionJournal(self.root, rid, aid, plan_id)
        with self._lease(request, 'generation', plan_id) as lease:
            store_generation(self.root, snapshot, plan)
            generation_owner = analysis_journal.directory / 'generation-owner.json'
            owned = {'plan_sha256': plan_id}
            if generation_owner.exists() and json.loads(generation_owner.read_text()) != owned:
                raise ValueError('An earlier confirmation owns generation for this analysis')
            job_id = snapshot['replica_job_id']
            binding = {'record_id': rid, 'analysis_id': aid, 'job_id': job_id, 'plan_sha256': plan_id}
            confirmed_roles = keep.copy()
            for sid, upload_hash in replace.items():
                action = 'portrait-' + sid
                expected = {**binding, 'source_id': sid, 'upload_sha256': upload_hash}
                prior = journal.read(action)
                intent = prior['intent'] if prior else {
                    **expected, 'reference_token': plan['roles'][sid]['reference_token'],
                    'reference_sha256': plan['roles'][sid]['reference_sha256'],
                    'revision': self._verify_job(snapshot, confirmed_roles),
                }
                self._action(journal, lease, request, action, intent, expected, generation=plan_id)
                confirmed_roles[sid] = upload_hash
            prior = journal.read('generate')
            intent = prior['intent'] if prior else {
                **binding, 'roles': plan['roles'], 'revision': self._verify_job(snapshot, confirmed_roles),
            }
            if prior is None:
                self._authorize(request, plan_id)
                _save_frozen(generation_owner, owned)
            receipt = self._action(journal, lease, request, 'generate', intent, binding,
                                   id_field='queue_ticket', generation=plan_id)
            ticket = receipt['queue_ticket']
            result = self.adapter.generation_result(job_id, ticket)
            if result is None:
                return {'phase': 'swapping', 'queue_ticket': ticket}
            _expect(result, {**binding, 'queue_ticket': ticket, 'role_identities': confirmed_roles})
            files = [segment.get('file') for segment in result['segments']]
            if segment_windows(result['segments']) != windows or not all(files) or len(set(files)) != len(files):
                raise ValueError('Result files do not cover the complete frozen timeline')
            rendered = journal.directory / 'rendered.json'
            if rendered.exists():
                media = json.loads(rendered.read_text())
            else:
                self._authorize(request, plan_id)
                media = self.adapter.postprocess(result, plan)
            _expect(media, {'verified': True, 'queue_ticket': ticket, 'plan_sha256': plan_id})
            path = Path(media['path'])
            if sha256_file(path) != require_sha256(media['sha256']) or media['bytes'] != path.stat().st_size:
                raise ValueError('Final media differs from the verified result')
            _save_frozen(rendered, media)
            delivery = {**binding, 'queue_ticket': ticket, 'sha256': media['sha256'], 'bytes': media['bytes']}
            final = self._action(journal, lease, request, 'deliver', {**delivery, 'path': str(path)}, delivery,
                                 id_field='attachment_id', generation=plan_id)
            lease[0].unlink(missing_ok=True)
            return {'phase': 'completed', 'delivery': final}
