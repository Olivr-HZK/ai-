"""Validate and freeze the complete V2 role plan before a write is permitted."""
from __future__ import annotations

from ua_workflows.replica_pool_state import digest, require_sha256
from ua_workflows.replica_studio_api import identifier


SELECTIVE_CAPABILITIES = {'SELECTIVE_NATIVE': 'native_keep', 'SELECTIVE_BASELINE_VERIFIED': 'baseline_sha256'}
AUDIO_DECISIONS = {'verified_original_bgm', 'verified_replacement_bgm', 'confirmed_no_bgm'}
ROLE_SELECTION_FIELD = '要替换的人物'
ROLE_SELECTION_OPTIONS = tuple(f'C{i}' for i in range(1, 11))


def bind_reference_order(analyzed_role_ids, selected, references):
    """Match same-row attachments to explicitly selected roles in analysis-list order."""
    analyzed = set(analyzed_role_ids)
    if not analyzed or len(analyzed) != len(analyzed_role_ids) or analyzed.difference(ROLE_SELECTION_OPTIONS):
        raise ValueError('人物清单必须包含 C1 到 C10 内互不重复的角色编号')
    if selected is None:
        selected = []
    if not isinstance(selected, list) or any(sid not in ROLE_SELECTION_OPTIONS for sid in selected):
        raise ValueError('「要替换的人物」必须是 C1 到 C10 的多选值')
    if len(set(selected)) != len(selected) or set(selected) - analyzed:
        raise ValueError('「要替换的人物」包含重复或不在当前分析清单中的角色')
    expected = set(selected) if selected else analyzed
    ordered = [sid for sid in ROLE_SELECTION_OPTIONS if sid in expected]
    if len(references) != len(ordered):
        raise ValueError(f'按 {"、".join(ordered)} 的顺序需要 {len(ordered)} 张参考图，当前 {len(references)} 张')
    return dict(zip(ordered, references, strict=True))


def freeze_row_generation(snapshot, *, selected, references, **confirmation):
    mapping = bind_reference_order([role['source_id'] for role in snapshot['roles']], selected, references)
    replacements = [dict(reference, source_id=sid) for sid, reference in mapping.items()]
    return freeze_generation(snapshot, replacements=replacements, **confirmation)


def freeze_generation(snapshot, *, job_id, confirmation_id, replacements, keep_evidence, capability,
                      audio_manifest_sha256, audio_rights_decision, confirmed_roles=()):
    """Resolve by this analysis' source IDs rather than the arrival order of images."""
    prior = {key: value for key, value in snapshot.items() if key != 'snapshot_sha256'}
    if (prior.get('schema_version') != 2 or snapshot.get('snapshot_sha256') != digest(prior)
            or snapshot.get('replica_job_id') != job_id):
        raise ValueError('Invalid or superseded role analysis')
    roles = {role['source_id']: role for role in snapshot['roles']}
    if not roles or len(roles) != len(snapshot['roles']):
        raise ValueError('Missing or duplicate analyzed characters')
    confirmed = set(confirmed_roles)
    if confirmed - roles.keys():
        raise ValueError('Confirmation refers to a different analysis')
    for sid, role in roles.items():
        preview = role.get('preview') or {}
        if sid not in confirmed and preview.get('kind') not in {'native_source_verified', 'confirmed_source_frame'}:
            raise ValueError(f'{sid} original-character mapping still needs confirmation')
    plan = {}
    for reference in replacements:
        sid = reference.get('source_id')
        if sid not in roles or sid in plan:
            raise ValueError('Unknown or duplicate replacement role')
        plan[sid] = {
            'action': 'replace', 'reference_token': identifier(reference.get('reference_token')),
            'reference_sha256': require_sha256(reference.get('reference_sha256')),
            'upload_sha256': require_sha256(reference.get('upload_sha256')),
        }
    if not plan:
        raise ValueError('Select at least one role')
    retained = roles.keys() - plan.keys()
    if set(keep_evidence) != retained:
        raise ValueError('Each retained role needs its own verified keep evidence')
    if retained and capability not in SELECTIVE_CAPABILITIES:
        raise ValueError('Selective replacement is not verified for this backend')
    for sid in retained:
        evidence = keep_evidence[sid]
        if (evidence.get('job_id') != job_id or evidence.get('source_id') != sid
                or evidence.get('kind') != SELECTIVE_CAPABILITIES[capability]):
            raise ValueError(f'{sid} keep evidence does not match this Job and role')
        if roles[sid].get('baseline_reference') != evidence:
            raise ValueError(f'{sid} keep identity differs from the frozen analysis baseline')
        identity = evidence.get('identity')
        if evidence['kind'] == 'baseline_sha256':
            require_sha256(identity)
        elif not isinstance(identity, str) or not identity:
            raise ValueError(f'{sid} native keep identity is missing')
        plan[sid] = {'action': 'keep', 'kind': evidence['kind'], 'identity': identity}
    if audio_rights_decision not in AUDIO_DECISIONS:
        raise ValueError('This delivery needs a confirmed audio decision')
    body = {
        'schema_version': 2, 'workflow_version': 'explicit-role-selection-v2',
        'analysis_id': snapshot['analysis_id'], 'replica_job_id': identifier(job_id),
        'cast_snapshot_sha256': snapshot['snapshot_sha256'], 'confirmation_id': identifier(confirmation_id),
        'roles': {sid: plan[sid] for sid in sorted(plan)}, 'audio_manifest_sha256': require_sha256(audio_manifest_sha256),
        'audio_rights_decision': audio_rights_decision,
    }
    return {**body, 'plan_sha256': digest(body)}
