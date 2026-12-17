"""Submit the documented model-swap step for an existing video task."""
from ua_workflows.replica_portraits import characters
from ua_workflows.replica_studio_api import BUSY, SWAP_OPTIONS, ReplicaError, identifier, validate_workflow_body


def swap_segments(job):
    if job.get('video_route', 'model_swap') != 'model_swap' or job.get('source_kind') == 'playable':
        raise ReplicaError('unsupported_action', 'Select a video task on the model_swap route')
    segments = job.get('segments', [])
    if (not isinstance(segments, list)
            or any(not isinstance(row, dict) or type(row.get('index')) is not int or row['index'] < 1
                   for row in segments)
            or len({row['index'] for row in segments}) != len(segments)):
        raise ReplicaError('invalid_response', 'Swap segments are not uniquely identified')
    return [{key: row.get(key) for key in ('index', 'start_s', 'end_s', 'video_file')} for row in segments]


def swap_status(job):
    segments = swap_segments(job)
    dashboard = job.get('dashboard') or {}
    if (job.get('status') in BUSY or job.get('status') == 'processing'
            or dashboard.get('running') or job.get('retrying')):
        state = 'running'
    elif job.get('status') in {'error', 'interrupted'} or dashboard.get('has_error'):
        state = 'error'
    elif segments and all(isinstance(row['video_file'], str) and row['video_file'] for row in segments):
        state = 'ready'
    else:
        state = 'waiting'
    return state, segments


def _is_happywan_value(value):
    return isinstance(value, str) and 'happywan' in value.lower()


def swap_fallback_info(job):
    """Inspect current swap output metadata to detect happywan fallback without reading stale versions."""
    models = []
    happywan_segments = []
    segments = job.get('segments') or []
    for seg in segments:
        if not isinstance(seg, dict):
            continue
        task = seg.get('task') if isinstance(seg.get('task'), dict) else {}
        candidates = (
            seg.get('video_model'), task.get('model'), task.get('fallback_model'),
            seg.get('fallback_model'), task.get('provider'), task.get('adapter_kind'),
        )
        for item in candidates[:4]:
            if isinstance(item, str) and item and item not in models:
                models.append(item)
        if any(_is_happywan_value(item) for item in candidates):
            index = seg.get('index')
            if isinstance(index, int) and index not in happywan_segments:
                happywan_segments.append(index)
    target_file = (
        segments[0].get('video_file')
        if len(segments) == 1 and isinstance(segments[0], dict)
        else job.get('final_file')
    )
    version_happywan = False
    if isinstance(target_file, str) and target_file:
        for collection in ('completed_videos', 'video_versions'):
            for entry in job.get(collection) or []:
                if not isinstance(entry, dict) or entry.get('file') != target_file:
                    continue
                model = entry.get('model')
                if isinstance(model, str) and model and model not in models:
                    models.append(model)
                if _is_happywan_value(model):
                    version_happywan = True
    if not models:
        for key in ('video_model', 'story_video_model'):
            value = job.get(key)
            if isinstance(value, str) and value and value not in models:
                models.append(value)
    happywan = bool(happywan_segments) or version_happywan or any(_is_happywan_value(m) for m in models)
    return {'models': models, 'happywan': happywan, 'happywan_segments': happywan_segments}


def swap_model_note(job):
    return '已自动切换 happywan 生成。' if swap_fallback_info(job)['happywan'] else ''


def replacements_inactive(api, job):
    mode, rules = job.get('text_replacements_mode'), job.get('text_replacements')
    if mode not in {'custom', 'defaults'} or not isinstance(rules, list):
        return False
    if mode == 'defaults' and api.settings().get('text_replacements') != rules:
        return False
    if not rules:
        return True
    detections = job.get('replacement_detections')
    if not isinstance(detections, list) or len(detections) != len(rules):
        return False
    if any(not isinstance(row, dict) or not isinstance(row.get('from'), str) or not row['from'].strip()
           for row in rules):
        return False
    if any(not isinstance(row, dict) or not isinstance(row.get('keyword'), str) or row.get('occurrences') != []
           for row in detections):
        return False
    keywords = {row['from'].strip().casefold() for row in rules}
    return len(keywords) == len(rules) and keywords == {row['keyword'].strip().casefold() for row in detections}


def keep_role_flags(cast):
    if any(type(person.get('keep_original', False)) is not bool for person in cast):
        raise ReplicaError('invalid_response', 'Task keep-original flags are invalid')
    return {person['source_id']: person.get('keep_original', False) for person in cast}


def select_swap_roles(api, job_id, replace_source_ids, checkpoint=None, *, check_only=False):
    """Save explicit keep flags using the authenticated workspace account."""
    api.require_browser_role_selection()
    requested = [identifier(sid) for sid in replace_source_ids]
    job, cast = characters(api, job_id)
    flags = keep_role_flags(cast)
    if (not requested or len(set(requested)) != len(requested) or not set(requested) < flags.keys()
            or (job.get('step_states') or {}).get('analysis') != 'done'):
        raise ReplicaError('swap_role_mismatch', 'Choose a proper subset of the currently analyzed roles')
    state, segments = swap_status(job)
    if state in {'error', 'running'} or not segments:
        raise ReplicaError('swap_not_ready', 'The selected video task must be idle and analyzed')
    changes = {sid: sid not in requested for sid in flags}
    revision = job.get('revision')
    if type(revision) is not int or revision < 0:
        raise ReplicaError('invalid_response', 'Task revision is missing or invalid')
    validate_workflow_body('PUT', '/api/jobs/' + job['id'], {
        'revision': revision, 'cast_members': [{'source_id': sid, 'keep_original': keep}
                                               for sid, keep in changes.items()],
    })
    result = {'operation': 'select_swap_roles', 'id': job['id'], 'replace_source_ids': sorted(requested),
              'keep_source_ids': sorted(sid for sid, keep in changes.items() if keep)}
    if check_only:
        return {**result, 'ok': True, 'check_only': True, 'saved': flags == changes}
    if checkpoint is None or checkpoint.account != api.account:
        raise ReplicaError('account_changed', 'Role selection requires the verified account checkpoint')
    prior = checkpoint.get('swap_selections', job['id'])
    if prior and prior['stage'] == 'intent':
        if prior['flags'] != changes or flags != changes or revision <= prior['revision']:
            raise ReplicaError('result_unknown', 'The original role settings require readback; no write was replayed')
        checkpoint.put('swap_selections', job['id'], {**prior, 'stage': 'confirmed', 'saved_revision': revision})
        return {**result, 'ok': True, 'saved': True, 'recovered_readonly': True}
    if flags == changes:
        return {**result, 'ok': True, 'saved': True, 'reused': True}
    if any(segment.get('video_file') for segment in segments) or job.get('final_file'):
        raise ReplicaError('swap_not_ready', 'Use an isolated analyzed task before changing the role selection')
    intent = {'stage': 'intent', 'revision': revision, 'flags': changes}
    checkpoint.put('swap_selections', job['id'], intent)
    try:
        receipt = api.save_swap_roles(job, changes)
    except ReplicaError as error:
        if error.status in {401, 403, 409, 422} or error.request_not_applied:
            checkpoint.put('swap_selections', job['id'], {**intent, 'stage': 'rejected', 'error': error.code})
        raise
    fresh, fresh_cast = characters(api, job['id'])
    if (receipt.get('id') != job['id'] or type(fresh.get('revision')) is not int
            or fresh['revision'] <= revision or keep_role_flags(fresh_cast) != changes):
        raise ReplicaError('result_unknown', 'Could not read back the requested role settings')
    checkpoint.put('swap_selections', job['id'], {**intent, 'stage': 'confirmed', 'saved_revision': fresh['revision']})
    return {**result, 'ok': True, 'saved': True, 'revision': fresh['revision']}


def swap_video(api, job_id, auth, checkpoint=None, *, check_only=False, force_new=False, replace_source_ids=None):
    job_id = identifier(job_id)
    result = {'operation': 'swap', 'id': job_id, 'submitted': False}
    expected = None
    if replace_source_ids is not None:
        expected = sorted(identifier(sid) for sid in replace_source_ids)
        if not expected or len(expected) != len(set(expected)):
            raise ReplicaError('invalid_input', 'Specify unique replacement role IDs')
    prior = checkpoint.get('video_swaps', job_id) if checkpoint else None
    if prior and not check_only and prior['stage'] != 'rejected':
        if prior['stage'] in {'intent', 'unknown'}:
            return {**result, 'ok': False, 'code': 'result_unknown',
                    'message': 'Original swap submission is unconfirmed. Read the task with status --wait-for swap.'}
        if prior.get('replace_source_ids') != expected:
            raise ReplicaError('checkpoint_conflict', 'The confirmed swap used different replacement roles')
        if not force_new:
            return {**result, 'ok': True, 'reused': True, 'receipt': prior['receipt']}

    job, cast = characters(api, job_id)
    state, segments = swap_status(job)
    if state in {'error', 'running'}:
        raise ReplicaError('swap_not_ready', 'Task is busy or needs review')
    if (job.get('step_states') or {}).get('analysis') != 'done' or not segments:
        raise ReplicaError('swap_not_ready', 'Finish analysis and prepare model-swap segments in Replica first')
    flags = keep_role_flags(cast)
    active = [person for person in cast if not flags[person['source_id']]]
    retained = sorted(sid for sid, keep in flags.items() if keep)
    if expected is not None:
        if expected != sorted(person['source_id'] for person in active):
            raise ReplicaError('swap_role_mismatch', 'Requested replacement roles differ from the saved task selection')
        group = {person['source_id'] for person in cast}
        present = set()
        for segment in job['segments']:
            ids = segment.get('character_ids')
            if not isinstance(ids, list) or any(not isinstance(sid, str) or sid not in group for sid in ids):
                raise ReplicaError('invalid_response', 'Segment roles must belong to the analyzed task')
            present.update(ids)
        if set(expected) - present:
            raise ReplicaError('swap_role_mismatch', 'Some requested roles were not found in the swap segments')
        result.update(replace_source_ids=expected, keep_source_ids=retained)
    elif retained:
        raise ReplicaError('swap_role_mismatch', 'Specify the expected replacement IDs for a task with original roles')
    if not active or any(person.get('portrait_ready') is not True or not person.get('portrait_file')
                         or person.get('portrait_current') is False for person in active):
        raise ReplicaError('swap_not_ready', 'Select a current reference image for each task character first')
    if any(segment.get('video_prompt_custom') for segment in job['segments']):
        raise ReplicaError('swap_not_ready', 'Review and reset custom video prompts in Replica before submitting')
    if not replacements_inactive(api, job):
        raise ReplicaError('swap_not_ready', 'Clear text and speech rules, or verify that analysis found no matches')
    revision = job.get('revision')
    if type(revision) is not int or revision < 0:
        raise ReplicaError('invalid_response', 'Task revision is missing or invalid')
    options = {**SWAP_OPTIONS, 'force_new': bool(force_new), 'revision': revision}
    result.update(options=options, segments=segments)
    if check_only:
        return {**result, 'ok': True, 'check_only': True, 'results_present': state == 'ready'}
    browser_selective = not api.device_auth
    if browser_selective:
        api.require_browser_role_selection()
        if (not retained or expected is None or force_new or any(segment.get('video_file') for segment in segments)
                or not api.confirm_paid):
            raise ReplicaError('unsupported_action', 'The workspace bridge only submits a first confirmed selective swap')
        selection = checkpoint.get('swap_selections', job_id)
        if selection and selection['stage'] == 'intent':
            raise ReplicaError('result_unknown', 'Read back the pending role selection before generating')
    elif auth.get('auth_mode') != 'device' or 'run' not in auth.get('scopes', []):
        raise ReplicaError('permission_denied', 'Video swap requires a device token with the run scope')

    intent = {'stage': 'intent', 'options': options,
              'portraits': {person['source_id']: person['portrait_file'] for person in active}}
    if expected is not None:
        intent.update(replace_source_ids=expected, keep_source_ids=retained)
    checkpoint.put('video_swaps', job_id, intent)
    try:
        receipt = api.swap_video(job, force_new=force_new, browser_roles=expected if browser_selective else None)
    except ReplicaError as error:
        stage = 'rejected' if error.request_not_applied or error.status in {401, 403} else 'unknown'
        checkpoint.put('video_swaps', job_id, {**intent, 'stage': stage, 'error': error.code})
        raise
    checkpoint.put('video_swaps', job_id, {**intent, 'stage': 'confirmed', 'receipt': receipt})
    return {**result, 'ok': True, 'submitted': True, 'receipt': receipt}
