"""Fixed Afizzy Logo, brand-name dubbing, and verified same-language CTA."""
from __future__ import annotations

import json
import math
import os
import random
import shutil
import subprocess
import time
from fractions import Fraction
from pathlib import Path
from urllib.parse import unquote, urlsplit

import requests

from ua_workflows.replica_cli import error_result, logo_many, selected_ids
from ua_workflows.replica_studio_api import (
    BASE_URL, FIXED_LOGO_ID, FIXED_LOGO_OPTIONS, TRANSLATION_LANGUAGES,
    ReplicaError, digest, identifier, logo_review_fields, step_state,
)
from ua_workflows.replica_translation import video_duration

SECTION = 'fixed_logo_workflows'
ENGLISH_CTAS = {'builtin_cta_cta', 'builtin_cta_cta2'}
MAX_ASSET_BYTES = 100 * 1024 * 1024
FINAL_NAME = 'fixed-logo-with-cta.mp4'
PARTIAL_NAME = '.fixed-logo-with-cta.part.mp4'
POLICY = 'fixed-logo-source-cta-v1'


def _source_language(job):
    language = (job.get('translation') or {}).get('source_language')
    if language not in TRANSLATION_LANGUAGES:
        raise ReplicaError('source_language_unknown', 'Run analysis and confirm the original speech language before choosing a CTA')
    return language


def _choose_cta(api, job, language):
    eligible = [a for a in api.request('GET', '/api/assembly-assets')
                if a.get('category') == 'cta' and a.get('scope') == 'default' and a.get('available') is True
                and isinstance(a.get('id'), str) and a['id']
                and type(a.get('size_bytes')) is int and 0 < a['size_bytes'] <= MAX_ASSET_BYTES]
    matching = [a for a in eligible if a.get('language') == language]
    if not matching and language == 'en':
        # The library exposes these two built-in English variants as original-language defaults.
        matching = [a for a in eligible if a.get('language') is None and a.get('builtin') is True
                    and a.get('id') in ENGLISH_CTAS]
    if not matching:
        raise ReplicaError('missing_cta', 'No verified CTA for the original speech language: ' + language)
    return random.Random(job['id']).choice(sorted(matching, key=lambda a: a['id']))


def _preflight(api, job):
    if job.get('source_kind') == 'playable' or not job.get('source_file'):
        raise ReplicaError('invalid_selection', 'Fixed Logo requires an original video')
    if step_state(job, 'analysis') != 'ready':
        raise ReplicaError('analysis_not_ready', 'Wait for the original video analysis to finish')
    logo = job.get('logo_replace_view') or {}
    if (logo.get('pending') or logo.get('result_file') or logo.get('runs')
            or logo.get('state') not in (None, 'none')):
        raise ReplicaError('needs_review', 'This task already has a Logo run; use the checkpoint that started it or select a fresh task')
    language = _source_language(job)
    cta = _choose_cta(api, job, language)
    if not any(a.get('id') == FIXED_LOGO_ID and a.get('kind') == 'logo' and a.get('available') is True
               for a in api.request('GET', '/api/brand-assets')):
        raise ReplicaError('missing_logo', 'The selected pink Afizzy Logo is unavailable to this account')
    return language, cta


def _fetch_asset(api, collection, asset_id, destination, *, size=None):
    endpoint = f'{BASE_URL}/api/{collection}/{identifier(asset_id)}'
    limit = size if size is not None else 10 * 1024 * 1024
    partial = destination.with_suffix('.part')
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        count = 0
        with api.session.get(endpoint, stream=True, timeout=(10, 90), allow_redirects=False) as response:
            if response.status_code != 200:
                raise api.response_error(response, media=True)
            with partial.open('wb') as stream:
                os.chmod(partial, 0o600)
                for block in response.iter_content(1024 * 1024):
                    count += len(block)
                    if count > limit:
                        raise ReplicaError('invalid_media', 'Asset exceeds its expected byte size')
                    stream.write(block)
        if not count or size is not None and count != size:
            raise ReplicaError('invalid_media', 'Incomplete Logo or CTA download')
        partial.replace(destination)
        return digest(destination)
    except requests.RequestException as error:
        raise ReplicaError('read_failed', 'Unable to download the original Logo or CTA asset') from error
    finally:
        partial.unlink(missing_ok=True)


def _probe(path):
    try:
        meta = json.loads(subprocess.check_output(['ffprobe', '-v', 'error', '-show_streams', '-of', 'json', str(path)], timeout=30))
        video = next(v for v in meta['streams'] if v['codec_type'] == 'video')
        return video, any(v['codec_type'] == 'audio' for v in meta['streams'])
    except (OSError, ValueError, KeyError, StopIteration, subprocess.SubprocessError) as error:
        raise ReplicaError('invalid_media', 'Logo or video stream could not be read by ffprobe') from error


def _decode(path):
    try:
        subprocess.run(['ffmpeg', '-v', 'error', '-xerror', '-i', str(path), '-map', '0:v:0',
                        '-map', '0:a:0?', '-f', 'null', '-'], check=True, timeout=360)
    except (OSError, subprocess.SubprocessError) as error:
        raise ReplicaError('invalid_media', 'FFmpeg could not fully decode the video and audio') from error


def _compose(story, cta, logo, destination, *, add_corner):
    video, story_audio = _probe(story)
    _, cta_audio = _probe(cta)
    story_seconds, cta_seconds = video_duration(story), video_duration(cta)
    width, height = video['width'], video['height']
    sar = video.get('sample_aspect_ratio')
    if sar not in (None, 'N/A', '0:1'):
        width = round(width * Fraction(sar.replace(':', '/')))
    if any(abs(item.get('rotation', 0)) % 180 == 90 for item in video.get('side_data_list', [])):
        width, height = height, width
    width, height = (n + n % 2 for n in (width, height))
    rate = Fraction(video['avg_frame_rate'])
    if not 0 < rate <= 240 or min(width, height) < 2:
        raise ReplicaError('invalid_media', 'Unsupported video frame rate or dimensions')
    sizing = (f'scale={width}:{height}:force_original_aspect_ratio=decrease:force_divisible_by=2,'
              f'pad={width}:{height}:(ow-iw)/2:(oh-ih)/2,setsar=1,fps={rate},format=yuv420p,setpts=PTS-STARTPTS')
    args = ['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-y', '-i', str(story), '-i', str(cta)]
    graph = [f'[0:v]{sizing}' + ('[base]' if add_corner else '[v0]'), f'[1:v]{sizing}[v1]']
    if add_corner:
        args += ['-i', str(logo)]
        graph += [f'[2:v]scale={max(2, round(width * .11))}:-1,format=rgba[mark]',
                  f'[base][mark]overlay={round(width * .03)}:{round(height * .03)}[v0]']
    for i, (has_audio, duration) in enumerate(((story_audio, story_seconds), (cta_audio, cta_seconds))):
        audio = f'[{i}:a]aresample=48000,aformat=channel_layouts=stereo,apad' if has_audio else 'anullsrc=r=48000:cl=stereo'
        graph.append(f'{audio},atrim=duration={duration},asetpts=PTS-STARTPTS[a{i}]')
    graph.append('[v0][a0][v1][a1]concat=n=2:v=1:a=1[v][a]')
    partial = destination.with_name(PARTIAL_NAME)
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        subprocess.run([*args, '-filter_complex_threads', '1', '-filter_complex', ';'.join(graph),
                        '-map', '[v]', '-map', '[a]', '-c:v', 'libx264', '-crf', '19', '-preset', 'medium',
                        '-c:a', 'aac', '-b:a', '192k', '-movflags', '+faststart', str(partial)], check=True, timeout=600)
        _decode(partial)
        duration = video_duration(partial)
        if abs(duration - story_seconds - cta_seconds) > 2 / float(rate) + .025:
            raise ReplicaError('invalid_media', 'Final duration does not match the verified story plus one CTA')
        os.chmod(partial, 0o600)
        return {'path': str(destination), 'sha256': digest(partial), 'size': partial.stat().st_size,
                'duration_s': duration, 'corner_logo_added': add_corner, 'full_decode_passed': True}
    except (subprocess.SubprocessError, StopIteration, KeyError, ValueError, ZeroDivisionError) as error:
        partial.unlink(missing_ok=True)
        raise ReplicaError('invalid_media', 'Unable to verify the composed video and audio') from error
    except (ReplicaError, OSError):
        partial.unlink(missing_ok=True)
        raise


def _checked_story(api, job, work):
    view = job.get('logo_replace_view') or {}
    report = view.get('report') or {}
    trim = report.get('trim') or {}
    settings = view.get('settings') or {}
    story_duration = trim.get('duration_s')
    source_duration = trim.get('source_duration_s')
    if (not all(settings.get(k) == FIXED_LOGO_OPTIONS[k] for k in
            ('logo_mode', 'logo_id', 'remove_cta', 'remove_gameplay', 'remove_watermarks', 'rename_voice', 'replace_name'))
            or (report.get('finish') or {}).get('cta_id') or trim.get('applied') is not True
            or 'cta' not in (trim.get('removed_kinds') or []) or 'gameplay' in (trim.get('removed_kinds') or [])
            or not all(type(x) in (int, float) and math.isfinite(x) and x > 0 for x in (story_duration, source_duration))
            or story_duration >= source_duration):
        raise ReplicaError('needs_review', 'Replica did not confirm the fixed options and removal of the original CTA; no CTA was appended')
    applied = report.get('logo_applied')
    if applied is not True and (applied is not False or report.get('logos') != 0 or report.get('residual_frames')):
        raise ReplicaError('needs_review', 'Logo placement is uncertain; verify the result before adding a corner Logo')
    result_file = view.get('result_file')
    prefix = '/api/jobs/' + job['id'] + '/files/'
    plan = api.download_plan([job['id']], step='logo', languages=['source'])
    matching = [entry for project in plan.get('projects', []) for entry in project.get('files', [])
                if result_file and unquote(urlsplit(entry.get('url') or '').path) == prefix + result_file]
    if len(matching) != 1:
        raise ReplicaError('invalid_media', 'The download plan does not confirm the trimmed Logo result')
    story = work / 'story.mp4'
    receipt = api.download(job['id'], matching[0], story)
    _decode(story)
    if abs(video_duration(story) - story_duration) > .1:
        raise ReplicaError('needs_review', 'Downloaded video duration does not match the trim report; no CTA was appended')
    return story, not applied, {'result_file': result_file, 'sha256': receipt['sha256']}


def prepare_fixed_logo(api, job, checkpoint, output):
    jid = job['id']
    destination = output / jid / FINAL_NAME
    work = checkpoint.path.with_name(checkpoint.path.name + '.fixed-logo') / jid
    cta_path, logo_path = work / 'cta.mp4', work / 'logo.png'
    saved = checkpoint.get(SECTION, jid)
    if not saved:
        if checkpoint.get('logos', jid) or destination.exists():
            raise ReplicaError('needs_review', 'This task already has a prior Logo or output; continue with its original workflow')
        language, cta = _preflight(api, job)
        cta_sha = _fetch_asset(api, 'assembly-assets', cta['id'], cta_path, size=cta['size_bytes'])
        logo_sha = _fetch_asset(api, 'brand-assets', FIXED_LOGO_ID, logo_path)
        _decode(cta_path)
        _probe(logo_path)
        saved = {'language': language, 'cta_id': cta['id'], 'cta_sha256': cta_sha,
                 'logo_sha256': logo_sha, 'path': str(destination), 'source_file': job['source_file'],
                 'source_revision': job['revision']}
        checkpoint.put(SECTION, jid, saved)
    if saved['path'] != str(destination):
        raise ReplicaError('checkpoint_conflict', 'Resume with the original output directory')
    if not saved.get('output') and not all(path.is_file() and digest(path) == saved[key]
               for path, key in ((cta_path, 'cta_sha256'), (logo_path, 'logo_sha256'))):
        raise ReplicaError('invalid_media', 'The frozen Logo or CTA file changed')
    return saved


def fixed_submission_options(api, job, checkpoint, output):
    saved = prepare_fixed_logo(api, job, checkpoint, output)
    if (job['source_file'] != saved['source_file'] or job['revision'] != saved['source_revision']
            or _source_language(job) != saved['language']):
        raise ReplicaError('needs_review', 'The original job changed before the fixed Logo request')
    return saved['source_revision']


def finish_fixed_logo(api, job, checkpoint, output):
    jid = job['id']
    prior = checkpoint.get('logos', jid)
    if not prior or prior.get('options') != FIXED_LOGO_OPTIONS:
        raise ReplicaError('needs_review', 'The saved Logo request used different parameters')
    saved = prepare_fixed_logo(api, job, checkpoint, output)
    destination = Path(saved['path'])
    if saved.get('output'):
        result = saved['output']
        partial = destination.with_name(PARTIAL_NAME)
        candidate = destination if destination.exists() else partial
        if not candidate.is_file() or digest(candidate) != result['sha256']:
            raise ReplicaError('invalid_media', 'The previously verified fixed Logo result changed')
        if candidate == partial:
            partial.replace(destination)
        return {'id': jid, 'ok': True, **result, 'reused': True}
    step = step_state(job, 'logo')
    if prior['stage'] not in {'logo_accepted', 'logo_intent', 'logo_unknown'} or step in {'error', 'review'}:
        raise ReplicaError('needs_review', job.get('error') or job.get('message') or 'Fixed Logo did not finish')
    if step != 'ready':
        if prior['stage'] != 'logo_accepted' and step != 'running':
            raise ReplicaError('result_unknown', 'Original Logo request has no confirmed receipt; it was not repeated')
        return None
    if (job.get('last_action') != 'logo_replace' or job.get('revision', 0) <= prior['revision']
            or _source_language(job) != saved['language']):
        raise ReplicaError('needs_review', 'The Logo result or original speech language changed')
    if destination.exists():
        raise ReplicaError('invalid_media', 'Fixed Logo output already exists without a receipt')
    work = checkpoint.path.with_name(checkpoint.path.name + '.fixed-logo') / jid
    story, add_corner, logo_input = _checked_story(api, job, work)
    result = _compose(story, work / 'cta.mp4', work / 'logo.png', destination, add_corner=add_corner)
    result.update(language=saved['language'], cta_id=saved['cta_id'], logo_input=logo_input, **logo_review_fields(job))
    checkpoint.put(SECTION, jid, {**saved, 'output': result})
    destination.with_name(PARTIAL_NAME).replace(destination)
    return {'id': jid, 'ok': True, **result}


def _advance(api, job, checkpoint, output, *, allow_submit):
    jid = job['id']
    if checkpoint.get('logos', jid):
        return finish_fixed_logo(api, job, checkpoint, output)
    if not allow_submit:
        return {'id': jid, 'ok': False, 'code': 'not_submitted', 'message': 'A previous paid request needs review'}
    revision = fixed_submission_options(api, job, checkpoint, output)
    submitted = logo_many(api, [jid], checkpoint, options=FIXED_LOGO_OPTIONS, expected_revision=revision)['results'][0]
    return None if submitted['ok'] else submitted


def require_fixed_logo_tools():
    if not all(shutil.which(tool) for tool in ('ffmpeg', 'ffprobe')):
        raise ReplicaError('dependency_missing', 'ffmpeg and ffprobe are required to assemble and verify the CTA')


def run_fixed_logos(api, ids, *, output, checkpoint=None, timeout=3600, interval=10):
    ids = selected_ids(ids)
    if not (math.isfinite(timeout) and math.isfinite(interval) and timeout > 0 and interval >= 1):
        raise ReplicaError('invalid_input', 'Specify a positive timeout and polling interval of at least one second')
    require_fixed_logo_tools()
    if not api.device_auth:
        raise ReplicaError('unsupported_action', 'Fixed Logo with CTA requires the device-authorized CLI')
    output = Path(output).expanduser().resolve()
    pending, results = dict.fromkeys(ids), {}
    allow_submit = True
    deadline = time.monotonic() + timeout
    while pending:
        for jid in list(pending):
            try:
                job = api.job(jid)
                if job.get('id') != jid:
                    raise ReplicaError('invalid_selection', 'Fixed Logo task identity changed')
                if checkpoint is None:
                    language, cta = _preflight(api, job)
                    result = {'id': jid, 'ok': True, 'language': language, 'cta_id': cta['id'], 'options': dict(FIXED_LOGO_OPTIONS)}
                else:
                    result = _advance(api, job, checkpoint, output, allow_submit=allow_submit)
                if result is None:
                    continue
            except (ReplicaError, OSError, subprocess.SubprocessError, StopIteration, ValueError) as error:
                result = {'id': jid, **error_result(error)}
            if result.get('code') in {'result_unknown', 'logo_unknown', 'logo_intent', 'authentication_required',
                                      'account_changed', 'permission_denied', 'local_io_failed'}:
                allow_submit = False
            results[jid] = result
            pending.pop(jid)
        remaining = deadline - time.monotonic()
        if not pending or remaining <= 0:
            break
        time.sleep(min(interval, remaining))
    return {'operation': 'fixed_logo_cta', 'results': [results[jid] for jid in ids if jid in results], 'pending': list(pending)}
