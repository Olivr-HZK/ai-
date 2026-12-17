"""Recover a confirmed audio-rejected single-person swap on the same demand row."""
from __future__ import annotations

import argparse
from contextlib import ExitStack
from fractions import Fraction
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.replica_pool_run import (  # noqa: E402
    ENV, Feishu, Runner, acquire, group_lock_path, input_signature, pool_rows, record_lock_path, text,
    unresolved_row_receipts,
)
from ua_workflows.replica_audio import _one, _streams, _timing, verified_audio_cache  # noqa: E402
from ua_workflows.replica_cli import Checkpoint, upload_many  # noqa: E402
from ua_workflows.replica_error_messages import is_audio_copyright_rejection  # noqa: E402
from ua_workflows.replica_pool_selective import wait_for_job  # noqa: E402
from ua_workflows.replica_pool_state import sha256_file  # noqa: E402
from ua_workflows.replica_role_selection import ROLE_SELECTION_FIELD  # noqa: E402
from ua_workflows.replica_studio_api import ReplicaAPI, ReplicaError, identifier, save_private  # noqa: E402


PAUSED = True
PAUSED_MESSAGE = (
    '手动去配乐重跑脚本已暂停：Replica 现支持默认换人音频拒绝后自动切换 happywan 生成，'
    '请直接走正常换人监听流程；如确需处理历史单条，请显式传入 --allow-paused。'
)


def read(path):
    return json.loads(path.read_text())


def verified_binding(root, entry, source_sha, *, check_only=False):
    manifest = verified_audio_cache(entry)
    if (manifest['master_sha256'] != source_sha or manifest['prepared_sha256'] == source_sha
            or not manifest['speech_verified']
            or manifest['validation']['audio_preflight'] != 'dialogue_only'
            or manifest['policy'].get('parameters', {}).get('skip_upload_dialogue_check')):
        raise ValueError('去配乐素材未通过本行原片及口播核验')
    digest = manifest['manifest_sha256']
    destination = root / 'audio-cache' / source_sha / digest
    if not destination.exists() and check_only:
        destination = entry
    elif not destination.exists():
        destination.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(prefix='.audio-retry-', dir=destination.parent) as temporary:
            candidate = Path(temporary) / 'audio'
            shutil.copytree(entry, candidate)
            if verified_audio_cache(candidate) != manifest:
                raise ValueError('复制后音轨证明不一致')
            candidate.replace(destination)
    if verified_audio_cache(destination) != manifest:
        raise ValueError('本地音轨与已核验的音频回执不匹配')
    return {'path': str(destination / 'swap_input.mp4'), 'master_sha256': source_sha,
            'sha256': manifest['prepared_sha256']}


def find_rejection(runner, rid, preferred):
    prefix = rid[-8:]
    for path in sorted((runner.dir / 'ck').glob(prefix + '*.json')):
        if '-bgm-retry-' in path.stem:
            continue
        checkpoint = Checkpoint(path, runner.auth['account_id'])
        for job, prior in checkpoint.data.get('video_swaps', {}).items():
            if (not preferred or job == preferred) and prior.get('stage') == 'confirmed':
                yield checkpoint, job, prior


def wait_for_analysis(runner, job):
    deadline = time.monotonic() + 1500
    while time.monotonic() < deadline:
        try:
            return wait_for_job(runner.api, job, runner.check_claim,
                                lambda item: (item.get('step_states') or {}).get('analysis') == 'done',
                                '去配乐任务仍在分析', deadline - time.monotonic())
        except ReplicaError as error:
            if error.code not in {'read_failed', 'temporarily_rejected', 'rate_limited'} and (
                    not error.status or error.status < 500):
                raise
            time.sleep(min(max(8, error.retry_after or 0), max(0, deadline - time.monotonic())))
    raise ReplicaError('read_failed', '去配乐任务分析尚未确认，保留原任务继续查询')


def align_story_for_music(story, story_end, output):
    streams = _streams(story)
    video = _one(streams, 'video')
    video_duration, video_start = _timing(video)
    audio_duration, audio_start = _timing(_one(streams, 'audio'))
    rate = Fraction(video['avg_frame_rate'])
    errors = abs(video_duration - story_end), abs(audio_duration - video_duration)
    if (not 0 < rate <= 240 or max(abs(video_start), abs(audio_start)) > 0.05
            or max(errors) > max(0.05, float(4 / rate))):
        raise ValueError('换人片段与原视频时间轴相差超过四帧，需核对后再补回配乐')
    if max(errors) <= 0.05:
        return story
    frames = round(story_end * rate)
    pad = max(0, story_end - video_duration) + float(1 / rate)
    target_duration = float(frames / rate)
    # Keep the original voice packets when only the picture needs aligning.
    if abs(audio_duration - target_duration) <= 0.045 and abs(audio_start) <= 0.01:
        audio_options = ['-c:a', 'copy']
    else:
        audio_options = ['-af', f'aresample=48000,apad,atrim=duration={story_end:.9f},asetpts=PTS-STARTPTS',
                         '-c:a', 'aac', '-b:a', '192k']
    subprocess.run(['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-i', str(story),
                    '-map', '0:v:0', '-map', '0:a:0',
                    '-vf', f'fps={rate},tpad=stop_mode=clone:stop_duration={pad:.9f},trim=end_frame={frames},setpts=PTS-STARTPTS',
                    '-c:v', 'libx264', '-pix_fmt', 'yuv420p', *audio_options,
                    str(output)], check=True, env=ENV)
    return output


def run(runner, rid, audio_entry, *, check_only=False, analyze_only=False, allow_paused=False):
    if PAUSED and not allow_paused:
        raise RuntimeError(PAUSED_MESSAGE)
    root = runner.dir
    claim = read(root / 'scheduler' / 'records' / f'{rid}.json')
    sha = claim['video_key']
    with ExitStack() as locks:
        for lock in (record_lock_path(root, rid), group_lock_path(root, sha)):
            fd = acquire(lock)
            if fd is None:
                raise ValueError('本行或同一原视频仍在正式队列执行')
            locks.callback(os.close, fd)
        row = next(row for row in pool_rows(runner) if row['record_id'] == rid)
        fields = row['fields']
        sources, refs = fields.get('原视频') or [], fields.get('人物参考图') or []
        if (text(fields.get('需求类型')) != '替换人物' or text(fields.get('需求状态')) != '已验收'
                or text(fields.get('复刻状态')) != '失败' or fields.get('复刻结果')
                or not is_audio_copyright_rejection(text(fields.get('执行说明')))
                or len(sources) != 1 or len(refs) != 1 or fields.get(ROLE_SELECTION_FIELD) not in (None, [], ['C1'])
                or claim['phase'] != 'settled' or claim['signature'] != input_signature(row)):
            raise ValueError('本行不是等待恢复的单人音频版权拒绝任务')
        source = runner.source_path(sources[0])
        if Path(claim.get('source_path', '')) != source or sha256_file(source) != sha:
            raise ValueError('飞书当前原视频与原领取记录不一致')

        original_binding = text(fields.get('Replica任务ID'))
        [(old_checkpoint, old_job, original)] = list(find_rejection(runner, rid, original_binding))
        old_state = runner.api.job(old_job)
        if (old_state.get('status') not in {'error', 'interrupted'} or old_state.get('last_action') != 'videos'
                or not is_audio_copyright_rejection(old_state)
                or old_state.get('final_file') or any(x.get('video_file') for x in old_state.get('segments') or [])):
            raise ValueError('旧 Replica 任务没有可核验的音频版权拒绝或已有成品')
        old_cast = runner.ordered_cast(old_state.get('cast_members'))
        if len(old_cast) != 1 or old_cast[0]['source_id'] != 'C1':
            raise ValueError('无法沿用原任务的单人角色绑定')
        tag = f'{rid[-8:]}-bgm-retry-{identifier(old_job)}'
        checkpoint_path = root / 'ck' / f'{tag}.json'
        if unresolved_row_receipts(root, rid, ignore_checkpoint=checkpoint_path, ignore_delivery_tag=tag):
            raise ValueError('本行其他生成或交付回执待核对')
        checkpoint = Checkpoint(checkpoint_path, runner.auth['account_id'])
        runner.active_record = rid
        runner.expected_signature = input_signature(row)
        runner.expected_status = '失败'
        runner.claim_portraits = refs
        runner.adopted_job_id = original_binding or None
        attachment = refs[0]
        ref_key = hashlib.sha256(attachment['file_token'].encode()).hexdigest()[:16]
        ref = runner.download(attachment, root / 'portraits' / ref_key / Path(attachment['name']).name)
        [prepared_ref], _ = runner.preflight_portraits([ref])
        runner.check_recovery(old_job, old_state, {'C1': prepared_ref}, original, old_checkpoint)
        audio = verified_binding(root, audio_entry, sha, check_only=check_only)
        if check_only:
            print(rid, 'source, failed generation, C1 reference and speech verified', flush=True)
            return
        digest = sha256_file(prepared_ref)
        journal = root / 'operator-bgm-retries' / f'{rid}-{identifier(old_job)}.json'
        plan = {'record_id': rid, 'old_job': old_job, 'old_binding': original_binding,
                'signature': runner.expected_signature, 'audio': audio, 'reference_sha256': digest}
        if journal.exists() and read(journal)['plan'] != plan:
            raise ValueError('已开始本行的音频恢复，本次原片或参考图与原计划不一致')
        save_private(journal, {'plan': plan, 'phase': 'upload'})

        isolated = journal.with_suffix('') / 'swap_input.mp4'
        if not isolated.exists():
            isolated.parent.mkdir(parents=True, exist_ok=True)
            temporary = isolated.with_suffix('.part')
            shutil.copyfile(audio['path'], temporary)
            temporary.replace(isolated)
        if sha256_file(isolated) != audio['sha256']:
            raise ValueError('隔离后的去配乐视频校验失败')
        runner.check_claim()
        receipt = upload_many(lambda: runner.api, [str(isolated)], checkpoint)['results'][0]
        if not receipt.get('ok'):
            raise ReplicaError(receipt['code'], '新任务上传回执待核对')
        [job] = receipt['ids']
        if job == old_job:
            raise ValueError('去配乐上传仍返回旧 Replica 任务')
        save_private(journal, {'plan': plan, 'phase': 'analysis', 'job': job})
        print(rid, 'replacement upload confirmed', job, flush=True)

        prior = checkpoint.get('video_swaps', job)
        if not prior:
            state = wait_for_analysis(runner, job)
            cast = runner.ordered_cast(state.get('cast_members'))
            if len(cast) != 1 or any(cast[0].get(k) != old_cast[0].get(k) for k in ('source_id', 'source_gender')):
                raise ValueError('去配乐版分析的人物无法与原任务对应')
            if analyze_only:
                save_private(journal, {'plan': plan, 'phase': 'analysis_complete', 'job': job})
                print(rid, 'replacement analysis confirmed', job, flush=True)
                return
            runner.cli('portrait', job, str(prepared_ref), '--source-id', 'C1', '--replace', checkpoint=checkpoint_path)
            checkpoint = Checkpoint(checkpoint_path, runner.auth['account_id'])
            checkpoint.put('portrait_roles', job, ['C1'])
            runner.cli('swap', job, '--yes', checkpoint=checkpoint_path)
        else:
            runner.check_recovery(job, runner.api.job(job), {'C1': prepared_ref}, prior, checkpoint)
            if analyze_only:
                return
        save_private(journal, {'plan': plan, 'phase': 'generate', 'job': job})
        print(rid, 'replacement generation submitted', job, flush=True)
        runner.wait_swap(job, tag)

        def assemble(_job, story, story_end, _language):
            end = float(story_end)
            with TemporaryDirectory(prefix=f'{tag}-audio-', dir=story.parent) as scratch:
                directory = Path(scratch)
                aligned = align_story_for_music(story, end, directory / 'aligned.mp4')
                mixed = runner.restore_swap_music(aligned, end, audio, directory / 'mixed.mp4')
                return runner.assemble(mixed, source, tag, second_start=end)

        ports_sig = hashlib.sha256(sha256_file(ref).encode()).hexdigest()[:16]
        _, _, _, _, final = runner.collect_swap(
            job, tag, assemble, {}, tag, ports_sig, restore_prepared_audio=True)
        runner.save_result(tag, sha[:16], ports_sig, job, [final])
        runner.deliver_swap(rid, [final], [f"{text(fields.get('需求名称'))}.mp4"], '换人成品已交付。',
                            binding_job_id=job)
        save_private(journal, {'plan': plan, 'phase': 'delivered', 'job': job, 'final_sha256': sha256_file(final)})
        print(rid, 'original row delivered', job, flush=True)


def main():
    os.environ['PATH'] = ENV['PATH']
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('record_id', type=identifier)
    parser.add_argument('verified_audio_entry', type=Path)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--check-only', action='store_true')
    modes.add_argument('--analyze-only', action='store_true')
    parser.add_argument('--allow-paused', action='store_true', help='仅在明确排查历史单条时覆盖暂停门禁')
    args = parser.parse_args()
    if PAUSED and not args.allow_paused:
        raise SystemExit(PAUSED_MESSAGE)
    root = Path('data/replica-pool-run').resolve()
    account = read(root / 'scheduler' / 'account.json')['account_id']
    api = ReplicaAPI.configured(auth_mode='device', expected_account=account, confirm_paid=True)
    runner = Runner(root, Feishu(), api, api.authenticate(), False, auth_mode='device', selective=True)
    run(runner, args.record_id, args.verified_audio_entry.resolve(),
        check_only=args.check_only, analyze_only=args.analyze_only, allow_paused=args.allow_paused)


if __name__ == '__main__':
    main()
