"""Run the pool audio preparation and delivery steps using only local files."""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ua_workflows.replica_audio_local import AudioReviewRequired, prepare_local_audio  # noqa: E402
from ua_workflows.replica_audio import restore_bgm, verified_audio_cache  # noqa: E402
from ua_workflows.replica_audio_review import repair_audio  # noqa: E402
from ua_workflows.replica_pool_state import require_sha256, sha256_file  # noqa: E402


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    prepare = commands.add_parser('prepare', help='Prepare a speech-only video and its audio manifest')
    prepare.add_argument('--source', required=True, type=Path)
    prepare.add_argument('--master', type=Path)
    prepare.add_argument('--cache-dir', required=True, type=Path)
    prepare.add_argument('--whisper-model', required=True, type=Path)
    prepare.add_argument('--language', help='Detect speech language automatically when omitted')
    prepare.add_argument('--auto', action='store_true', help='Preserve the original if accompaniment is not detected')
    vocals = prepare.add_mutually_exclusive_group(required=True)
    vocals.add_argument('--demucs-checkpoint', type=Path)
    vocals.add_argument('--reviewed-vocals', type=Path)
    repair = commands.add_parser('repair', help='Try bounded revisions of flagged speech windows')
    repair.add_argument('--source', required=True, type=Path)
    repair.add_argument('--work-dir', required=True, type=Path)
    repair.add_argument('--whisper-model', required=True, type=Path)
    repair.add_argument('--demucs-checkpoint', required=True, type=Path)
    repair.add_argument('--code', required=True, choices=('dialogue_changed', 'unexpected_vocals'))
    repair.add_argument('--windows-seconds', required=True, type=json.loads)
    mix = commands.add_parser('mix', help='Add the verified source background to a completed video')
    mix.add_argument('--audio-cache-entry', required=True, type=Path)
    mix.add_argument('--audio-manifest-sha256', required=True, help='Audio identity from the confirmed request')
    mix.add_argument('--video', required=True, type=Path)
    mix.add_argument('--video-sha256', required=True, help='Video identity from the verified generation receipt')
    mix.add_argument('--story-end', required=True, type=float, help='Original story cut in seconds')
    mix.add_argument('--gain', required=True, type=float, help='Linear background gain')
    mix.add_argument('--rights-decision', required=True,
                     choices=('verified_original_bgm', 'verified_replacement_bgm'))
    mix.add_argument('--replacement-bgm', type=Path, help='Approved standalone replacement track')
    mix.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    try:
        if args.command == 'prepare':
            result = prepare_local_audio(args.source, args.master or args.source, args.cache_dir,
                                         whisper=args.whisper_model, language=args.language,
                                         checkpoint=args.demucs_checkpoint, reviewed_vocals=args.reviewed_vocals,
                                         detect_music=args.auto)
        elif args.command == 'repair':
            windows = args.windows_seconds
            if (not isinstance(windows, list) or len(windows) > 8
                    or (not windows and args.code != 'dialogue_changed')
                    or any(not isinstance(w, list) or len(w) != 2
                           or not all(type(t) in (float, int) and math.isfinite(t) for t in w)
                           or not 0 <= w[0] < w[1] for w in windows)):
                raise ValueError('Audio review requires bounded, valid time windows')
            result = repair_audio(args.source, args.work_dir, whisper=args.whisper_model,
                                  model=args.demucs_checkpoint, code=args.code, windows=windows)
        else:
            manifest = verified_audio_cache(args.audio_cache_entry)
            video_sha = require_sha256(args.video_sha256)
            if (manifest['manifest_sha256'] != require_sha256(args.audio_manifest_sha256)
                    or sha256_file(args.video) != video_sha):
                raise ValueError('Audio manifest or video does not match the frozen request')
            if args.rights_decision == 'verified_replacement_bgm':
                if args.replacement_bgm is None:
                    raise ValueError('Provide the approved standalone replacement track')
                background = args.replacement_bgm
            else:
                if args.replacement_bgm is not None:
                    raise ValueError('Use verified_replacement_bgm for a standalone replacement track')
                checks = manifest.get('validation', {})
                if checks.get('background_dialogue_detected') is not False:
                    raise AudioReviewRequired('dialogue_in_background',
                                              '原背景轨有残留对白或尚未校验。请选用已确认的干净配乐，或交付无配乐版。',
                                              windows=checks.get('background_review_windows_seconds', []))
                background = args.audio_cache_entry / 'bgm.wav'
            mixed = restore_bgm(args.video, background, args.output,
                                source_start=0, source_end=manifest['timeline']['duration'],
                                source_mix_end=args.story_end, rights_decision=args.rights_decision, gain=args.gain)
            result = {'status': 'ready', 'path': str(mixed.resolve()), 'sha256': sha256_file(mixed),
                      'audio_manifest_sha256': manifest['manifest_sha256'],
                      'input_video_sha256': video_sha,
                      'background_sha256': sha256_file(background),
                      'rights_decision': args.rights_decision, 'story_end': args.story_end, 'gain': args.gain}
    except AudioReviewRequired as error:
        print(json.dumps({'status': 'needs_audio_review', 'code': error.code,
                          'message': str(error), 'windows_seconds': error.windows}, ensure_ascii=False))
        return 2
    except (OSError, ImportError, ValueError, RuntimeError, subprocess.CalledProcessError) as error:
        print(json.dumps({'status': 'error', 'message': str(error)}, ensure_ascii=False), file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    sys.exit(main())
