"""Local V2 audio operations on already separated, time-aligned material."""
from __future__ import annotations

from array import array
from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
from fractions import Fraction
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import NamedTemporaryFile, TemporaryDirectory
import wave

from ua_workflows.replica_pool_state import digest, sha256_file
from ua_workflows.replica_studio_api import save_private


@dataclass(frozen=True)
class AudioInfo:
    duration: float
    start: float
    sample_rate: int
    channels: int


def _run(command):
    return subprocess.check_output(command, stderr=subprocess.PIPE, text=True)


def _streams(path):
    return json.loads(_run(['ffprobe', '-v', 'error', '-show_streams', '-of', 'json', str(Path(path).resolve())]))['streams']


def _one(streams, kind):
    matches = [stream for stream in streams if stream.get('codec_type') == kind]
    if len(matches) != 1:
        raise ValueError(f'Expected one {kind} track')
    return matches[0]


def _timing(stream):
    try:
        duration = float(stream['duration'])
        start = float(stream.get('start_time', 0))
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError('Missing media track timing') from exc
    if not math.isfinite(duration) or duration <= 0 or not math.isfinite(start):
        raise ValueError('Invalid media track timing')
    return duration, start


def inspect_audio(path):
    audio = _one(_streams(path), 'audio')
    duration, start = _timing(audio)
    rate, channels = int(audio['sample_rate']), int(audio['channels'])
    if rate <= 0 or channels <= 0:
        raise ValueError('Invalid audio track format')
    return AudioInfo(duration, start, rate, channels)


def _video_hash(path):
    return _run(['ffmpeg', '-nostdin', '-v', 'error', '-i', str(Path(path).resolve()), '-map', '0:v:0',
                 '-c', 'copy', '-f', 'streamhash', '-hash', 'sha256', '-']).strip()


def _video_packet_times(path):
    packets = json.loads(_run(['ffprobe', '-v', 'error', '-select_streams', 'v:0', '-show_packets',
                               '-show_entries', 'packet=pts_time,dts_time,duration_time',
                               '-of', 'json', str(Path(path).resolve())]))['packets']
    if not packets:
        raise ValueError('Video packet timing is missing')
    return packets


def _aligned(current, expected, tolerance):
    if (not all(math.isfinite(value) for value in (current, expected, tolerance))
            or tolerance <= 0 or abs(current - expected) > tolerance):
        raise ValueError('Audio and video timelines do not align')


@contextmanager
def _output_file(path):
    destination = Path(path)
    if destination.exists():
        raise FileExistsError(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(suffix='.mp4', dir=destination.parent, delete=False) as file:
        temporary = Path(file.name).resolve()
    try:
        yield temporary
        os.link(temporary, destination)
    finally:
        temporary.unlink(missing_ok=True)


@contextmanager
def _verified_output(path, picture, *, tolerance):
    with _output_file(path) as temporary:
        yield temporary
        original = _one(_streams(picture), 'video')
        actual = _one(_streams(temporary), 'video')
        for present, expected in zip(_timing(actual), _timing(original)):
            _aligned(present, expected, tolerance)
        for key in ('width', 'height', 'nb_frames', 'avg_frame_rate'):
            if actual.get(key) != original.get(key):
                raise ValueError('The video stream changed during audio processing')
        if (actual.get('side_data_list') != original.get('side_data_list')
                or _video_hash(picture) != _video_hash(temporary)
                or _video_packet_times(picture) != _video_packet_times(temporary)):
            raise ValueError('The video packets, timestamps or orientation changed during audio processing')
        sound = inspect_audio(temporary)
        _aligned(sound.duration, _timing(actual)[0], tolerance)
        _aligned(sound.start, _timing(actual)[1], tolerance)
        _run(['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-i', str(temporary), '-f', 'null', '-'])


def prepare_swap_input(master, vocals, output, *, tolerance=0.05):
    """Mux an already separated vocal track onto the original video packets."""
    video = _one(_streams(master), 'video')
    master_audio = inspect_audio(master)
    voice = inspect_audio(vocals)
    duration, start = _timing(video)
    _aligned(master_audio.duration, duration, tolerance)
    _aligned(master_audio.start, start, tolerance)
    _aligned(voice.duration, duration, tolerance)
    _aligned(voice.start, 0, tolerance)
    _aligned(start, 0, tolerance)
    with _verified_output(output, master, tolerance=tolerance) as target:
        _run(['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-y', '-i', str(Path(master).resolve()),
              '-i', str(Path(vocals).resolve()), '-map', '0:v:0', '-map', '1:a:0', '-c:v', 'copy',
              '-c:a', 'aac', '-movflags', '+faststart', str(target)])
    return Path(output)


_FILES = ('original_audio.wav', 'vocals.wav', 'bgm.wav', 'swap_input.mp4')


def _file_record(path):
    return {'bytes': path.stat().st_size, 'sha256': sha256_file(path)}


def _pcm_info(path):
    with wave.open(str(path), 'rb') as pcm:
        info = {'sample_rate': pcm.getframerate(), 'channels': pcm.getnchannels(),
                'samples': pcm.getnframes()}
        if pcm.getsampwidth() != 2 or info['sample_rate'] != 48000 or not info['samples']:
            raise ValueError('Expected nonempty 48 kHz PCM-16')
        if len(pcm.readframes(info['samples'])) != info['channels'] * info['samples'] * 2:
            raise ValueError('Incomplete PCM track')
        return info


def verified_audio_cache(entry):
    entry = Path(entry)
    manifest = json.loads((entry / 'manifest.json').read_text())
    speech_check_enabled = not manifest.get('policy', {}).get('parameters', {}).get('skip_upload_dialogue_check', False)
    if (manifest.get('schema_version') != 2
            or manifest.get('manifest_sha256') != digest({k: v for k, v in manifest.items() if k != 'manifest_sha256'})
            or manifest.get('status') != 'ready' or manifest.get('speech_verified') is not speech_check_enabled
            or manifest.get('files') != {name: _file_record(entry / name) for name in _FILES}
            or manifest.get('prepared_sha256') != manifest['files']['swap_input.mp4']['sha256']):
        raise ValueError('Audio cache verification failed. Original evidence is preserved.')
    return manifest


def separate_audio(source, master, policy, cache_root, separator, *, tolerance=0.05):
    """Use an explicitly supplied local separator and atomically publish a verified cache."""
    if (not policy.get('version') or not policy.get('separator_identity')
            or not isinstance(policy.get('parameters'), dict)):
        raise ValueError('Separation policy needs version, adapter identity and parameters')
    source_hash, master_hash = sha256_file(source), sha256_file(master)
    policy_hash = digest({'policy': policy, 'tolerance': tolerance})
    registry = Path(cache_root) / master_hash
    entry = registry / policy_hash
    registry.mkdir(parents=True, exist_ok=True)
    with entry.with_suffix('.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if entry.exists():
            manifest = verified_audio_cache(entry)
            if manifest.get('master_sha256') != master_hash or manifest.get('policy_sha256') != policy_hash:
                raise ValueError('Audio cache verification failed. Original evidence is preserved.')
        else:
            if not callable(separator):
                raise ValueError('A verified local separation adapter is required')
            source_voice = inspect_audio(master)
            video_duration, video_start = _timing(_one(_streams(master), 'video'))
            _aligned(source_voice.duration, video_duration, tolerance)
            _aligned(source_voice.start, video_start, tolerance)
            _aligned(video_start, 0, tolerance)
            with TemporaryDirectory(prefix='audio-', dir=registry) as temporary:
                candidate = Path(temporary)
                original, vocals, background, prepared = (candidate / name for name in _FILES)
                _run(['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-i', str(Path(master).resolve()),
                      '-map', '0:a:0', '-ar', '48000', '-c:a', 'pcm_s16le', str(original)])
                validation = separator(original, vocals, background)
                if validation is not True and not isinstance(validation, dict):
                    raise ValueError('Separator did not verify usable speech and background isolation')
                tracks = {track.name: _pcm_info(track) for track in (original, vocals, background)}
                for track in tracks.values():
                    if track['channels'] != source_voice.channels:
                        raise ValueError('Separated channel layout changed')
                    _aligned(track['samples'] / track['sample_rate'], video_duration, tolerance)
                if isinstance(validation, dict) and validation.get('audio_preflight') == 'original':
                    shutil.copyfile(master, prepared)
                else:
                    prepare_swap_input(master, vocals, prepared, tolerance=tolerance)
                if sha256_file(source) != source_hash or sha256_file(master) != master_hash:
                    raise ValueError('Audio input changed before cache publication')
                records = {name: _file_record(candidate / name) for name in _FILES}
                manifest = {'schema_version': 2, 'status': 'ready',
                            'speech_verified': not policy['parameters'].get('skip_upload_dialogue_check', False),
                            'master_sha256': master_hash, 'prepared_sha256': records[prepared.name]['sha256'],
                            'policy': policy, 'policy_sha256': policy_hash, 'files': records, 'tracks': tracks,
                            'timeline': {'start': video_start, 'duration': video_duration}}
                if isinstance(validation, dict):
                    manifest['validation'] = validation
                manifest['manifest_sha256'] = digest(manifest)
                save_private(candidate / 'manifest.json', manifest)
                os.rename(candidate, entry)
    return {**manifest, 'source_sha256': source_hash, 'directory': str(entry.resolve())}


def restore_bgm(segment, background, output, *, source_start, source_end, rights_decision, gain,
                source_mix_end=None, tolerance=0.05, dialogue_reference=None):
    """Mix the authorized source time window with the generated segment's audio."""
    if rights_decision not in {'verified_original_bgm', 'verified_replacement_bgm'}:
        raise ValueError('Background usage needs confirmation')
    if source_mix_end is None:
        source_mix_end = source_end
    if (not all(math.isfinite(value) for value in (source_start, source_end, source_mix_end, gain))
            or not 0 <= source_start < source_mix_end <= source_end or not 0 < gain <= 1):
        raise ValueError('Invalid mix timeline or gain')
    duration, start = _timing(_one(_streams(segment), 'video'))
    voice = inspect_audio(segment)
    music = inspect_audio(background)
    _aligned(duration, source_end - source_start, tolerance)
    _aligned(voice.duration, duration, tolerance)
    _aligned(voice.start, start, tolerance)
    _aligned(start, 0, tolerance)
    _aligned(music.start, 0, tolerance)
    if source_mix_end > music.duration + tolerance:
        raise ValueError('Background does not cover the verified source window')
    cut = round((source_mix_end - source_start) * 48000)
    if source_mix_end < source_end:
        voice_filter = ('[0:a]aresample=48000,asplit[story][tail];'
                        f'[story]atrim=end_sample={cut},asetpts=N/SR/TB[voice];'
                        f'[tail]atrim=start_sample={cut},asetpts=N/SR/TB[unmixed];')
        end_filter = '[mixed][unmixed]concat=n=2:v=0:a=1[out]'
        mixed = '[mixed];'
    else:
        voice_filter = '[0:a]aresample=48000,asetpts=PTS-STARTPTS[voice];'
        end_filter, mixed = '', '[out]'
    inputs = ['-i', str(Path(segment).resolve()), '-i', str(Path(background).resolve())]
    reference_filter = ''
    mix_inputs = '[voice][music]amix=inputs=2:duration=first:normalize=0,'
    if dialogue_reference is not None:
        inputs.extend(['-i', str(Path(dialogue_reference).resolve())])
        reference_filter = (f'[2:a]atrim=start={source_start:.9f}:end={source_mix_end:.9f},'
                            'aresample=48000,asetpts=PTS-STARTPTS[reference];')
        mix_inputs = '[voice][music][reference]amix=inputs=3:duration=first:weights=1 1 -1:normalize=0,'
    graph = (voice_filter + reference_filter
             + f'[1:a]atrim=start={source_start:.9f}:end={source_mix_end:.9f},'
             f'aresample=48000,asetpts=PTS-STARTPTS,volume={gain:.9f}[music];'
             # Leave silence for FFmpeg versions that truncate the limiter's final frame, then trim to the cut.
             + mix_inputs + f'apad=whole_len={cut + 4800},alimiter=limit=0.891251:level=0:latency=1,'
             f'atrim=end_sample={cut},asetpts=N/SR/TB' + mixed + end_filter)
    with _verified_output(output, segment, tolerance=tolerance) as target:
        _run(['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-y', *inputs,
              '-filter_complex', graph, '-map', '0:v:0',
              '-map', '[out]', '-c:v', 'copy', '-c:a', 'aac', '-movflags', '+faststart', str(target)])
    return Path(output)


def matches_prepared_dialogue(segment, reference, duration):
    """Allow cancellation only when the returned dialogue still matches the submitted track."""
    rate = 8000

    def pcm(path):
        return array('h', subprocess.check_output([
            'ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-i', str(Path(path).resolve()),
            '-t', str(duration), '-map', '0:a:0', '-ac', '1', '-ar', str(rate), '-f', 's16le', '-',
        ]))

    generated, original = pcm(segment), pcm(reference)
    expected = round(duration * rate)
    if min(len(generated), len(original)) < expected - rate * 0.05:
        return False
    voice_windows = 0
    for start in range(0, min(len(generated), len(original)), rate):
        current, prior = generated[start:start + rate], original[start:start + rate]
        energy_prior = sum(value * value for value in prior)
        energy_current = sum(value * value for value in current)
        if max(energy_prior, energy_current) <= len(prior) * 90 ** 2:
            continue
        if not energy_prior or not energy_current:
            return False
        correlation = sum(a * b for a, b in zip(current, prior)) / math.sqrt(energy_prior * energy_current)
        if correlation < 0.985 or not 0.81 <= energy_current / energy_prior <= 1.21:
            return False
        voice_windows += 1
    return voice_windows >= 2


def assemble_delivery(story_segments, windows_ms, tail, output, *, tail_start_ms=0, tolerance=0.05,
                      align_story_frames=False):
    """Join verified story windows to one explicit tail, keeping each input's own audio."""
    clips = [Path(part).resolve() for part in story_segments]
    if not clips or len(clips) != len(windows_ms):
        raise ValueError('The delivery needs every verified story segment')
    expected_durations = []
    previous_end = None
    for start, end in windows_ms:
        if (type(start) is not int or type(end) is not int or start < 0 or end <= start
                or (previous_end is not None and previous_end != start)):
            raise ValueError('The story windows contain a gap or overlap')
        expected_durations.append((end - start) / 1000)
        previous_end = end
    if type(tail_start_ms) is not int or tail_start_ms not in {0, previous_end}:
        raise ValueError('The original video tail must start at the verified story cut')
    tail = Path(tail).resolve()
    streams = [_streams(clip) for clip in [*clips, tail]]
    videos = [_one(probe, 'video') for probe in streams]
    tail_duration = _timing(videos[-1])[0] - tail_start_ms / 1000
    omit_tail = align_story_frames and tail_start_ms and abs(tail_duration) < 0.001
    if tail_duration <= 0 and not omit_tail:
        raise ValueError('The selected tail has no remaining picture')
    lengths = expected_durations if omit_tail else [*expected_durations, tail_duration]
    first = videos[0]
    width, height, rate = first['width'], first['height'], Fraction(first['avg_frame_rate'])
    if min(width, height) < 2 or width % 2 or height % 2 or not 0 < rate <= 240:
        raise ValueError('Unsupported story picture dimensions or frame rate')
    for probe, video, expected in zip(streams, videos, [*expected_durations, _timing(videos[-1])[0]]):
        duration, start = _timing(video)
        audio_duration, audio_start = _timing(_one(probe, 'audio'))
        _aligned(duration, expected, max(tolerance, 4 / float(rate)) if align_story_frames else tolerance)
        _aligned(start, 0, tolerance)
        _aligned(audio_duration, expected if align_story_frames else duration, tolerance)
        _aligned(audio_start, start, tolerance)

    inputs = ['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-y']
    graph = []
    elapsed = 0
    for i, clip in enumerate(clips if omit_tail else [*clips, tail]):
        inputs.extend(['-i', str(clip)])
        start = tail_start_ms / 1000 if i == len(clips) else 0
        picture_fix = sound_fix = ''
        if align_story_frames:
            end = elapsed + lengths[i]
            frames = round(end * rate) - round(elapsed * rate)
            samples = round(end * 48000) - round(elapsed * 48000)
            picture_fix = f',tpad=stop=4:stop_mode=clone,trim=end_frame={frames}'
            sound_fix = f',apad=whole_len={samples},atrim=end_sample={samples},asetpts=N/SR/TB'
            elapsed = end
        graph.extend([
            f'[{i}:v]trim=start={start:.6f},setpts=PTS-STARTPTS,'
            f'scale={width}:{height}:force_original_aspect_ratio=decrease:force_divisible_by=2,'
            f'pad={width}:{height}:(ow-iw)/2:(oh-ih)/2,setsar=1,fps={rate}{picture_fix},format=yuv420p[v{i}]',
            f'[{i}:a]atrim=start={start:.6f},asetpts=PTS-STARTPTS,'
            f'aresample=48000,aformat=channel_layouts=stereo{sound_fix}[a{i}]',
        ])
    joined = ''.join(f'[v{i}][a{i}]' for i in range(len(lengths)))
    graph.append(f'{joined}concat=n={len(lengths)}:v=1:a=1[v][a]')
    with _output_file(output) as target:
        _run([*inputs, '-filter_complex_threads', '1', '-filter_complex', ';'.join(graph),
              '-map', '[v]', '-map', '[a]', '-c:v', 'libx264', '-crf', '19', '-c:a', 'aac',
              '-movflags', '+faststart', str(target)])
        actual_duration, actual_start = _timing(_one(_streams(target), 'video'))
        sound = inspect_audio(target)
        media_tolerance = max(tolerance, 1 / float(rate)) if align_story_frames else tolerance
        _aligned(actual_duration, sum(lengths), media_tolerance)
        _aligned(sound.duration, actual_duration, media_tolerance)
        _aligned(sound.start, actual_start, tolerance)
        _run(['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-i', str(target), '-f', 'null', '-'])
    return Path(output)
