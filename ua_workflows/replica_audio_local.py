"""Local music separation and speech checks for Replica media preparation."""
from __future__ import annotations

from difflib import Match, SequenceMatcher
import hashlib
from io import BytesIO
import math
from pathlib import Path
import re
import subprocess
import wave

from ua_workflows.replica_audio import _pcm_info, _run, separate_audio
from ua_workflows.replica_pool_state import sha256_file


DEMUCS_WEIGHT = '955717e8-8726e21a.th'
MODEL_HASHES = {
    DEMUCS_WEIGHT: '8726e21a993978c7ba086d3872e7608d7d5bfca646ca4aca459ffda844faa8b4',
    'config.json': '737220a6d958b3ad48e78f840fa991556266983c84ea2ca40e413389c62e4c2f',
    'weights.npz': '2f57d5f3ef473054c638961f90716f4ee415e8108de81313eccb2c5fd62eff0b',
}
SKIP_UPLOAD_DIALOGUE_CHECK = '.skip-upload-dialogue-check'


class AudioReviewRequired(ValueError):
    def __init__(self, code, message, *, windows=()):
        self.code = code
        self.windows = list(windows)
        super().__init__(message)


def _words(result):
    words = []
    for segment in result['segments']:
        if segment['avg_logprob'] < -1 or segment['no_speech_prob'] > 0.6:
            continue
        for item in segment['words']:
            start, end = float(item['start']), float(item['end'])
            token = re.sub(r'[^\w]', '', item['word'].casefold())
            if (token and math.isfinite(start) and math.isfinite(end) and 0 <= start <= end
                    and item['probability'] >= 0.35):
                words.append((token, start, end))
    return words


def _matches(reference, candidate):
    matcher = SequenceMatcher(None, [word[0] for word in reference], [word[0] for word in candidate],
                              autojunk=False)
    matches = []
    for block in matcher.get_matching_blocks():
        for a, b in zip(range(block.a, block.a + block.size), range(block.b, block.b + block.size)):
            if all(abs(reference[a][edge] - candidate[b][edge]) > 0.7 for edge in (1, 2)):
                continue
            if matches and (matches[-1].a + matches[-1].size, matches[-1].b + matches[-1].size) == (a, b):
                last = matches[-1]
                matches[-1] = Match(last.a, last.b, last.size + 1)
            else:
                matches.append(Match(a, b, 1))
    return [*matches, Match(len(reference), len(candidate), 0)]


def _unmatched(words, matches, side, minimum):
    windows = []
    previous = 0
    for block in matches:
        start = getattr(block, side)
        if start - previous >= minimum:
            windows.append([round(words[previous][1], 2), round(words[start - 1][2], 2)])
        previous = start + block.size
    return windows


def verify_speech(original, vocals, background, *, enforce_dialogue=True):
    reference, residual = map(_words, (original, background))
    if enforce_dialogue:
        candidate = _words(vocals)
        if len(reference) < 3:
            raise AudioReviewRequired('speech_unverified', '原音轨的可识别对白不足，需试听确认。')
        matches = _matches(reference, candidate)
        missing = _unmatched(reference, matches, 'a', 2)
        if missing or sum(block.size for block in matches) / len(reference) < 0.90:
            raise AudioReviewRequired('dialogue_changed', '分离后无法核对全部关键对白，需试听确认。', windows=missing)
        extra = _unmatched(candidate, matches, 'b', 3)
        if extra:
            raise AudioReviewRequired('unexpected_vocals', '人声轨有原对白之外的连续词句，可能混入歌词，需试听确认。',
                                      windows=extra)
    bleed = [[round(residual[block.b][1], 2), round(residual[block.b + block.size - 1][2], 2)]
             for block in _matches(reference, residual) if block.size >= 2]
    return {'background_dialogue_detected': bool(bleed) or len(reference) < 3,
            'background_review_windows_seconds': bleed}


def _convert_audio(source, target, channels):
    _run(['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-i', str(source),
          '-map', '0:a:0', '-ar', '48000', '-ac', str(channels), '-c:a', 'pcm_s16le', str(target)])


def _sustained_accompaniment(steps):
    previous = False
    for source_rms, accompaniment_rms in steps:
        present = accompaniment_rms >= 0.008 and accompaniment_rms >= 0.16 * source_rms
        if present and previous:
            return True
        previous = present
    return False


def _demucs_voice(original, output, checkpoint, *, detect_music=False):
    import numpy as np
    from scipy.io import wavfile
    import torch
    from demucs.apply import apply_model
    from demucs.states import load_model

    # The official legacy checkpoint includes its model class. Deserialize
    # only these exact, digest-verified bytes and keep PyTorch defaults intact.
    model_bytes = checkpoint.read_bytes()
    if hashlib.sha256(model_bytes).hexdigest() != MODEL_HASHES[DEMUCS_WEIGHT]:
        raise ValueError('HTDemucs checkpoint changed before inference')
    model = load_model(torch.load(BytesIO(model_bytes), map_location='cpu', weights_only=False)).eval()
    pcm = subprocess.check_output([
        'ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-i', str(original),
        '-ar', str(model.samplerate), '-ac', '2', '-f', 'f32le', '-',
    ])
    music = torch.from_numpy(np.frombuffer(pcm, dtype='<f4').copy().reshape(-1, 2).T)
    reference = music.mean(0)
    center, scale = reference.mean(), reference.std()
    if detect_music and torch.isfinite(scale) and float(scale) < 1e-4:
        return False
    if not torch.isfinite(scale) or float(scale) < 1e-4:
        raise AudioReviewRequired('speech_unverified', '原音轨接近静音，需核对口播。')
    torch.set_num_threads(4)
    with torch.inference_mode():
        result = apply_model(model, ((music - center) / scale)[None], device='cpu',
                             shifts=0, split=True, overlap=0.25)[0]
    vocals = (result[model.sources.index('vocals')] * scale + center).T.numpy()
    if vocals.shape != music.T.shape or not np.isfinite(vocals).all():
        raise ValueError('Invalid vocal stem from the local model')
    if detect_music:
        backing = result[[index for index, name in enumerate(model.sources) if name != 'vocals']].sum(0) * scale
        window = model.samplerate // 2
        if not _sustained_accompaniment(
            (float((source ** 2).mean().sqrt()), float((accompaniment ** 2).mean().sqrt()))
            for source, accompaniment in zip(music.split(window, dim=-1), backing.split(window, dim=-1))
        ):
            return False
    wavfile.write(output, model.samplerate, vocals * min(1, 0.98 / max(0.01, np.abs(vocals).max())))
    return True


def prepare_local_audio(source, master, cache, *, whisper, language=None, checkpoint=None, reviewed_vocals=None,
                        detect_music=False):
    """Prepare one same-timeline input. A reviewed stem can replace model inference."""
    from importlib.metadata import version

    from mlx_whisper import transcribe

    whisper = Path(whisper).resolve()
    if reviewed_vocals is not None:
        reviewed_vocals = Path(reviewed_vocals).resolve()
        vocal_hash = sha256_file(reviewed_vocals)
        identity = {'reviewed_vocals_sha256': vocal_hash}
    else:
        checkpoint = Path(checkpoint).resolve()
        if checkpoint.name != DEMUCS_WEIGHT or sha256_file(checkpoint) != MODEL_HASHES[DEMUCS_WEIGHT]:
            raise ValueError('HTDemucs checkpoint differs from the verified model')
        identity = {'model_sha256': MODEL_HASHES[DEMUCS_WEIGHT], 'demucs': version('demucs'),
                    'torch': version('torch')}
    for name in ('config.json', 'weights.npz'):
        if sha256_file(whisper / name) != MODEL_HASHES[name]:
            raise ValueError('Whisper files differ from the verified model')
    policy = {'version': 'local-vocals-v1', 'separator_identity': identity,
              'parameters': {'language': language, 'detect_music': detect_music, 'mlx_whisper': version('mlx-whisper'),
                             'mlx': version('mlx'), 'asr_model_sha256': MODEL_HASHES['weights.npz']}}
    skip_dialogue_check = (Path(cache) / SKIP_UPLOAD_DIALOGUE_CHECK).is_file()
    if skip_dialogue_check:
        policy['parameters']['skip_upload_dialogue_check'] = True

    def separate(original, vocals, background):
        channels = _pcm_info(original)['channels']
        if channels not in {1, 2}:
            raise AudioReviewRequired('channel_layout', '此音轨的声道数未通过自动分离验收，需人工处理。')
        raw_vocals = reviewed_vocals
        if raw_vocals is None:
            raw_vocals = original.with_name('model-vocals.wav')
            if not _demucs_voice(original, raw_vocals, checkpoint, detect_music=detect_music):
                _convert_audio(original, vocals, channels)
                with wave.open(str(vocals), 'rb') as voice, wave.open(str(background), 'wb') as silence:
                    silence.setparams(voice.getparams())
                    silence.writeframes(bytes(voice.getnframes() * channels * 2))
                return {'audio_preflight': 'original'}
        _convert_audio(raw_vocals, vocals, channels)
        if reviewed_vocals is None:
            raw_vocals.unlink()
        elif sha256_file(reviewed_vocals) != vocal_hash:
            raise ValueError('Reviewed voice track changed during preparation')
        # Recover the original background without replacing the generated
        # dialogue at delivery. A separate speech check catches vocal bleed.
        _run(['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-i', str(original), '-i', str(vocals),
              '-filter_complex', '[0:a][1:a]amix=inputs=2:duration=first:weights=1 -1:normalize=0[a]',
              '-map', '[a]', '-c:a', 'pcm_s16le', str(background)])

        def recognize(path, speech_language):
            return transcribe(str(path), path_or_hf_repo=str(whisper), language=speech_language, temperature=0.0,
                              condition_on_previous_text=False, word_timestamps=True, verbose=None)

        transcript = recognize(original, language)
        detected_language = transcript['language']
        vocals_transcript = None if skip_dialogue_check else recognize(vocals, detected_language)
        validation = verify_speech(transcript, vocals_transcript, recognize(background, detected_language),
                                   enforce_dialogue=not skip_dialogue_check)
        return {'audio_preflight': 'dialogue_only', **validation}

    return separate_audio(source, master, policy, cache, separate)
