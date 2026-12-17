"""Bounded local revisions for pre-upload speech separation failures."""
from pathlib import Path
from tempfile import TemporaryDirectory

from ua_workflows.replica_audio_local import (
    AudioReviewRequired, _convert_audio, _demucs_voice, _matches, _unmatched, _words, prepare_local_audio,
)


def _window_mask(samples, windows, rate, ramp):
    import numpy as np

    mask = np.zeros(samples, dtype=np.float32)
    for start, end in windows:
        left = max(0, round(start * rate))
        right = min(samples, round(end * rate))
        if right <= left:
            continue
        mask[left:right] = 1
        a, b = max(left - ramp, 0), min(right + ramp, samples)
        mask[a:left] = np.maximum(mask[a:left], np.linspace(0, 1, left - a, endpoint=False))
        mask[right:b] = np.maximum(mask[right:b], np.linspace(1, 0, b - right, endpoint=False))
    return mask[:, None]


def _recognize(path, whisper, language=None):
    from mlx_whisper import transcribe

    return transcribe(str(path), path_or_hf_repo=str(whisper), language=language, temperature=0.0,
                      condition_on_previous_text=False, word_timestamps=True, verbose=None)


def _revised_stems(original, baseline, targets, code, whisper, model, work):
    import numpy as np
    from scipy.io import wavfile

    rate, separated = wavfile.read(baseline)
    if separated.ndim != 2 or not np.isfinite(separated).all():
        raise ValueError('Separated audio must be finite and stereo')
    if code == 'unexpected_vocals':
        words = _words(_recognize(original, whisper))
        if len(words) < 3:
            return
        for padding in (0.12, 0.3):
            unwanted = _window_mask(len(separated), [(a - padding, b + padding) for a, b in targets],
                                    rate, round(rate * 0.08))
            spoken = _window_mask(len(separated), [(a - 0.18, b + 0.18) for _, a, b in words],
                                  rate, round(rate * 0.08))
            yield f'attenuate-{padding}', separated * (1 - unwanted * (1 - spoken))
        return

    input_rate, samples = wavfile.read(original)
    from scipy.signal import resample_poly
    from math import gcd
    divisor = gcd(input_rate, rate)
    samples = resample_poly(samples.astype(np.float32) / 32768, rate // divisor, input_rate // divisor)
    if abs(len(samples) - len(separated)) > 2:
        raise ValueError('Original and separated audio timelines differ')
    samples = np.pad(samples, ((0, max(0, len(separated) - len(samples))), (0, 0)))[:len(separated)]
    for context in (1.5, 3.0, 5.0):
        revision = separated.copy()
        for start, end in targets:
            left = max(0, round((start - context) * rate))
            right = min(len(samples), round((end + context) * rate))
            if right <= left:
                continue
            # Keep the waveform on its original time grid. Extra context changes
            # separator inference without inserting or removing source samples.
            crop = work / 'crop.wav'
            voice = work / 'crop-vocals.wav'
            wavfile.write(crop, rate, samples[left:right])
            _demucs_voice(crop, voice, model)
            voice_rate, patch = wavfile.read(voice)
            if voice_rate != rate or patch.shape != revision[left:right].shape:
                raise ValueError('Revised vocal segment has a different timeline')
            mask = _window_mask(len(patch), [(start - left / rate - 0.2, end - left / rate + 0.2)],
                                rate, round(rate * 0.1))
            revision[left:right] += (patch - revision[left:right]) * mask
        yield f'reseparate-{context}', revision


def repair_audio(source, directory, *, whisper, model, code, windows):
    """Return a validated candidate or preserve the original review gate."""
    import wave
    from scipy.io import wavfile

    with TemporaryDirectory(prefix='work-', dir=directory) as temp:
        work = Path(temp)
        original = work / 'original.wav'
        baseline = work / 'baseline.wav'
        _convert_audio(source, original, 2)
        with wave.open(str(original)) as audio:
            duration = audio.getnframes() / audio.getframerate()
        if any(end > duration for _, end in windows):
            raise ValueError('Review windows exceed the original audio timeline')
        _demucs_voice(original, baseline, model)
        if not windows:
            transcript = _recognize(original, whisper)
            reference = _words(transcript)
            candidate = _words(_recognize(baseline, whisper, transcript['language']))
            windows = [[a, min(duration, b + 0.12)] for a, b in
                       _unmatched(reference, _matches(reference, candidate), 'a', 1) if a < duration]
            if not 1 <= len(windows) <= 8:
                return {'status': 'still_needs_review', 'attempts': [],
                        'reason': '无法隔离出有限的待修订对白片段'}
        rate, _ = wavfile.read(baseline)
        attempts = []
        for method, samples in _revised_stems(original, baseline, windows, code, whisper, model, work):
            candidate = work / 'candidate.wav'
            wavfile.write(candidate, rate, samples)
            try:
                manifest = prepare_local_audio(source, source, directory / 'validation',
                                               whisper=whisper, reviewed_vocals=candidate,
                                               detect_music=True)
            except AudioReviewRequired as error:
                attempts.append({'method': method, 'code': error.code, 'windows_seconds': error.windows,
                                 'message': str(error)})
                continue
            if manifest['validation']['audio_preflight'] != 'dialogue_only':
                raise ValueError('The revised audio did not verify as dialogue-only')
            # Use the exact input reviewed by the verifier, including sample format.
            reviewed = directory / 'reviewed.wav'
            candidate.rename(reviewed)
            return {'status': 'verified', 'method': method, 'attempts': attempts,
                    'manifest': manifest, 'reviewed': str(reviewed)}
        return {'status': 'still_needs_review', 'attempts': attempts}
