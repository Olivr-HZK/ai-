from array import array
import math
from pathlib import Path
import shutil
import subprocess
import wave

import pytest

from ua_workflows.replica_audio import assemble_delivery, inspect_audio, restore_bgm, separate_audio
from ua_workflows.replica_audio_local import AudioReviewRequired, _sustained_accompaniment, verify_speech
from ua_workflows.replica_pool_state import sha256_file
from ua_workflows.replica_audio import matches_prepared_dialogue


def _tone(path, frequency, samples=48000):
    audio = array('h', (int(8192 * math.sin(i * math.tau * frequency / 48000)) for i in range(samples)))
    with wave.open(str(path), 'wb') as handle:
        handle.setparams((1, 2, 48000, 0, 'NONE', 'not compressed'))
        handle.writeframes(audio.tobytes())


@pytest.fixture
def master(tmp_path):
    audio = tmp_path / 'sound.wav'
    _tone(audio, 440)
    path = tmp_path / 'master.mp4'
    subprocess.run(['ffmpeg', '-nostdin', '-v', 'error', '-f', 'lavfi', '-i', 'color=c=red:s=96x128:r=30:d=1',
                    '-i', str(audio), '-c:v', 'libx264', '-c:a', 'aac', str(path)], check=True)
    return path


def _separator(original, vocals, background):
    shutil.copyfile(original, vocals)
    _tone(background, 220, samples=round(inspect_audio(original).duration * 48000))
    return True


POLICY = {'version': 'fixture-v1', 'separator_identity': 'synthetic-fixture', 'parameters': {}}


def test_local_audio_cache_is_verified_and_mixes_without_changing_picture(tmp_path, master):
    before = sha256_file(master)
    manifest = separate_audio(master, master, POLICY, tmp_path / 'cache', _separator)
    assert manifest['source_sha256'] == manifest['master_sha256'] == before
    assert sha256_file(master) == before
    assert separate_audio(master, master, POLICY, tmp_path / 'cache', None) == manifest
    directory = Path(manifest['directory'])
    prepared = directory / 'swap_input.mp4'
    mixed = restore_bgm(prepared, directory / 'bgm.wav', tmp_path / 'mixed.mp4', source_start=0,
                        source_end=1, rights_decision='verified_original_bgm', gain=0.8)
    assert sha256_file(mixed) != sha256_file(prepared)
    assert inspect_audio(mixed).duration == pytest.approx(1, abs=0.005)
    (directory / 'bgm.wav').write_bytes(b'broken cache')
    with pytest.raises(ValueError, match='cache verification failed'):
        separate_audio(master, master, POLICY, tmp_path / 'cache', _separator)
    assert (directory / 'bgm.wav').read_bytes() == b'broken cache'


def test_local_audio_rejects_unconfirmed_rights_and_missing_speech(tmp_path, master):
    with pytest.raises(ValueError, match='usage needs confirmation'):
        restore_bgm(master, tmp_path / 'missing.wav', tmp_path / 'mixed.mp4', source_start=0,
                    source_end=1, rights_decision='unverified', gain=0.8)
    cache = tmp_path / 'cache'
    with pytest.raises(ValueError, match='did not verify usable speech'):
        separate_audio(master, master, POLICY, cache, lambda *_: False)
    assert not list(cache.rglob('manifest.json'))


def test_delivery_assembles_every_story_window_and_only_the_original_tail(tmp_path, master):
    audio = tmp_path / 'tail.wav'
    _tone(audio, 220, samples=144000)
    source = tmp_path / 'source.mp4'
    subprocess.run(['ffmpeg', '-nostdin', '-v', 'error', '-f', 'lavfi', '-i', 'color=c=blue:s=96x128:r=30:d=3',
                    '-i', str(audio), '-c:v', 'libx264', '-c:a', 'aac', str(source)], check=True)
    final = tmp_path / 'delivery.mp4'
    with pytest.raises(ValueError, match='gap or overlap'):
        assemble_delivery([master, master], [[0, 1000], [1100, 2100]], source, final, tail_start_ms=2100)
    assert not final.exists()
    assert assemble_delivery([master, master], [[0, 1000], [1000, 2000]], source, final, tail_start_ms=2000) == final
    assert inspect_audio(final).duration == pytest.approx(3, abs=0.05)


def _transcript(words, *, offset=0.0):
    return {'segments': [{'avg_logprob': -0.2, 'no_speech_prob': 0.05, 'words': [
        {'word': word, 'start': offset + i * 0.3, 'end': offset + i * 0.3 + 0.2, 'probability': 0.9}
        for i, word in enumerate(words.split())
    ]}]}


def test_speech_verification_catches_lyrics_and_wrong_time_and_reports_background_bleed():
    original = _transcript('Please leave the light on')
    empty = {'segments': []}
    assert verify_speech(original, original, empty)['background_dialogue_detected'] is False
    bleed = verify_speech(original, original, _transcript('leave the light', offset=0.3))
    assert bleed == {'background_dialogue_detected': True, 'background_review_windows_seconds': [[0.3, 1.1]]}
    with pytest.raises(AudioReviewRequired, match='可能混入歌词'):
        verify_speech(original, _transcript('Please leave the light on we keep singing'), empty)
    with pytest.raises(AudioReviewRequired, match='无法核对'):
        verify_speech(original, _transcript('Please leave the light on', offset=2.0), empty)


def test_skipping_upload_dialogue_check_still_checks_background_for_speech(tmp_path, master):
    empty = {'segments': []}
    original = _transcript('Please leave the light on')
    bleed = verify_speech(original, None, _transcript('leave the light', offset=0.3), enforce_dialogue=False)
    assert bleed['background_dialogue_detected'] is True
    assert verify_speech(original, None, empty, enforce_dialogue=False)['background_dialogue_detected'] is False
    assert verify_speech(empty, None, empty, enforce_dialogue=False)['background_dialogue_detected'] is True
    strict = separate_audio(master, master, POLICY, tmp_path / 'cache', _separator)
    relaxed = {**POLICY, 'parameters': {'skip_upload_dialogue_check': True}}
    skipped = separate_audio(master, master, relaxed, tmp_path / 'cache', _separator)
    assert skipped['speech_verified'] is False and strict['speech_verified'] is True
    assert skipped['directory'] != strict['directory']
    assert separate_audio(master, master, relaxed, tmp_path / 'cache', None) == skipped


def test_automatic_audio_preserves_original_when_no_sustained_accompaniment(tmp_path, master):
    assert not _sustained_accompaniment([(0.10, 0.002), (0.10, 0.030), (0.10, 0.006)])
    assert _sustained_accompaniment([(0.10, 0.002), (0.11, 0.035), (0.12, 0.035)])

    def passthrough(original, vocals, background):
        _separator(original, vocals, background)
        return {'audio_preflight': 'original'}

    manifest = separate_audio(master, master, POLICY, tmp_path / 'cache', passthrough)
    assert manifest['validation']['audio_preflight'] == 'original'
    assert Path(manifest['directory'], 'swap_input.mp4').read_bytes() == master.read_bytes()


def test_audio_cli_keeps_cta_unmixed_and_blocks_background_with_dialogue(tmp_path, master, monkeypatch, capsys):
    import sys
    from scripts.replica_pool_audio import main

    def separate(original, vocals, background):
        _separator(original, vocals, background)
        return {'background_dialogue_detected': True, 'background_review_windows_seconds': [[0.2, 0.45]]}

    manifest = separate_audio(master, master, POLICY, tmp_path / 'cache', separate)
    final = tmp_path / 'final.mp4'
    track = tmp_path / 'approved.wav'
    _tone(track, 220)
    args = ['replica_pool_audio.py', 'mix', '--audio-cache-entry', manifest['directory'], '--video', str(master),
            '--audio-manifest-sha256', manifest['manifest_sha256'], '--video-sha256', sha256_file(master),
            '--story-end', '0.5', '--gain', '0.8', '--output', str(final), '--rights-decision']
    monkeypatch.setattr(sys, 'argv', [*args, 'verified_original_bgm'])
    assert main() == 2
    assert 'dialogue_in_background' in capsys.readouterr().out and not final.exists()
    replacement = ['verified_replacement_bgm', '--replacement-bgm', str(track)]
    monkeypatch.setattr(sys, 'argv', [*args, *replacement, '--video-sha256', '0' * 64])
    assert main() == 1
    assert 'does not match' in capsys.readouterr().err and not final.exists()
    monkeypatch.setattr(sys, 'argv', [*args, *replacement])
    assert main() == 0
    assert '"status": "ready"' in capsys.readouterr().out

    def pcm(path):
        return array('h', subprocess.check_output(['ffmpeg', '-nostdin', '-v', 'error', '-i', str(path),
                                                   '-map', '0:a:0', '-ar', '48000', '-ac', '1', '-f', 's16le', '-']))

    def bgm_strength(samples, start, end):
        return abs(sum(value * math.sin(i * math.tau * 220 / 48000)
                       for i, value in enumerate(samples[start:end], start))) / (end - start)

    before, after = pcm(master), pcm(final)
    assert bgm_strength(after, 9600, 19200) > 2000
    assert bgm_strength(after, 28800, 38400) < 30
    assert max(abs(a - b) for a, b in zip(before[28800:38400], after[28800:38400])) < 500


def test_listener_restores_removed_music_only_on_matching_dialogue(tmp_path):
    from unittest.mock import Mock
    from scripts.replica_pool_run import Runner

    original_audio = tmp_path / 'mix.wav'
    prepared_audio = tmp_path / 'dialogue.wav'
    master = tmp_path / 'master.mp4'
    samples = 2 * 48000
    _tone(prepared_audio, 440, samples=samples)
    combined = array('h', (int(8192 * math.sin(i * math.tau * 440 / 48000)
                              + 4096 * math.sin(i * math.tau * 220 / 48000)) for i in range(samples)))
    with wave.open(str(original_audio), 'wb') as handle:
        handle.setparams((1, 2, 48000, 0, 'NONE', 'not compressed'))
        handle.writeframes(combined.tobytes())
    subprocess.run(['ffmpeg', '-nostdin', '-v', 'error', '-f', 'lavfi', '-i', 'color=s=96x128:r=30:d=2',
                    '-i', str(original_audio), '-c:v', 'libx264', '-c:a', 'aac', str(master)], check=True)

    def separate(original, vocals, background):
        shutil.copyfile(prepared_audio, vocals)
        shutil.copyfile(original_audio, background)
        return {'audio_preflight': 'dialogue_only', 'background_dialogue_detected': True}

    manifest = separate_audio(master, master, POLICY, tmp_path / 'audio-cache', separate)
    prepared = Path(manifest['directory']) / 'swap_input.mp4'
    binding = {'path': str(prepared), 'master_sha256': manifest['master_sha256'], 'sha256': manifest['prepared_sha256']}
    assert matches_prepared_dialogue(prepared, prepared_audio, 2)
    assert not matches_prepared_dialogue(master, prepared_audio, 2)
    runner = Runner(tmp_path, Mock(), Mock(), {'account_id': 'offline'}, False)
    final = tmp_path / 'restored.mp4'
    assert runner.restore_swap_music(prepared, 2, binding, final) == final
    assert runner.swap_audit['bgm_restored']
    with pytest.raises(AudioReviewRequired, match='需试听混音'):
        runner.restore_swap_music(master, 2, binding, tmp_path / 'must-not-deliver.mp4')
    assert not (tmp_path / 'must-not-deliver.mp4').exists()
