"""Prepare and journal a size-limited Feishu attachment for Afizzy ingestion."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import math
from pathlib import Path
import subprocess
import tempfile

from PIL import Image, ImageOps
from requests import RequestException

from .guangdada_direct import sha, write
from .social_chat_media_orientation import require_non_landscape
from .social_chat_mixed_delivery import AttachmentUploadError, upload_media

UPLOAD_LIMIT = 20_000_000
ORIGINAL_ATTACHMENT_LIMIT = 512 * 1024 * 1024
TARGET_BYTES = 18_000_000


def _run(*command):
    try:
        return subprocess.run(command, check=True, capture_output=True, text=True, timeout=900).stdout
    except subprocess.CalledProcessError as error:
        raise ValueError(f'{command[0]} failed: {error.stderr.strip()[-1000:]}') from error


def _timeline(path):
    probe = json.loads(_run('ffprobe', '-v', 'error', '-show_streams', '-show_format',
                            '-of', 'json', str(path)))
    duration = float(probe['format']['duration'])
    if not math.isfinite(duration) or duration <= 0:
        raise ValueError('Video duration unavailable')
    streams = [s for s in probe['streams'] if s['codec_type'] in ('video', 'audio')
               and not s.get('disposition', {}).get('attached_pic')]
    tracks = [(s['codec_type'], float(s.get('start_time', '0')),
               float(s['duration']) if s.get('duration') not in (None, 'N/A') else duration)
              for s in streams]
    videos = [s for s in streams if s['codec_type'] == 'video']
    if len(videos) != 1 or not all(math.isfinite(x) for _, start, length in tracks for x in (start, length)):
        raise ValueError('Unsupported video timeline')
    return duration, tracks, videos[0].get('nb_frames')


def _compress_video(source, output, before):
    duration, tracks, frames = _timeline(source)
    audio_tracks = sum(kind == 'audio' for kind, _, _ in tracks)
    audio_rate = min(96_000, max(24_000, int(TARGET_BYTES * 8 / duration / (2 * max(audio_tracks, 1)))))
    video_rate = int(TARGET_BYTES * 8 / duration) - audio_tracks * audio_rate
    command = ['ffmpeg', '-hide_banner', '-v', 'error', '-xerror', '-nostdin', '-y',
               '-i', str(source), '-map', '0:V:0', '-map_metadata', '-1', '-map_chapters', '-1',
               '-vf', 'scale=trunc(iw/2)*2:trunc(ih/2)*2', '-fps_mode', 'passthrough',
               '-c:v', 'libx264', '-preset', 'medium', '-pix_fmt', 'yuv420p',
               '-passlogfile', str(output.parent / 'encode')]
    for rate in (video_rate, int(video_rate * 0.77), int(video_rate * 0.58)):
        if rate < 24_000:
            raise ValueError('Video cannot meet the attachment size limit at the available bitrate')
        settings = [*command, '-b:v', str(rate)]
        _run(*settings, '-pass', '1', '-an', '-f', 'null', '-')
        _run(*settings, '-pass', '2', '-map', '0:a?', '-c:a', 'aac', '-b:a', str(audio_rate),
             '-movflags', '+faststart', str(output))
        if output.stat().st_size <= UPLOAD_LIMIT:
            break
    else:
        raise ValueError('Compressed video still exceeds the attachment size limit')

    after = require_non_landscape(output)
    actual_duration, actual_tracks, actual_frames = _timeline(output)
    if (before['orientation'] != after['orientation']
            or not math.isclose(before['width'] / before['height'], after['width'] / after['height'], rel_tol=0.01)
            or abs(duration - actual_duration) > 0.25
            or frames not in (None, 'N/A') and frames != actual_frames
            or len(tracks) != len(actual_tracks)):
        raise ValueError('Compressed video did not preserve geometry or timeline')
    for (kind, start, length), (actual_kind, actual_start, actual_length) in zip(sorted(tracks), sorted(actual_tracks)):
        if kind != actual_kind or abs(start - actual_start) > 0.25 or abs(length - actual_length) > 0.25:
            raise ValueError('Compressed video did not preserve a media track')
    _run('ffmpeg', '-v', 'error', '-xerror', '-nostdin', '-i', str(output),
         '-map', '0:V:0', '-map', '0:a?', '-f', 'null', '-')
    for log in output.parent.glob('encode-*'):
        log.unlink()


def _compress_image(source, output, before):
    with Image.open(source) as original:
        if getattr(original, 'n_frames', 1) != 1:
            raise ValueError('A compressed still would lose the source animation')
        image = ImageOps.exif_transpose(original).convert('RGBA')
    while True:
        image.save(output, optimize=True)
        if output.stat().st_size <= UPLOAD_LIMIT:
            break
        width, height = image.size
        size = (max(1, width * 4 // 5), max(1, height * 4 // 5))
        if size == image.size:
            raise ValueError('Compressed image still exceeds the attachment size limit')
        image = image.resize(size, Image.Resampling.LANCZOS)
    if require_non_landscape(output)['orientation'] != before['orientation']:
        raise ValueError('Compressed image did not preserve orientation')


def prepare_attachment(source, *, source_sha256, name, variants_dir, original_media=None, original_only=False):
    """Return the local path, name and proof to bind to the upload intent.

    Pass already verified original geometry when the caller has a hash-bound
    original preflight. It also supports originals with a generic suffix.
    """
    source = Path(source).resolve(strict=True)
    if not name or Path(name).name != name or not Path(name).suffix:
        raise ValueError('Attachment name must be a filename with an extension')
    if sha(source) != source_sha256:
        raise ValueError('Attachment source hash changed')
    original = {'sha256': source_sha256, 'bytes': source.stat().st_size, 'name': name}
    if not original['bytes']:
        raise ValueError('Attachment source is empty')
    if original_only and original['bytes'] > ORIGINAL_ATTACHMENT_LIMIT:
        raise ValueError('原附件超过当前独立下载核验上限')
    if original_only or original['bytes'] <= UPLOAD_LIMIT:
        return {'variant': 'original', 'source': original,
                'attachment': {**original, 'path': str(source)}}

    geometry = original_media or require_non_landscape(source, source_sha256)
    if geometry.get('status') != 'eligible' or geometry.get('source_sha256') != source_sha256:
        raise ValueError('Compressed attachment requires verified original geometry')
    codecs = {'视频': ('.mp4', _compress_video), '图片': ('.png', _compress_image)}
    suffix, compress = codecs[geometry['kind']]
    display_name = Path(name).stem + '_压缩' + suffix
    variants_dir = Path(variants_dir).resolve()
    variants_dir.mkdir(parents=True, exist_ok=True)
    key = hashlib.sha256(f'{source_sha256}\n{name}'.encode()).hexdigest()
    destination = variants_dir / key
    output = destination / ('attachment' + suffix)
    manifest = destination / 'manifest.json'
    if not destination.exists():
        with tempfile.TemporaryDirectory(prefix='.prepare-', dir=variants_dir) as temp:
            ready = Path(temp) / 'ready'
            ready.mkdir()
            candidate = ready / output.name
            compress(source, candidate, geometry)
            if sha(source) != source_sha256 or source.stat().st_size != original['bytes']:
                raise ValueError('Original changed during attachment preparation')
            write(ready / manifest.name, {'variant': 'compressed', 'source': original,
                  'attachment': {'name': display_name, 'sha256': sha(candidate), 'bytes': candidate.stat().st_size}})
            try:
                ready.rename(destination)
            except OSError:
                if not manifest.is_file():
                    raise
    result = json.loads(manifest.read_text())
    actual = result['attachment']
    if (result['variant'] != 'compressed' or result['source'] != original or actual['name'] != display_name
            or not 0 < actual['bytes'] <= UPLOAD_LIMIT or output.stat().st_size != actual['bytes']
            or sha(output) != actual['sha256'] or actual['sha256'] == source_sha256):
        raise ValueError('Prepared compressed attachment does not match its manifest')
    return {**result, 'attachment': {**actual, 'path': str(output)}, 'manifest_path': str(manifest)}


def upload_for_ingestion(client, config, source, *, source_sha256, name, unique_key,
                         receipt_path, variants_dir, original_media=None, review=None, original_only=False):
    """Submit a fresh upload once, or reuse an independently bound saved token."""
    source = Path(source)
    from .social_chat_content_policy import require_safe_admission
    require_safe_admission(config.get('content_safety_policy'), review, [source_sha256], allow_subset=True)
    receipt_path = Path(receipt_path)
    receipt_path.parent.mkdir(parents=True, exist_ok=True)
    target = config['feishu']
    target_hash = hashlib.sha256(f'{target["app_token"]}\n{target["table_id"]}'.encode()).hexdigest()
    original = {'sha256': source_sha256, 'bytes': source.stat().st_size, 'name': name}
    with receipt_path.with_suffix(receipt_path.suffix + '.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if receipt_path.exists():
            receipt = json.loads(receipt_path.read_text())
            if receipt.get('status') != 'uploaded' or not receipt.get('file_token'):
                raise ValueError(f'Existing attachment upload requires reconciliation: {receipt_path}')
            if receipt.get('unique_key') != unique_key or sha(source) != source_sha256:
                raise ValueError('Saved attachment source identity mismatch')
            if 'target_sha256' not in receipt:
                # Older successful raw uploads can be reused with the original evidence.
                if any(receipt.get(key) != value for key, value in original.items()):
                    raise ValueError('Saved legacy attachment identity mismatch')
                return {**receipt, 'variant': 'original', 'source': original,
                        'attachment': {**original, 'path': str(source.resolve())}}
            if receipt['target_sha256'] != target_hash or receipt.get('source') != original:
                raise ValueError('Saved attachment target or source identity mismatch')
            actual = receipt['attachment']
            if original_only and actual['sha256'] != source_sha256:
                raise ValueError('已有附件不是原件，保留原回执核对')
            uploaded = Path(actual['path'])
            if uploaded.stat().st_size != actual['bytes'] or sha(uploaded) != actual['sha256']:
                raise ValueError('Saved upload file does not match its receipt')
            return receipt

        prepared = prepare_attachment(source, source_sha256=source_sha256, name=name,
                                      variants_dir=variants_dir, original_media=original_media, original_only=original_only)
        if prepared['source'] != original:
            raise ValueError('Original changed before creating upload intent')
        receipt = {**prepared, 'unique_key': unique_key, 'target_sha256': target_hash, 'status': 'upload_intent'}
        write(receipt_path, receipt)
        actual = prepared['attachment']
        try:
            if original_only and actual['bytes'] > UPLOAD_LIMIT:
                from .xhs_daily import upload_attachment
                token = upload_attachment(client, config, Path(actual['path']), actual['name'],
                                          checkpoint=receipt_path.with_suffix('.blocks.json'))
                response = {'file_token': token, 'transfer': 'original_media_upload'}
            else:
                response = upload_media(client, config, Path(actual['path']), actual['name'], max_bytes=UPLOAD_LIMIT)
        except AttachmentUploadError as error:
            write(receipt_path, {**receipt, 'status': 'upload_unknown', 'response': error.response})
            raise
        except RequestException as error:
            write(receipt_path, {**receipt, 'status': 'upload_unknown', 'error_type': type(error).__name__})
            raise
        token = response.pop('file_token')
        receipt.update(status='uploaded', file_token=token, response=response)
        write(receipt_path, receipt)
        return receipt


def verify_ingestion_attachment(receipt, remote, source):
    """Check one independently read attachment and return its two verified hashes."""
    actual = receipt['attachment']
    original = receipt['source']
    uploaded = Path(actual['path'])
    source = Path(source)
    if (receipt['status'] != 'uploaded' or remote.get('file_token') != receipt['file_token']
            or remote.get('name') != actual['name'] or remote.get('size') != actual['bytes']
            or uploaded.stat().st_size != actual['bytes'] or sha(uploaded) != actual['sha256']
            or source.stat().st_size != original['bytes'] or sha(source) != original['sha256']):
        raise ValueError('Attachment readback does not match the verified original and uploaded file')
    return {'file_token': remote['file_token'], 'name': remote['name'], 'size': remote['size'],
            'local_source_sha256': original['sha256'], 'attachment_sha256': actual['sha256']}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('source', type=Path)
    parser.add_argument('--source-sha256', required=True)
    parser.add_argument('--name', required=True)
    parser.add_argument('--variants-dir', required=True, type=Path)
    args = parser.parse_args()
    print(json.dumps(prepare_attachment(args.source, source_sha256=args.source_sha256,
                                       name=args.name, variants_dir=args.variants_dir), ensure_ascii=False))


if __name__ == '__main__':
    main()
