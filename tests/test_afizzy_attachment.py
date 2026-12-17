import json
from pathlib import Path
import random
import shutil
import subprocess
from types import SimpleNamespace
from unittest.mock import Mock

from PIL import Image
import pytest
from requests import Response

from ua_workflows import afizzy_attachment as attachment


def upload_options(source, tmp_path):
    return {'source_sha256': attachment.sha(source), 'name': source.name, 'unique_key': 'creative-key',
            'receipt_path': tmp_path / 'upload.json', 'variants_dir': tmp_path / 'variants'}


def feishu_client(status, body):
    response = Response()
    response.status_code = status
    response.headers.update({'X-Request-ID': 'test-request', 'X-Tt-Logid': 'test-log', 'Authorization': 'not-a-receipt'})
    response._content = body
    client = SimpleNamespace(session=SimpleNamespace(post=Mock(return_value=response)))
    return client, {'feishu': {'app_token': 'mock-app', 'table_id': 'mock-table'}}


def test_under_limit_uses_original(tmp_path):
    source = tmp_path / 'source.png'
    Image.new('RGB', (24, 40)).save(source)
    digest = attachment.sha(source)
    variants = tmp_path / 'variants'
    prepared = attachment.prepare_attachment(source, source_sha256=digest, name='source.png', variants_dir=variants)
    assert prepared['variant'] == 'original'
    assert prepared['attachment'] == {**prepared['source'], 'path': str(source.resolve())}
    assert not variants.exists()


def test_compressed_image_reused_and_tampering_detected(tmp_path, monkeypatch):
    monkeypatch.setattr(attachment, 'UPLOAD_LIMIT', 60_000)
    source = tmp_path / 'source.png'
    size = (200, 320)
    Image.frombytes('RGBA', size, random.Random(42).randbytes(4 * size[0] * size[1])).save(source)
    options = {'source_sha256': attachment.sha(source), 'name': 'source.png', 'variants_dir': tmp_path / 'variants'}
    prepared = attachment.prepare_attachment(source, **options)
    output = Path(prepared['attachment']['path'])
    assert prepared['variant'] == 'compressed'
    assert prepared['attachment']['name'] == 'source_压缩.png'
    assert prepared['source']['sha256'] == attachment.sha(source)
    assert prepared['attachment']['sha256'] == attachment.sha(output)
    assert 0 < output.stat().st_size <= attachment.UPLOAD_LIMIT < source.stat().st_size
    with Image.open(output) as image:
        assert image.mode == 'RGBA' and image.width < image.height
    assert attachment.prepare_attachment(source, **options) == prepared
    with output.open('r+b') as stream:
        stream.write(b'x')
    with pytest.raises(ValueError, match='does not match its manifest'):
        attachment.prepare_attachment(source, **options)


@pytest.mark.skipif(not shutil.which('ffmpeg') or not shutil.which('ffprobe'), reason='requires FFmpeg')
def test_compressed_video_retains_full_timeline_and_audio(tmp_path, monkeypatch):
    source = tmp_path / 'source.mp4'
    subprocess.run(['ffmpeg', '-v', 'error', '-f', 'lavfi', '-i', 'testsrc2=size=480x640:rate=24',
                    '-f', 'lavfi', '-i', 'sine=frequency=600', '-t', '3', '-c:v', 'libx264',
                    '-crf', '3', '-threads', '2', '-c:a', 'aac', str(source)], check=True)
    monkeypatch.setattr(attachment, 'UPLOAD_LIMIT', 260_000)
    monkeypatch.setattr(attachment, 'TARGET_BYTES', 195_000)
    options = upload_options(source, tmp_path)
    digest = options['source_sha256']
    client, config = feishu_client(200, b'{"code":0,"data":{"file_token":"mock-token"}}')

    def inspect_request(url, *, data, files, timeout):
        intent = json.loads(options['receipt_path'].read_text())
        assert intent['status'] == 'upload_intent' and not intent.get('file_token')
        name, payload, content_type = files['file']
        assert name == data['file_name'] == 'source_压缩.mp4'
        assert content_type == 'video/mp4' and int(data['size']) == payload.seek(0, 2)
        assert int(data['size']) <= attachment.UPLOAD_LIMIT < source.stat().st_size
        return client.session.post.return_value

    client.session.post.side_effect = inspect_request
    receipt = attachment.upload_for_ingestion(client, config, source, **options)
    output = receipt['attachment']
    assert receipt['variant'] == 'compressed'
    assert output['name'] == 'source_压缩.mp4'
    assert 0 < output['bytes'] <= attachment.UPLOAD_LIMIT < source.stat().st_size
    assert attachment.sha(source) == digest and attachment.sha(Path(output['path'])) == output['sha256']
    duration, tracks, frames = attachment._timeline(output['path'])
    assert duration == pytest.approx(3, abs=0.05) and frames == '72'
    assert {track[0] for track in tracks} == {'audio', 'video'}
    assert receipt['response'] == {'http_status': 200, 'code': 0, 'request_id': 'test-request', 'log_id': 'test-log'}
    readback = {'file_token': 'mock-token', 'name': output['name'], 'size': output['bytes']}
    assert attachment.verify_ingestion_attachment(receipt, readback, source) == {
        **readback, 'local_source_sha256': digest, 'attachment_sha256': output['sha256']}
    with pytest.raises(ValueError, match='does not match'):
        attachment.verify_ingestion_attachment(receipt, {**readback, 'size': readback['size'] + 1}, source)
    assert attachment.upload_for_ingestion(client, config, source, **options) == receipt
    client.session.post.assert_called_once()


def test_upload_502_keeps_request_identifiers_and_blocks_replay(tmp_path):
    source = tmp_path / 'source.png'
    Image.new('RGB', (24, 40)).save(source)
    options = upload_options(source, tmp_path)
    client, config = feishu_client(502, b'<html>Bad Gateway</html>')
    with pytest.raises(attachment.AttachmentUploadError, match='HTTP 502.*request_id=test-request'):
        attachment.upload_for_ingestion(client, config, source, **options)
    journal = options['receipt_path'].read_text()
    receipt = json.loads(journal)
    assert receipt['status'] == 'upload_unknown' and not receipt.get('file_token')
    assert receipt['response'] == {'http_status': 502, 'request_id': 'test-request', 'log_id': 'test-log'}
    with pytest.raises(ValueError, match='requires reconciliation'):
        attachment.upload_for_ingestion(client, config, source, **options)
    assert options['receipt_path'].read_text() == journal
    client.session.post.assert_called_once()


def test_existing_original_receipt_reused(tmp_path):
    source = tmp_path / 'source.png'
    Image.new('RGB', (24, 40)).save(source)
    options = upload_options(source, tmp_path)
    legacy = {'status': 'uploaded', 'unique_key': options['unique_key'], 'file_token': 'old-token',
              'name': source.name, 'bytes': source.stat().st_size, 'sha256': options['source_sha256']}
    options['receipt_path'].write_text(json.dumps(legacy))
    client, config = feishu_client(502, b'unexpected request')
    receipt = attachment.upload_for_ingestion(client, config, source, **options)
    assert receipt['variant'] == 'original' and receipt['file_token'] == 'old-token'
    assert json.loads(options['receipt_path'].read_text()) == legacy
    client.session.post.assert_not_called()



def test_weekly_large_original_reuses_chunked_uploader_without_transcoding(tmp_path, monkeypatch):
    from ua_workflows import xhs_daily
    source = tmp_path / 'source.png'
    Image.new('RGB', (24, 40)).save(source)
    options = upload_options(source, tmp_path)
    client, config = feishu_client(502, b'unexpected request')
    monkeypatch.setattr(attachment, 'UPLOAD_LIMIT', 1)
    transfers = []

    def upload_original(api, target, path, name, *, checkpoint):
        assert api is client and target == config and path == source and name == source.name
        assert checkpoint == options['receipt_path'].with_suffix('.blocks.json')
        assert json.loads(options['receipt_path'].read_text())['status'] == 'upload_intent'
        transfers.append(path.read_bytes())
        return 'mock-large-original-token'

    monkeypatch.setattr(xhs_daily, 'upload_attachment', upload_original)
    for _ in range(2):
        receipt = attachment.upload_for_ingestion(client, config, source, **options, original_only=True)
        assert receipt['variant'] == 'original' and receipt['file_token'] == 'mock-large-original-token'
        assert receipt['attachment']['sha256'] == options['source_sha256']
    assert transfers == [source.read_bytes()]
    client.session.post.assert_not_called()
