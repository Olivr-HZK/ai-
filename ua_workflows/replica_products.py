"""Product bindings for Feishu admissions and Replica media."""
from pathlib import Path
import subprocess

from ua_workflows.replica_studio_api import ReplicaAPI, ReplicaError, identifier

PRODUCT_FIELD = '产品'
AFIZZY = 'afizzy'
AFMUSE = 'afmuse'
PRODUCTS = (AFIZZY, AFMUSE)


def has_selected_product(fields):
    return fields.get(PRODUCT_FIELD) in PRODUCTS


def product_value(fields):
    value = fields.get(PRODUCT_FIELD)
    if value in (None, '', AFIZZY):
        return AFIZZY
    if value == AFMUSE:
        return AFMUSE
    raise ReplicaError('invalid_product', '产品请选择 afizzy 或 afmuse')


def upload_for_product(api, path, request_id, product):
    if product == AFIZZY:
        return api.upload(path, request_id)
    if product != AFMUSE:
        raise ReplicaError('invalid_product', '未知的 Replica 产品')
    path = Path(path)
    if (len(request_id) != 32 or any(ch not in '0123456789abcdef' for ch in request_id)
            or path.suffix.lower() not in {'.mp4', '.mov', '.webm', '.mkv'}
            or not 0 < path.stat().st_size <= 100 * 1024 * 1024):
        raise ReplicaError('invalid_source', '无法确认产品上传的原件或请求身份')
    headers = {'X-Replica-Upload-Id': request_id}
    if api.device_auth:
        if not api.confirm_paid:
            raise ReplicaError('confirmation_required', '设备授权上传需要明确确认')
        headers['X-Replica-Confirm'] = 'paid'
    with path.open('rb') as stream:
        result = api.request('POST', '/api/jobs', headers=headers,
            body={'variants': '1', 'character': '', 'auto_analyze': 'true', 'product': product},
            files={'files': (path.name, stream, 'application/octet-stream')})
    return api.validate_upload(result, request_id)


def require_job_product(job, product):
    actual = job.get('product', AFIZZY)
    if actual != product:
        raise ReplicaError('checkpoint_conflict', f'Replica 任务产品应为 {product}，平台读回 {actual}')


def afmuse_logo_options(api):
    settings = api.settings()
    defaults = settings.get('product_settings', {}).get(AFMUSE, {}).get('logo_replace_defaults') or {}
    brand = next((item for item in settings.get('products', []) if item.get('id') == AFMUSE), {})
    if (not settings.get('logo_replace', {}).get('available')
            or brand.get('name') != 'Afmuse' or not defaults.get('logo_id')
            or defaults.get('replace_name') != brand['name']):
        raise ReplicaError('unavailable', '无法核验 Replica 的 Afmuse 品牌设置')
    return {'use_defaults': True, 'logo_mode': 'smart', 'brand': '', 'logo_id': identifier(defaults['logo_id']),
            'replace_name': 'Afmuse', 'remove_cta': True, 'remove_gameplay': False,
            'remove_watermarks': False, 'rename_voice': defaults.get('rename_voice', True) is True}


def afmuse_logo_result(job):
    require_job_product(job, AFMUSE)
    view = job.get('logo_replace_view') or {}
    settings, report = view.get('settings') or {}, view.get('report') or {}
    finish = report.get('finish') or {}
    story = finish.get('story_s')
    if (view.get('state') != 'replaced' or not view.get('result_file')
            or settings.get('for_product') != AFMUSE or settings.get('replace_name') != 'Afmuse'
            or not str(finish.get('cta_id') or '').startswith('builtin_cta_afmuse_')
            or not isinstance(story, (int, float)) or story <= 0):
        raise ReplicaError('invalid_media', 'Afmuse Logo 或片尾缺少可核验的平台回执')
    return view


def afmuse_cta_asset(api, language):
    settings = api.settings().get('product_settings', {}).get(AFMUSE) or {}
    localized = (settings.get('assembly_defaults_by_language') or {}).get(language) or {}
    fallback = (settings.get('assembly_defaults') or {}).get('cta_clips') or []
    assets = {a['id']: a for a in api.request('GET', '/api/assembly-assets')
              if a.get('available') and a.get('product') == AFMUSE and a.get('category') == 'cta'}
    ids = list(dict.fromkeys([*(localized.get('cta_clips') or []), *fallback, *assets]))
    candidates = [assets[i] for i in ids if i in assets]
    asset = next((a for a in candidates if a.get('language') == language), None)
    asset = asset or next((a for a in candidates if a.get('language') in ('en', None) and a['id'] in fallback), None)
    if not asset or type(asset.get('size_bytes')) is not int or asset['size_bytes'] <= 0:
        raise ReplicaError('invalid_media', '缺少可核验的 Afmuse 片尾')
    return asset, fallback


def afmuse_cta(api, language, root, *, asset=None):
    from ua_workflows.replica_cli import operation_lock
    from ua_workflows.replica_logo_workflow import _fetch_asset

    if asset is None:
        asset, _ = afmuse_cta_asset(api, language)
    path = Path(root) / 'afmuse' / (identifier(asset['id']) + '.mp4')
    with operation_lock(path):
        if not path.is_file() or path.stat().st_size != asset['size_bytes']:
            try:
                _fetch_asset(api, 'assembly-assets', asset['id'], path, size=asset['size_bytes'])
            except ReplicaError as error:
                if error.code not in {'read_failed', 'unsupported_endpoint'} or not api.account:
                    raise
                device = ReplicaAPI.configured(auth_mode='device', expected_account=api.account)
                device.authenticate()
                _fetch_asset(device, 'assembly-assets', asset['id'], path, size=asset['size_bytes'])
    return path, asset.get('language') or 'en'


def prepare_afmuse_story(source, seconds, destination, *, start=0):
    """Cut at the server's recorded boundaries, preserving sound and video."""
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix('.part.mp4')
    try:
        subprocess.run(['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-y', '-i', str(source),
                        '-ss', f'{start:.6f}', '-t', f'{seconds:.6f}', '-map', '0:v:0', '-map', '0:a:0?',
                        '-c:v', 'libx264', '-preset', 'fast', '-crf', '18', '-c:a', 'aac', str(temporary)],
                       check=True, timeout=300)
        temporary.replace(destination)
    finally:
        temporary.unlink(missing_ok=True)
    return destination
