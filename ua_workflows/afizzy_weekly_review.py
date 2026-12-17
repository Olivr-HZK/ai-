"""Join all seven daily source ledgers before the shared Afizzy review stages."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
import hashlib
import math
from os.path import commonpath
from pathlib import Path
import subprocess
from urllib.parse import urlencode, urlsplit
import zipfile

from . import social_chat_browser_daily as daily
from .afizzy_attachment import ORIGINAL_ATTACHMENT_LIMIT
from .afizzy_table_context import TableContext, digest
from .afizzy_weekly import BASELINE, PRESET_WINDOW, TZ, batch_dates, batch_path, collector_paths, publish, read_batch, verified_predecessor_copy
from .guangdada_direct import confirmed_relaunch, sha, write
from .guangdada_headless_ui import verified_sort
from .social_chat_content_policy import require_safe_admission, validate_review
from .social_chat_media_orientation import inspect_media
from .social_chat_plugin_handoff import inspect_package
from .social_chat_plugin_review_plan import cluster_covers, group
from .social_chat_style_tags import validate_style
from .social_chat_template_history import WEEKLY_VERSION, representatives, template_identity

KINDS = {'video': '视频', 'image': '图片', 'playable': 'Playable'}


def verify(condition, message):
    if not condition:
        raise ValueError(message)


def local_path(root, path):
    path = Path(path).resolve()
    verify(path.is_relative_to(root.resolve()) and path.is_file(), '原件或证据缺失或超出周目录')
    return path


def originals(row):
    return row.get('originals') or [{key: row[key] for key in ('filename', 'sha256', 'bytes')}]


def verify_preset_pages(state, proof):
    pages = state.get('completed_pages', [])
    rows = state['rows']
    if not rows:
        verify(not pages and proof.get('verified_empty') is True and proof.get('cardKeys') == [],
               '空预设缺少已核验的首屏空结果')
        return
    verify(not state.get('pending_page') and not state.get('next_intent')
           and [page['pageNumber'] for page in pages] == list(range(1, len(pages) + 1))
           and bool(pages) and all(page['cardKeys'] for page in pages)
           and proof.get('pageNumber') == 1 and pages[0]['cardKeys'] == proof.get('cardKeys'),
           '预设分页未从已核验的第一页连续读到末页')
    observed = [(row['pageNumber'], row['cardIndex'], row['adId']) for row in rows]
    expected = [(page['pageNumber'], index, ad_id) for page in pages
                for index, ad_id in enumerate(page['cardKeys'], 1)]
    verify(observed == expected, '预设分页记录与逐卡广告身份不一致')


def collected_day(root, target, scope):
    sample_limit = scope.get('acceptance_sample_limit')
    if sample_limit is not None:
        verify(type(sample_limit) is int and 1 <= sample_limit <= 30 and scope['days'] == [target]
               and scope['batch_id'] == f'{target}_{target}', '隔离验收须为单日有界小样')
    use_preset = scope.get('window_policy') == PRESET_WINDOW
    path, out = collector_paths(root, target, sample_limit=sample_limit, use_preset_dates=use_preset)
    path = local_path(root, path)
    receipt = local_path(root, out / 'summary.json')
    summary, state = daily.load(receipt), daily.load(path)
    proof = state.get('prepared_proof', {})
    screen = local_path(root, out / 'weekly_tool/prepared.png')
    report = local_path(root, out / 'weekly_tool/下载报告.md')
    gap_preview = use_preset and scope.get('allow_verified_gaps_for_review') is True
    complete = (summary.get('full_day_complete') is True if sample_limit is None else
                summary.get('complete') is True and summary.get('all_media_downloaded') is True)
    if gap_preview:
        complete = summary.get('collection_complete') is True and summary.get('complete') is True
    mode = scope.get('sort_mode', 'newest')
    allowed_stops = (('last-page',) if mode == 'estimate-full' else ('date-cutoff', 'last-page'))
    if sample_limit is not None:
        allowed_stops += ('sample-limit',)
    verify(complete and summary.get('date') == target
           and summary.get('scope') == ['weekly_tool'] and summary.get('sample_limit') == sample_limit
           and state.get('date') == target and state.get('preset') == scope['preset']
           and state.get('sample_limit') == sample_limit and state.get('stop_reason') in allowed_stops
           and proof.get('preset') == scope['preset']['preset'] and proof.get('category') == scope['preset']['category']
           and (proof.get('preset_dates') == {'range_option':'30','custom_dates':['','']} if use_preset
                else proof.get('date_start') == proof.get('date_end') == target)
           and bool(state.get('use_preset_dates')) == use_preset
           and bool(state.get('filter_order_invariant')) == bool(scope.get('preset_filter_order_invariant'))
           and proof.get('filter_sha256') == scope['preset_filter_sha256']
           and state.get('sort_mode', 'newest') == mode and proof.get('sort_mode', 'newest') == mode
           and verified_sort({'newestFirst': proof.get('newestFirst'), 'sortState': proof.get('sort_state')}, mode)
           and sha(screen) == state.get('prepared_image_sha256'),
           '周子批次的预设、日期或全量采集证据未通过')
    if use_preset:
        verify_preset_pages(state, proof)
        verify(all(row['state'] != 'dateExcluded' for row in state['rows']), '按原预设采集禁止脚本排除日期')
    elif mode == 'estimate-full':
        skipped = [row for row in state['rows'] if row['state'] == 'dateExcluded']
        verify(all(row.get('firstDiscovered') and row['firstDiscovered'] != target and row.get('dateSource')
                   for row in skipped), '展示估值排序下存在未核实日期的排除项')
    matches = [row for row in state['rows'] if row['state'] != 'dateExcluded']
    ready_states = ('complete', 'duplicate', 'relaunchExcluded')
    if gap_preview:
        ready_states += ('failed', 'missing')
    for row in matches:
        day = row.get('firstDiscovered')
        verify(day and date.fromisoformat(day).isoformat() == day
               and (use_preset or day == target) and row.get('dateSource')
               and row['state'] in ready_states,
               '周子批次存在日期或媒体未核实的条目')
        if row['state'] == 'relaunchExcluded':
            verify(confirmed_relaunch(row), '提前跳过条目缺明确重投证据')
        if row['state'] in ('failed', 'missing'):
            verify(gap_preview and isinstance(row.get('reason'), str) and row['reason'].strip(),
                   '存在没有失败证据的未下载媒体')
    rows = [row for row in matches if row['state'] == 'complete']
    archive = state.get('archive')
    manifest = state.get('original_files_manifest')
    if rows and scope.get('retain_originals_only') is True:
        verify(state['phase'] == 'complete' and manifest and not archive, '缺独立原件封账清单')
        manifest_path = local_path(out, manifest['path'])
        verify(sha(manifest_path) == manifest['sha256'], '原件封账清单变化')
        members = [{key: item[key] for key in ('filename', 'bytes', 'sha256')}
                   for row in rows for item in originals(row)]
        verify(daily.load(manifest_path) == {'files': members}
               and len({item['filename'] for item in members}) == len(members), '原件清单与采集记录不同')
        stored = path.parent / 'weekly_tool_files'
        for item in members:
            source = local_path(stored, stored / item['filename'])
            verify(source.stat().st_size == item['bytes'] and sha(source) == item['sha256'], '封账原件大小或哈希不同')
    elif rows:
        verify(state['phase'] == 'complete' and archive and not manifest, '存在原件的采集日缺原包')
        archive_path = local_path(out, archive['path'])
        package = inspect_package(archive_path)
        verify(package['sha256'] == archive['sha256'] and package['size'] == archive['bytes']
               and package['report_sha256'] == sha(report), '原包或下载报告的哈希变化')
        members = [file for row in rows for file in originals(row)]
        with zipfile.ZipFile(archive_path) as bundle:
            verify(set(bundle.namelist()) == {'下载报告.md', *(file['filename'] for file in members)},
                   '原包媒体与采集记录不一致')
            for file in members:
                with bundle.open(file['filename']) as stream:
                    verify(bundle.getinfo(file['filename']).file_size == file['bytes']
                           and hashlib.file_digest(stream, 'sha256').hexdigest() == file['sha256'],
                           '原包内媒体与采集记录不一致')
    else:
        verify(state['phase'] == 'no-media' and not archive
               and (matches or proof.get('verified_empty') is True and (
                    mode != 'estimate-full' or proof.get('empty_marker') in ('暂无数据','暂无创意','No data'))
                    or state['stop_reason'] == 'date-cutoff'
                    or mode == 'estimate-full' and state['stop_reason'] == 'last-page' and state.get('completed_pages')),
               '零媒体日缺空结果或可验证截止证据')
    result = {'state_sha256': sha(path), 'summary_sha256': sha(receipt), 'report_sha256': sha(report),
              'screen_sha256': sha(screen), 'archive_sha256': archive['sha256'] if archive else None,
              'new': len({row['adId'] for row in matches}), 'verified_empty': not matches}
    if manifest:
        result['original_files_manifest_sha256'] = manifest['sha256']
    if use_preset:
        seen = {}
        for row in matches:
            existing = seen.setdefault(row['adId'], row['firstDiscovered'])
            verify(existing == row['firstDiscovered'], '同一广告出现互斥的首发日期')
        result['counts_by_date'] = dict(sorted(Counter(seen.values()).items()))
        result['unavailable'] = sum(row['state'] in ('missing', 'failed')
                                    or row['state'] == 'duplicate' and not row.get('filename') for row in matches)
    return result


def policy_scope(scope):
    policy = scope['policy']
    return {'content_review_policy': policy['content'], 'content_safety_policy': policy['content_safety'],
            'style_tagging': policy['style'], 'weekly_template_dedupe': {
                'version': WEEKLY_VERSION, 'identity_scope': 'verified_product_across_os'},
            'cross_platform_product_mapping': policy['cover_identity'], 'ranking': policy['ranking']}


def index_days(root, folder, ledger, *, extract_proxies=False):
    scope = ledger['scope']
    records, outcomes, videos = [], [], []
    use_preset = scope.get('window_policy') == PRESET_WINDOW
    targets = [scope['collection_label']] if use_preset else scope['days']
    inputs = {targets[0]: ledger.get('preset_collection')} if use_preset else ledger['collected_days']
    verify(set(inputs) == set(targets) and all(inputs.values()), '必须先封账整个采集范围')
    for target in targets:
        verify(collected_day(root, target, scope) == inputs[target], '封账后采集证据变化')
        path, _ = collector_paths(root, target, sample_limit=scope.get('acceptance_sample_limit'),
                                  use_preset_dates=use_preset)
        state = daily.load(path)
        seen, daily_rows = set(), defaultdict(list)
        completed = {row['adId']: row for row in state['rows'] if row['state'] == 'complete'}
        for raw in state['rows']:
            material_date = raw.get('firstDiscovered') if use_preset else target
            daily_rows[material_date].append(raw)
            if raw['state'] == 'dateExcluded' or raw['adId'] in seen:
                continue
            seen.add(raw['adId'])
            metadata = raw['metadata']
            verify(metadata['adId'] == raw['adId'], '广告元数据未绑定原卡')
            fields = metadata['fields']
            app, os_name = (fields[k]['value'] for k in ('appName', 'platform'))
            identifier = f'{material_date}:{os_name}:{raw["adId"]}'
            value = {'id': identifier, 'day': material_date, 'ad_id': raw['adId'], 'app': app, 'os': os_name,
                     'kind': KINDS[raw['kind']], 'relaunch': (fields.get('relaunch') or {}).get('value'),
                     'collection_ref': {'page': raw['pageNumber'], 'card': raw['cardIndex'], 'preset': 'weekly_tool'}}
            if raw['state'] == 'relaunchExcluded':
                outcomes.append({**value, 'status': 'relaunch_excluded', 'collector_relaunch_excluded': True})
            elif raw['state'] in ('failed', 'missing') or raw['state'] == 'duplicate' and not raw.get('filename'):
                outcomes.append({**value, 'status': ('original_url_missing' if raw['state'] == 'missing' else
                                                     'download_failed'), 'unavailable_reason': raw['reason']})
            elif raw['kind'] == 'playable':
                outcomes.append({**value, 'status': 'playable_archived'})
            else:
                source = raw if raw['state'] == 'complete' else completed[raw['duplicateOf']]
                day_dir = folder / 'days' / material_date
                index_path = day_dir / 'media-index.json'
                local = daily.load(index_path) if index_path.exists() else {}
                row = media_row(root, path.parent / 'weekly_tool_files', raw, source, value, local.get(identifier, {}))
                if row['kind'] == '视频' and row['relaunch'] is not True:
                    videos.append((day_dir, row))
                records.append(row)
        for day in (batch_dates(ledger) if use_preset else [target]):
            day_dir = folder / 'days' / day
            write(day_dir / 'scope.json', {'target_date': day, 'week_id': scope['batch_id'],
                                           'weekly_scope_sha256': ledger['scope_sha256'], 'feishu': scope['feishu'],
                                           **policy_scope(scope)})
            write(day_dir / 'source-ledger.json', daily_rows[day])
    verify(len({r['id'] for r in records + outcomes}) == len(records) + len(outcomes), '重复素材身份')
    def bind_proxy(entry):
        day_dir, row = entry
        row['proxy'] = video_proxy(day_dir, row, extract=extract_proxies)
    with ThreadPoolExecutor(max_workers=4) as workers:
        list(workers.map(bind_proxy, videos))
    return records, outcomes


def media_row(root, files, raw, source, identity, local):
    refs = []
    for item in originals(source):
        path = local_path(files, files / item['filename'])
        verify(path.stat().st_size == item['bytes'] and sha(path) == item['sha256'], '媒体原件变化')
        refs.append({'path': str(path), 'sha256': item['sha256'], 'bytes': item['bytes']})
    image = identity['kind'] == '图片'
    proxy = local.get('proxy')
    if not proxy and image:
        proxy = {key: refs[0][key] for key in ('path', 'sha256')}
    if proxy and image:
        local_path(root, proxy['path'])
        verify(sha(proxy['path']) == proxy['sha256'], '封面代理图变化')
    fields = raw['metadata']['fields']
    estimate = fields.get('displayEstimate') or {}
    detail = 'https://www.guangdada.net/modules/creative/display-ads/detail?' + urlencode({'id': identity['ad_id']})
    media_url = source.get('url') or ''
    parsed = urlsplit(media_url)
    if (parsed.scheme not in ('http', 'https') or parsed.username or parsed.password
            or parsed.query and parsed.hostname not in ('youtube.com', 'www.youtube.com') or parsed.fragment):
        media_url = None
    return {**identity, 'sources': refs, 'proxy': proxy, 'value': estimate.get('value'),
            'estimate_raw': estimate.get('raw'), 'app_id': (fields.get('appId') or {}).get('value', ''),
            'media_url': media_url, 'detail_url': detail, 'regions': raw.get('regions', []), 'channel': raw.get('channel', '')}


def video_proxy(day_dir, row, *, extract):
    source = row['sources'][0]
    if inspect_media(source['path'], source['sha256'])['status'] != 'eligible':
        return None
    folder = day_dir / 'cover-proxies' / digest(row['id'])
    receipt = folder / 'receipt.json'
    frame = folder / 'proxy.png'
    if receipt.exists():
        saved = daily.load(receipt)
        verify(saved['source_sha256'] == source['sha256'] and saved['fraction'] == 0.03
               and saved['sha256'] == sha(local_path(folder, frame)), '视频封面代理缺真实源绑定')
        return {'path': str(frame), 'sha256': saved['sha256']}
    if not extract:
        raise ValueError('先运行 media-index 生成原视频 3% 封面代理')
    from .replica_translation import video_duration
    folder.mkdir(parents=True, exist_ok=True)
    duration = video_duration(source['path'])
    timestamp = min(duration * 0.03, max(0, duration - 0.01))
    pending = folder / 'proxy.pending.png'
    subprocess.run(['ffmpeg', '-nostdin', '-v', 'error', '-y', '-ss', str(timestamp),
                    '-i', source['path'], '-frames:v', '1', '-vf',
                    'scale=640:640:force_original_aspect_ratio=decrease,setsar=1', str(pending)],
                   check=True, capture_output=True, timeout=75)
    verify(sha(source['path']) == source['sha256'] and pending.stat().st_size > 0, '原视频抽取封面失败或源变化')
    pending.replace(frame)
    saved = {'source_sha256': source['sha256'], 'fraction': 0.03, 'timestamp': timestamp, 'sha256': sha(frame)}
    write(receipt, saved)
    return {'path': str(frame), 'sha256': saved['sha256']}


def prepare_media_index(root, folder, ledger):
    records, _ = index_days(root, folder, ledger, extract_proxies=True)
    path = folder / 'weekly-media-index.json'
    if path.exists() and daily.load(path) != records:
        raise ValueError('周原始索引已冻结，不能覆盖')
    write(path, records)
    return {'count': len(records), 'path': str(path)}


def template_key(row, scope):
    return template_identity(row, policy_scope(scope))


def history(root, ledger):
    """Read only the exact per-day evidence frozen from the actual predecessor."""
    prior = ledger['scope']['previous']
    if prior['status'] == BASELINE:
        return [], 'baseline'
    folder = batch_path(root, prior['batch_id'])
    rows, verified_days = [], prior['verified_days']
    copied_ids = None
    try:
        previous = read_batch(folder)
        verify(previous['scope_sha256'] == prior['scope_sha256'], '上次实际批次 scope 变化')
        if prior.get('table_copy_sha256'):
            target = TableContext.weekly(ledger['scope']['feishu'])
            copied_ids = verified_predecessor_copy(folder, previous, target, prior['table_copy_sha256'])
    except (OSError, ValueError, KeyError):
        return [], 'unverified'
    coverage = set()
    for target, expected in verified_days.items():
        try:
            day = folder / 'days' / target
            path = local_path(day, day / 'history.json')
            verify(sha(path) == expected, '上次历史文件变化')
            evidence = daily.load(path)
            verify(evidence['scope_sha256'] == prior['scope_sha256'] and evidence['date'] == target,
                   '上次历史作用域不同')
            for row in evidence['items']:
                for src in row['sources']:
                    local_path(root, src['path'])
                    verify(sha(src['path']) == src['sha256'], '历史原件变化')
            receipt = day / 'sync-receipt.json'
            readback = day / 'independent-readback.json'
            verify(daily.load(receipt)['validation_sha256'] == evidence['validation_sha256'] == sha(readback),
                   '上次历史缺独立入表证据')
            proof = daily.load(readback)
            verify(proof['status'] == 'passed' and proof['route'] == evidence['route']
                   and proof['scope_sha256'] == prior['scope_sha256']
                   and {(x['id'], x['record_id']) for x in proof['files']}
                   == {(x['id'], x['record_id']) for x in evidence['items']}, '上次历史和独立读回集合不同')
            if copied_ids is not None:
                rows.extend({**row, 'record_id': copied_ids[row['id']]} for row in evidence['items'])
            else:
                rows.extend(evidence['items'])
            coverage.add(target)
        except (OSError, ValueError, KeyError):
            continue
    complete = prior.get('collection_verified', True) and coverage == set(prior['days'])
    return rows, ('complete' if complete else 'partial')


def clip_queue(records, previous, coverage, cache, scope):
    current, vectors, fingerprints, outcomes, hold_reasons = [], {}, {}, {}, {}
    for row in records:
        rid = row['id']
        if row['relaunch'] is True:
            outcomes[rid] = 'relaunch_excluded'
            continue
        source_checks = [inspect_media(src['path'], src['sha256']) for src in row['sources']]
        if any(check['status'] not in ('eligible', 'landscape') for check in source_checks):
            outcomes[rid] = 'content_held'
            hold_reasons[rid] = '原件尺寸或显示方向未核实'
            continue
        sources = row['sources']
        if any(check['status'] == 'landscape' for check in source_checks):
            outcomes[rid] = 'landscape_excluded'
            continue
        if scope.get('window_policy') == PRESET_WINDOW and any(Path(src['path']).stat().st_size > ORIGINAL_ATTACHMENT_LIMIT for src in sources):
            outcomes[rid] = 'content_held'
            hold_reasons[rid] = '原件超过当前独立下载核验上限，待按原字节交付'
            continue
        proxy = row['proxy']
        if row['kind'] == '图片' and proxy and proxy['sha256'] not in {src['sha256'] for src in sources}:
            proxy = {key: sources[0][key] for key in ('path', 'sha256')}
        if not proxy:
            raise ValueError('缺封面图代理或源绑定证据：' + rid)
        number = row['value']
        if not isinstance(number, (float, int)) or isinstance(number, bool) or not math.isfinite(number) or number < 0:
            outcomes[rid] = 'content_held'
            hold_reasons[rid] = '展示估值未核实'
            continue
        blob = daily.load(cache / (proxy['sha256'] + '.json'))
        vector = blob['vector']
        verify(blob['image_sha256'] == proxy['sha256'] and isinstance(blob.get('model_fingerprint'), str)
               and blob['model_fingerprint'] and len(vector) == 512
               and all(isinstance(v, (float, int)) and math.isfinite(v) for v in vector)
               and any(vector), 'CLIP 向量身份或内容无效')
        vectors[rid] = vector
        fingerprints[rid] = blob['model_fingerprint']
        current.append({**row, 'sources': sources, 'proxy': proxy,
                        'group': group(row, scope['policy']['cover_identity'])})
    models = set(fingerprints.values())
    approved_model = scope.get('clip_model_fingerprint')
    verify(len(models) <= 1 and (not approved_model or models <= {approved_model}),
           '周封面须使用批准的同一 CLIP 模型指纹')
    verified_history, historical_ids = [], {}
    for row in previous if current else []:
        if row['model_fingerprint'] not in models:
            coverage = 'partial'
            continue
        vector = row['vector']
        verify(len(vector) == 512 and any(vector) and all(math.isfinite(v) for v in vector), '历史 CLIP 向量无效')
        historical_id = 'history:' + row['id']
        historical_ids[historical_id] = row['id']
        vectors[historical_id] = vector
        verified_history.append({**row, 'id': historical_id, 'group': group(row, scope['policy']['cover_identity'])})
    decisions, queue = cluster_covers(current, verified_history, vectors, scope['policy']['clip']['threshold'])
    for rid, decision in decisions.items():
        if 'historical_match' in decision:
            decision['historical_match'] = historical_ids[decision['historical_match']]
        if decision['status'] != 'review_pending':
            outcomes[rid] = {'intraday_removed': 'clip_intraday_removed',
                             'crossday_removed': 'clip_crossday_removed'}[decision['status']]
    queue = [{**row, 'model_fingerprint': fingerprints[row['id']], 'vector': vectors[row['id']]}
             for row in queue]
    return {'decisions': decisions, 'outcomes': outcomes, 'queue': queue, 'coverage': coverage,
            'hold_reasons': hold_reasons}


def prepare(root, folder, ledger, cache):
    verify('selection_sha256' not in ledger, '已有冻结周选集')
    records, outcomes = index_days(root, folder, ledger)
    previous, coverage = history(root, ledger)
    result = clip_queue(records, previous, coverage, cache, ledger['scope'])
    verify(set(result['outcomes']) | {r['id'] for r in result['queue']} == {r['id'] for r in records},
           '封面初筛未覆盖全周候选')
    result.update(scope_sha256=ledger['scope_sha256'], previous=ledger['scope']['previous'],
                  history_templates=previous, early_outcomes=outcomes)
    index = folder / 'weekly-media-index.json'
    if index.exists() and daily.load(index) != records:
        raise ValueError('周原始索引已冻结，不能覆盖')
    write(index, records)
    result['index_sha256'] = sha(index)
    path = folder / 'weekly-cover-dedup.json'
    if path.exists() and daily.load(path) != result:
        raise ValueError('联合审核队列已冻结，不能覆盖')
    write(path, result)
    ledger['cover_sha256'] = sha(path)
    ledger['phase'] = 'WEEKLY_REVIEW_PENDING'
    publish(folder, ledger)
    return {'review_count': len(result['queue']), 'history': result['coverage'], 'path': str(path),
            'review_certified': False}


def validate_visual(row, review, scope, folder):
    paths = [src['path'] for src in row['sources']]
    hashes = [src['sha256'] for src in row['sources']]
    verify(review.get('visually_inspected') is True and isinstance(review.get('reason'), str)
           and review['reason'].strip() and review.get('source_sha256s') == hashes
           and all(sha(path) == expected for path, expected in zip(paths, hashes)),
           '逐项视觉审核缺少原件绑定或实际依据')
    if row['kind'] == '视频':
        from .replica_cli import decode_video
        decode_video(paths[0])
        manifest = local_path(folder, folder / review['frame_manifest'])
        proof = daily.load(manifest)
        verify(sha(manifest) == review['frame_manifest_sha256'] and proof['source']['sha256'] == hashes[0]
               and proof.get('ad_id') == row['ad_id'] and proof.get('scope_sha256') == scope.get('scope_sha256')
               and [frame['fraction'] for frame in proof['frames']] == scope['policy']['clip']['frame_fractions']
               and all(sha(local_path(folder, folder / frame['path'])) == frame['sha256'] for frame in proof['frames']),
               '视频六帧凭证未绑定原件或哈希变化')
    else:
        verify(review.get('viewed_original_sha256s') == hashes, '多图存在未检查原件')
    validate_review(policy_scope(scope), review)
    validate_style(policy_scope(scope), review)
    if review['decision'] == 'keep':
        require_safe_admission(scope['policy']['content_safety'], review, hashes)
        language = review.get('language_tags')
        verify(isinstance(language, list) and len(language) == 1 and isinstance(language[0], str)
               and language[0].strip() and str(review.get('language_reason', '')).strip(),
               '实际主要文案与口播缺单一主语言证据')


def selected_card(row, review, rank):
    sources = row['sources']
    first = Path(sources[0]['path'])
    source_parent = Path(commonpath([str(Path(src['path']).parent) for src in sources]))
    detail = row['detail_url']
    return {**row, 'rank': rank, 'platform': row['os'], 'app_name': row['app'],
            'estimate_number': row['value'], 'impressions_estimate': row['estimate_raw'],
            'review': review, 'review_reason': review['reason'], 'review_method': 'weekly_joint_visual_review',
            'template_key': review['template']['key'], 'source_collection': str(source_parent),
            'source_sha256': sources[0]['sha256'], 'local_source': str(first.relative_to(source_parent)),
            'media_type': row['kind'], 'first_discovered_date': row['day'], 'detail_url': detail,
            'video_url': row.get('media_url') if row['kind'] == '视频' else None,
            'language': review['language_tags'],
            'image_files': [{'path': str(Path(src['path']).relative_to(source_parent)),
                             'sha256': src['sha256'], 'url': row['media_url'] or detail} for src in sources]
            if row['kind'] == '图片' else []}


def finalize(folder, ledger):
    if 'selection_sha256' in ledger:
        selection_path = folder / 'weekly-result.json'
        verify(sha(selection_path) == ledger['selection_sha256'], '冻结周选集变化')
        return daily.load(selection_path)
    scope = ledger['scope']
    path = folder / 'weekly-cover-dedup.json'
    verify(sha(path) == ledger['cover_sha256'], '封面比较证据变化')
    covers = daily.load(path)
    queue = {row['id']: row for row in covers['queue']}
    observations = folder / 'review_observations.json'
    if queue:
        observed = daily.load(observations)
        verify(observed['cover_sha256'] == ledger['cover_sha256'], '审核未绑定当前审核队列')
        reviews = {review['id']: review for review in observed['items']}
        verify(len(reviews) == len(observed['items']) and set(reviews) == set(queue), '逐项人工审核未覆盖队列')
    else:
        reviews = {}
    history_groups = defaultdict(set)
    for row in covers['history_templates']:
        history_groups[template_key(row, scope)].add(row['id'])
    kept, outcomes = [], dict(covers['outcomes'])
    hold_reasons = dict(covers.get('hold_reasons', {}))
    visual_scope = {**scope, 'scope_sha256': ledger['scope_sha256']}

    def verify_observation(row):
        validate_visual(row, reviews[row['id']], visual_scope, folder)

    with ThreadPoolExecutor(max_workers=4) as workers:
        list(workers.map(verify_observation, queue.values()))
    for rid, row in queue.items():
        review = reviews[rid]
        if review['decision'] != 'keep':
            outcomes[rid] = 'content_excluded' if review['decision'] == 'exclude' else 'content_held'
            if review['decision'] != 'exclude':
                hold_reasons[rid] = review['reason']
            continue
        if review['language_tags'] == ['待确认']:
            outcomes[rid] = 'content_held'
            hold_reasons[rid] = review['language_reason']
            continue
        template = review['template']
        reference = history_groups[template_key(row, scope)]
        compared = template['compared_ids']
        verify(len(set(compared)) == len(compared) and set(compared) <= reference
               and template.get('evidence', '').strip(), '模板证据未绑定冻结上次批次')
        if template.get('same_as') in reference and template['same_as'] in compared:
            outcomes[rid] = 'previous_template_removed'
        elif template.get('same_as'):
            raise ValueError('同模板结论引用了未比较的历史素材')
        elif (covers['coverage'] not in ('complete', 'baseline') or set(compared) != reference
              or template.get('uncertain') is not False or not template.get('key')):
            outcomes[rid] = 'previous_template_pending'
            hold_reasons[rid] = template['evidence']
        else:
            kept.append({**row, 'estimate_number': row['value'], 'template_key': template['key']})
    chosen, removed = representatives(kept, scope=policy_scope(scope))
    outcomes.update({row: 'template_variant_removed' for row in removed})
    outcomes.update({row['id']: 'selected' for row in chosen})
    items = [selected_card(row, reviews[row['id']], rank) for rank, row in enumerate(chosen, 1)]
    verify(sha(folder / 'weekly-media-index.json') == covers['index_sha256'], '原始周索引变化')
    index_rows = daily.load(folder / 'weekly-media-index.json')
    creative_rows = [{**{k: row[k] for k in ('id', 'day', 'ad_id', 'app', 'os', 'kind')},
                      'status': outcomes[row['id']],
                      **({'pending_reason': hold_reasons[row['id']]} if row['id'] in hold_reasons else {})}
                     for row in index_rows] + covers['early_outcomes']
    result = {'scope_sha256': ledger['scope_sha256'], 'history_coverage': covers['coverage'],
              'generated_at': datetime.now(TZ).isoformat(), 'previous': scope['previous'],
              'counts': dict(Counter(row['status'] for row in creative_rows)),
              'rows': creative_rows, 'items': items}
    write(folder / 'weekly-template-review.json', {'observations_sha256': sha(observations) if queue else None,
                                                   'removed': removed, 'coverage': covers['coverage']})
    selection_file = folder / 'weekly-result.json'
    if selection_file.exists():
        saved = daily.load(selection_file)
        result['generated_at'] = saved['generated_at']
        verify(result == saved, '已有周选集文件与恢复结果不同')
    else:
        write(selection_file, result)
    ledger.update(selection_sha256=sha(selection_file), phase='SYNC_PENDING')
    publish(folder, ledger)
    return result
