"""Validated mixed-media delivery and authorized Feishu synchronization."""
from __future__ import annotations
from ua_workflows.collection_runtime import collection_phase
import argparse
import hashlib
import html
import json
import math
import mimetypes
import os
import re
import uuid
from pathlib import Path
from ua_workflows import social_chat_browser_daily as daily
from ua_workflows import social_chat_mixed_window as window
from ua_workflows.social_chat_attachments import DEFAULT_ATTACHMENT_FIELD, LEGACY_ATTACHMENT_FIELDS, configured_name, resolve_field
from ua_workflows.social_chat_content_policy import (
    USAGE_RISK_FIELD, resolve_usage_risk_field, usage_risk_fields, uses_risk_labels,
)

EXTRA_FIELDS = [('素材类型', 3), ('图片链接', 15), (DEFAULT_ATTACHMENT_FIELD, 17), ('风格标签', 4)]


def extra_fields(selection):
    return [(selection.get('attachment_field', n) if n == DEFAULT_ATTACHMENT_FIELD else n, k)
            for n, k in EXTRA_FIELDS if n != '风格标签' or selection.get('style_tagging') is not None]

def options(value):
    values = value if isinstance(value, list) else [value]
    return list(dict.fromkeys(p.strip() for v in values for p in re.split(r'[/、,，;；\n]+', str(v or '')) if p.strip()))


def is_daily_row(row, target=None):
    """Only this automatic source may be updated or retired by daily runs."""
    f = row['fields']
    return (daily.text_field(f.get('平台')) == '广大大'
            and daily.text_field(f.get('来源')) == '每日最新'
            and (target is None or daily.text_field(f.get('目标日期')) == target))


def guard_manual_collisions(existing, desired):
    for fields in desired:
        row = existing.get(fields['唯一键'])
        window.require(row is None or is_daily_row(row), 'Automatic key collides with protected manual/external record')


def fields(selection, card):
    image = card['media_type'] == '图片'
    # Reuse common business fields, then replace the media-specific wording/link.
    common = daily.record_fields(selection, {**card, 'video_url': card.get('video_url') or card.get('external_url') or card['detail_url']})
    common['素材类型'] = card['media_type']
    common['投放地区'] = options(card.get('regions', []))
    common['投放渠道'] = options(card.get('channel', ''))
    common['文案语言'] = options(card.get('language', ''))
    if selection.get('style_tagging') is not None:
        from ua_workflows.social_chat_style_tags import validate_style
        common['风格标签'] = validate_style(selection, card.get('review', {}))
        common['审核说明'] += '；风格依据：' + card['review']['style_reason']
    if image:
        common['视频链接'] = None
        common['图片链接'] = {'text': '查看原图', 'link': card['image_files'][0]['url']}
        common['非真人口播判断'] = '不适用（静态图片）'
        common['审核方式'] = 'original_image；全部原图已查看'
    else:
        common['图片链接'] = None
        # YouTube-resolved media keeps the observed original external URL.
        url = card.get('video_url') or card.get('external_url')
        if not url:
            externals = card.get('links') or card.get('observed_external_links') or []
            url = next((x.get('href') if isinstance(x, dict) else x for x in externals if 'youtu' in str(x)), None)
        common['视频链接'] = {'text': '查看视频来源', 'link': url} if url else None
    common[selection.get('attachment_field', DEFAULT_ATTACHMENT_FIELD)] = []
    common.update(usage_risk_fields(selection.get('content_safety_policy'), card))
    if selection.get('recommendation_policy') and ('推荐分' in card or '推荐理由' in card):
        from ua_workflows.afizzy_recommender import recommendation_fields
        common.update(recommendation_fields(card))
    return common

def verify(rows, desired, attachment_field=DEFAULT_ATTACHMENT_FIELD):
    by_key = {}
    kinds = dict(daily.FIELDS + EXTRA_FIELDS + [(n, 17) for n in LEGACY_ATTACHMENT_FIELDS] + [(attachment_field, 17)])
    kinds[USAGE_RISK_FIELD] = 3
    kinds.update({'推荐分': 2, '推荐理由': 1})
    for row in rows:
        key = daily.text_field(row['fields'].get('唯一键'))
        if key:
            window.require(key not in by_key, 'Duplicate remote unique key')
            by_key[key] = row['fields']
    for expected in desired:
        actual = by_key.get(expected['唯一键'], {})
        for name, value in expected.items():
            got = actual.get(name)
            kind = kinds[name]
            if name == daily.SOURCE_LINK_FIELD:
                same = bool(daily.source_link_url(value)) and daily.source_link_url(got) == value
            elif kind in (1, 3):
                same = daily.text_field(got) == value
            elif kind == 4:
                same = sorted(got or []) == sorted(value)
            elif kind == 15:
                same = not got if value is None else isinstance(got, dict) and got.get('link') == value['link']
            elif kind == 17:
                same = {x['file_token'] for x in (got or [])} == {x['file_token'] for x in value}
                same = same and all(x.get('size', 0) > 0 for x in (got or []))
            elif name == '推荐分':
                try:
                    same = abs(float(got) - value) < 1e-6
                except (TypeError, ValueError):
                    same = False
            elif kind == 2:
                try:
                    same = math.isfinite(float(got)) and math.isclose(float(got), value, rel_tol=1e-12)
                except (TypeError, ValueError):
                    same = False
            else:
                same = got is value
            window.require(same, f'Remote mismatch: {name} / {expected["唯一键"]}')


class AttachmentUploadError(ValueError):
    def __init__(self, response):
        self.response = response
        super().__init__(f'Attachment upload failed: HTTP {response["http_status"]}, '
                         f'code={response.get("code")}, request_id={response.get("request_id")}, '
                         f'log_id={response.get("log_id")}')


def upload_media(client, config, path, name, *, max_bytes=None):
    """Return the attachment token and the identifiers needed for reconciliation."""
    with path.open('rb') as f:
        size = os.fstat(f.fileno()).st_size
        if max_bytes is not None and not 0 < size <= max_bytes:
            raise ValueError('Attachment size outside the single-upload limit')
        response = client.session.post('https://open.feishu.cn/open-apis/drive/v1/medias/upload_all',
            data={'file_name': name, 'parent_type': 'bitable_file', 'parent_node': config['feishu']['app_token'], 'size': str(size)},
            files={'file': (name, f, mimetypes.guess_type(name)[0] or 'application/octet-stream')}, timeout=180)
    evidence = {'http_status': response.status_code}
    for header, key in (('X-Request-Id', 'request_id'), ('X-Tt-Logid', 'log_id')):
        if response.headers.get(header):
            evidence[key] = response.headers[header]
    try:
        body = response.json()
    except ValueError:
        raise AttachmentUploadError(evidence) from None
    code = body.get('code') if isinstance(body, dict) else None
    if type(code) is int:
        evidence['code'] = code
    data = body.get('data') if isinstance(body, dict) else None
    token = data.get('file_token') if isinstance(data, dict) else None
    if 200 <= response.status_code < 300 and evidence.get('code') == 0 and isinstance(token, str) and token:
        return {**evidence, 'file_token': token}
    raise AttachmentUploadError(evidence)


def upload(client, config, path, name):
    return upload_media(client, config, path, name)['file_token']


def upload_selected(client, config, path, *, target_date, sequence, advertiser, source_sha256, cache, part=None, review=None):
    """Reusable by plugin handoff and mixed daily delivery; cache includes the filename."""
    from ua_workflows.social_chat_media_names import media_filename
    path = Path(path)
    window.require(window.sha(path) == source_sha256, 'Media changed before upload')
    from ua_workflows.social_chat_content_policy import require_safe_admission
    require_safe_admission(config.get('content_safety_policy'), review, [source_sha256], allow_subset=True)
    from ua_workflows.social_chat_media_orientation import require_non_landscape
    orientation = require_non_landscape(path, source_sha256)
    name = media_filename(target_date, sequence, advertiser, path.suffix, part)
    key = config['feishu']['app_token'] + '|' + source_sha256 + '|' + name
    if key not in cache:
        token = upload(client, config, path, name)
        cache[key] = {'file_token': token, 'sha256': source_sha256, 'size': path.stat().st_size, 'name': name,
                      'orientation': orientation}
    saved = cache[key]
    window.require(saved.get('name') == name and saved.get('sha256') == source_sha256
                   and saved.get('size') == path.stat().st_size and saved.get('file_token'), 'Named attachment cache mismatch')
    return {'file_token': saved['file_token'], 'name': name, 'size': saved['size']}


def verify_attachment_names(rows, expected, attachment_field=DEFAULT_ATTACHMENT_FIELD):
    """expected maps record unique key to its selected named attachment receipts."""
    by_key = {daily.text_field(row['fields'].get('唯一键')): row['fields'] for row in rows}
    for key, desired in expected.items():
        actual = by_key.get(key, {})
        found = {item['file_token']: item for item in (actual.get(attachment_field) or [])}
        for item in desired:
            got = found.get(item['file_token'], {})
            window.require(got.get('name') == item['name'] and got.get('size') == item['size'],
                           'Remote attachment name/size mismatch: ' + key)


def delivery(base, result, candidates):
    out = base / 'delivery'; out.mkdir(exist_ok=True)
    daily.save(out / 'all_candidates.json', candidates)
    daily.save(out / 'selection.json', result)
    cards = []
    for c in result['items']:
        root = Path(c['source_collection']); ad = c['ad_id']; media_dir = out / 'media'; media_dir.mkdir(exist_ok=True)
        paths = [(root / i['path'], i['format'].lower()) for i in c['image_files']] if c['media_type'] == '图片' else [(root / c['local_source'], 'mp4')]
        links = []
        for n, (source, ext) in enumerate(paths, 1):
            target = media_dir / f'{c["task_id"]}-{ad}-{n}.{ext}'
            if not target.exists(): os.link(source, target)
            window.require(window.sha(source) == window.sha(target), 'Delivery media hash mismatch')
            links.append('media/' + target.name)
        if c['media_type'] == '图片':
            media = ''.join(f'<img loading="lazy" src="{html.escape(p)}">' for p in links)
        else:
            frame = daily.load(root / f'evidence/frames/{ad}/manifest.json')['frames'][0]
            source_poster = root / frame['path']
            poster = media_dir / f'{c["task_id"]}-{ad}-poster.png'
            if not poster.exists(): os.link(source_poster, poster)
            window.require(window.sha(poster) == frame['sha256'], 'Delivery poster changed')
            media = f'<video controls preload="none" poster="media/{poster.name}" src="{html.escape(links[0])}"></video>'
        style_text = ''
        if result.get('style_tagging') is not None:
            from ua_workflows.social_chat_style_tags import validate_style
            tags = validate_style(result, c.get('review', {}))
            style_text = '<p>风格：' + html.escape('、'.join(tags)) + '</p>'
        cards.append(f'<article>{media}<h3>{html.escape(c["app_name"])}</h3><p>{c["platform"]} · {c["media_type"]} · 展示估值 {html.escape(str(c["impressions_estimate"]))}</p>{style_text}<p>{html.escape(c["app_id"])}</p><a href="{html.escape(c["detail_url"])}" target="_blank">广大大详情</a></article>')
    counts = result['counts']
    from ua_workflows.social_chat_ranking import label as ranking_label
    ranking_text = ranking_label(result.get('ranking'))
    page = '<!doctype html><html lang="zh"><meta charset="utf-8"><title>竞品素材精选</title><style>body{background:#f4f5f7;color:#20252d;font:16px system-ui;margin:32px}main{display:grid;grid-template-columns:repeat(auto-fill,minmax(270px,1fr));gap:20px}article{background:white;border-radius:14px;padding:16px;overflow:hidden}img,video{width:100%;height:350px;object-fit:contain;background:#111;border-radius:8px}p{overflow-wrap:anywhere}</style>'
    page += f'<h1>{result["target_date"]} 竞品素材 · 展示估值{ranking_text}</h1><p>21项全部完成；视频 {counts.get("视频_new", 0)} 条，图片 {counts.get("图片_new", 0)} 条；可用 {counts["eligible"]} 条，入选 {counts["selected"]} 条。重投排除 {counts.get("relaunch", 0)} 条，真人口播排除 {counts.get("exclude", 0)} 条，无法获取 {counts.get("unavailable", 0)} 条；另{counts.get("out_of_scope_playable", 0)}条试玩不在本次范围。视频为六帧画面初筛，未完整审听。</p><main>' + ''.join(cards) + '</main></html>'
    (out / 'index.html').write_text(page)
    from ua_workflows.social_chat_selected_package import package_selection
    package = package_selection(base, result, out)
    if package['status'] == 'packaged':
        from urllib.parse import quote
        link = '<p><a download href="' + quote(Path(package['path']).name) + '">下载本日入选素材ZIP（' + str(package['selected']) + '条）</a></p>'
        (out / 'index.html').write_text(page.replace('<main>', link + '<main>', 1))
    return out


def sync(run_dir, config, client=None, apply=False):
    base = Path(run_dir).resolve()
    result = window.select(base, config)  # Always revalidate actual evidence.
    from ua_workflows.social_chat_content_policy import validate_selection_safety
    policy = config.get('content_safety_policy')
    validate_selection_safety(policy, result)
    if uses_risk_labels(policy):
        result['content_safety_policy'] = policy
    from ua_workflows.social_chat_media_orientation import inspect_media
    orientation_checks = []
    for card in result['items']:
        root = Path(card['source_collection'])
        sources = [(root / i['path'], i['sha256']) for i in card['image_files']] if card['media_type'] == '图片' else [(root / card['local_source'], card['source_sha256'])]
        orientation_checks.append({'ad_id': card['ad_id'], 'evidence': [inspect_media(p, s) for p,s in sources]})
    daily.save(base / 'orientation-before-ingestion.json', {'checkpoint': 'before_ingestion', 'items': orientation_checks})
    window.require(all(item['evidence'] and all(e['status'] == 'eligible' for e in item['evidence']) for item in orientation_checks),
                   'Landscape or unverified media dimensions before ingestion')
    if apply:
        client = client or daily.Feishu()
        schema = client.listing(daily.table_route(config) + '/fields')
        attachment_field = resolve_field(config, schema)['field_name']
        if uses_risk_labels(policy):
            resolve_usage_risk_field(schema)
    else:
        attachment_field = configured_name(config)
    result['attachment_field'] = attachment_field
    frozen = daily.load(base / 'scope.json') if (base / 'scope.json').exists() else {}
    recommendation = frozen.get('recommendation_policy') or result.get('recommendation_policy')
    supplied = any('推荐分' in card or '推荐理由' in card for card in result['items'])
    if supplied and not recommendation and not frozen:
        recommendation = config.get('recommendation_policy')
    if recommendation:
        result['recommendation_policy'] = recommendation
        if apply:
            from ua_workflows.afizzy_recommender import resolve_recommendation_fields
            resolve_recommendation_fields(schema, recommendation.get('field_ids'))
    candidates = daily.load(base / 'all_candidates.json')
    out = delivery(base, result, candidates)
    desired = [fields(result, c) for c in result['items']]
    if recommendation and desired:
        if supplied:
            window.require(all('推荐分' in f and '推荐理由' in f for f in desired), 'Partial recommendations')
        elif apply:
            from ua_workflows.afizzy_recommender import plan_recommendations
            targets = []
            for f, card in zip(desired, result['items']):
                paths = ([i['path'] for i in card['image_files']] if card['media_type'] == '图片'
                         else [card['local_source']])
                sizes = [(Path(card['source_collection']) / p).stat().st_size for p in paths]
                targets.append({**f, 'source_attachment_sizes': sizes, 'platform': card.get('platform'),
                                'proxy_sha256': card.get('proxy_sha256')})
            plan = plan_recommendations(client, daily.table_route(config), schema, result, targets)
            for f in desired:
                f.update(plan[f['唯一键']])
    from ua_workflows import social_chat_meme_style as meme
    if apply and any(meme.LABEL in field.get(meme.STYLE_FIELD, []) for field in desired):
        meme.resolve_field(schema)
    daily.save(base / 'feishu-pending.json', {'target_date': result['target_date'], 'records': desired})
    if not apply:
        return {'status': 'prepared', 'selected': len(desired), 'delivery': str(out)}
    client = client or daily.Feishu()
    daily.provision(config, client)
    route = daily.table_route(config)
    actual_fields = {x['field_name']: x for x in client.listing(route + '/fields')}
    required_extra = extra_fields(result)
    for name, kind in required_extra:
        if name not in actual_fields:
            client.call('POST', route + '/fields', json={'field_name': name, 'type': kind})
        else:
            window.require(actual_fields[name]['type'] == kind, 'Unexpected field type: ' + name)
    confirmed = {x['field_name']: x['type'] for x in client.listing(route + '/fields')}
    window.require(all(confirmed.get(n) == k for n, k in required_extra), 'Mixed field readback mismatch')
    all_rows = client.listing(route + '/records')
    existing = {}
    for row in all_rows:
        key = daily.text_field(row['fields'].get('唯一键'))
        if key:
            window.require(key not in existing, 'Duplicate remote unique key')
            existing[key] = row
    guard_manual_collisions(existing, desired)
    receipt_path = base / 'attachment-uploads.json'
    cache = daily.load(receipt_path) if receipt_path.exists() else {}
    named_attachments = {}
    for sequence, (card, f) in enumerate(zip(result['items'], desired), 1):
        root = Path(card['source_collection'])
        image = card['media_type'] == '图片'
        sources = [(root / i['path'], i['sha256'], i['format'].lower()) for i in card['image_files']] if image else [(root / card['local_source'], card['source_sha256'], 'mp4')]
        tokens = []
        for n, (path, digest, ext) in enumerate(sources, 1):
            named = upload_selected(client, config, path, target_date=result['target_date'], sequence=sequence,
                advertiser=card['app_name'], source_sha256=digest, cache=cache, part=n if len(sources) > 1 else None,
                review=card.get('review'))
            daily.save(receipt_path, cache)
            named_attachments.setdefault(f['唯一键'], []).append(named)
            tokens.append({'file_token': named['file_token']})
        f[attachment_field] = tokens
    daily.save(base / 'feishu-payload.json', {'records': desired})
    creates = [{'fields': f} for f in desired if f['唯一键'] not in existing]
    updates = [{'record_id': existing[f['唯一键']]['record_id'], 'fields': f} for f in desired if f['唯一键'] in existing]
    for start in range(0, len(creates), 100):
        chunk = creates[start:start + 100]; digest = hashlib.sha256(json.dumps(chunk, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        client.call('POST', route + '/records/batch_create', params={'client_token': str(uuid.UUID(hex=digest[:32], version=4))}, json={'records': chunk})
    for start in range(0, len(updates), 100):
        client.call('POST', route + '/records/batch_update', json={'records': updates[start:start + 100]})
    verified = client.listing(route + '/records'); verify(verified, desired, attachment_field)
    verify_attachment_names(verified, named_attachments, attachment_field)
    keys = {f['唯一键'] for f in desired}
    retire = [{'record_id': r['record_id'], 'fields': {'当前入选': False}} for r in verified if is_daily_row(r, result['target_date']) and r['fields'].get('当前入选') is True and daily.text_field(r['fields'].get('唯一键')) not in keys]
    for start in range(0, len(retire), 100):
        client.call('POST', route + '/records/batch_update', json={'records': retire[start:start + 100]})
    reader = daily.Feishu() if recommendation and desired else client
    final = reader.listing(route + '/records')
    verify(final, desired, attachment_field)
    verify_attachment_names(final, named_attachments, attachment_field)
    daily.save(base / 'attachment-name-readback.json', {'verified': True, 'records': named_attachments})
    active = [r for r in final if is_daily_row(r, result['target_date']) and r['fields'].get('当前入选') is True]
    window.require(len(active) == len(keys) and {daily.text_field(r['fields'].get('唯一键')) for r in active} == keys, 'Remote active set mismatch')
    report = {'status': 'synced', 'created': len(creates), 'updated': len(updates), 'retired': len(retire), 'verified_active': len(active), 'attachment_names_verified': True, 'url': daily.table_url(config)}
    daily.save(base / 'feishu-sync.json', report)
    from collections import Counter
    daily.save(base / 'summary.json', {'producer': result['producer'], 'target_date': result['target_date'], 'feishu_written': True, 'ranking_computed': True, 'ranking': result.get('ranking'), 'combined_platform_tasks': result['task_count'], 'combined_target_videos': len(candidates), 'combined_counts': dict(Counter(c['decision'] for c in candidates)), 'out_of_scope_playable': result['counts'].get('out_of_scope_playable', 0), 'counts': result['counts'], 'feishu': report})
    return report


def main():
    p = argparse.ArgumentParser(description=__doc__);p.add_argument('--run-dir', required=True);p.add_argument('--apply', action='store_true');a=p.parse_args()
    with collection_phase(a.run_dir, 'social_chat_mixed_delivery'):
        import fcntl
        with (Path(a.run_dir) / '.mixed-sync.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            from ua_workflows.social_chat_daily_state import tracked
            with tracked(a.run_dir, 'SYNC_PENDING' if a.apply else 'DELIVERY_PENDING'):
                print(json.dumps(sync(a.run_dir, daily.load(daily.CONFIG), apply=a.apply), ensure_ascii=False))

if __name__ == '__main__': main()
