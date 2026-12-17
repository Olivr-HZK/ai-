"""Weekly-only original delivery, independent readback, and channel journals."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date
import hashlib
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from threading import local
from urllib.parse import parse_qs, urlsplit

from . import afizzy_daily_report as daily_report
from . import afizzy_wecom_report as wecom_report
from . import social_chat_browser_daily as daily
from . import social_chat_mixed_delivery as mixed
from .afizzy_attachment import ORIGINAL_ATTACHMENT_LIMIT, upload_for_ingestion, verify_ingestion_attachment
from .afizzy_table_context import digest
from .afizzy_weekly import BASELINE, PRESET_WINDOW, batch_dates, publish
from .afizzy_weekly_review import policy_scope, verify
from .guangdada_direct import sha, write
from .shared.config import project_env_values
from .social_chat_content_policy import USAGE_RISK_FIELD, require_safe_admission, resolve_usage_risk_field
from .social_chat_media_names import media_filename
from .social_chat_media_orientation import GENERIC_IMAGES, require_non_landscape
from .social_chat_template_fallback import download

CHANNEL_ENVS = {'feishu': 'AFIZZY_WEEKLY_FEISHU_CHAT_ID', 'wecom': 'AFIZZY_WEEKLY_WECOM_WEBHOOK'}
IMAGE_EXTENSION = {'JPEG': '.jpg', 'PNG': '.png', 'WEBP': '.webp', 'GIF': '.gif', 'AVIF': '.avif',
                   'BMP': '.bmp', 'TIFF': '.tiff'}


def bound_selection(folder, ledger, table):
    result = folder / 'weekly-result.json'
    verify(sha(result) == ledger['selection_sha256'], '已审核周选集变化')
    scope, selection = ledger['scope'], daily.load(result)
    target = scope['feishu']
    verify((target['app_token'], target['table_id'], target['schema_sha256'])
           == (table.app_token, table.table_id, table.schema_sha256)
           and selection['scope_sha256'] == ledger['scope_sha256'], '周选集或写入路由作用域不同')
    return selection


def rows_by_key(client, table):
    values = {}
    for row in client.listing(table.route + '/records'):
        key = daily.text_field(row['fields'].get('唯一键'))
        if key:
            verify(key not in values, '周表出现重复素材唯一键')
            values[key] = row
    return values


def readback(expected, row, attachment_field, token_receipts, card):
    mixed.verify([row], [expected], attachment_field)
    attachments = row['fields'][attachment_field]
    verify(len(attachments) == len(token_receipts), '附件读回数量不同')
    by_token = {item['file_token']: item for item in attachments}
    return [verify_ingestion_attachment(receipt, by_token[receipt['file_token']], source['path'])
            for receipt, source in zip(token_receipts, card['sources'])]


def sync(folder, ledger, table, *, client_factory=daily.Feishu, upload=upload_for_ingestion):
    result = bound_selection(folder, ledger, table)
    scope = ledger['scope']
    if ledger['phase'] in ('REPORT_PENDING', 'COMPLETED'):
        return load_delivery(folder, ledger)
    styles = policy_scope(scope)
    per_day = {day: [] for day in batch_dates(ledger)}
    source_suffixes = {}
    raw_only = scope.get('window_policy') == PRESET_WINDOW
    for card in result['items']:
        sources = card['sources']
        require_safe_admission(styles['content_safety_policy'], card['review'], [src['sha256'] for src in sources])
        for src in sources:
            geometry = require_non_landscape(src['path'], src['sha256'])
            if raw_only:
                verify(0 < Path(src['path']).stat().st_size <= ORIGINAL_ATTACHMENT_LIMIT, '原附件超过独立下载核验上限')
            suffix = Path(src['path']).suffix.lower()
            if suffix in GENERIC_IMAGES:
                suffix = IMAGE_EXTENSION.get(geometry.get('image_format'))
                verify(suffix, '通用图片扩展名缺已核验的实际格式')
            source_suffixes[src['path']] = suffix
        per_day[card['day']].append(card)
    client = client_factory()
    schema = client.listing(table.route + '/fields')
    names = table.validate_schema(schema, dict(daily.FIELDS + mixed.EXTRA_FIELDS + [(USAGE_RISK_FIELD, 3)]))
    resolve_usage_risk_field(schema)
    attachment_field = mixed.DEFAULT_ATTACHMENT_FIELD
    config = {'feishu': {**scope['feishu'], 'attachment_field_id': names[attachment_field]['field_id']},
              'content_safety_policy': styles['content_safety_policy']}
    existing = rows_by_key(client, table) if result['items'] else {}
    ledger['phase'] = 'VERIFY_PENDING'
    publish(folder, ledger)
    delivery = []
    for date_value, cards in per_day.items():
        day = folder / 'days' / date_value
        selection = {**styles, 'target_date': date_value, 'scope_sha256': ledger['scope_sha256'],
                     'attachment_field': attachment_field, 'generated_at': result['generated_at'],
                     'selected_count': len(cards), 'items': cards}
        selection_file = day / 'selection.json'
        if selection_file.exists():
            verify(daily.load(selection_file) == selection, '冻结日级选集变化')
        else:
            write(selection_file, selection)
        checked = []
        for card in cards:
            desired = mixed.fields(selection, card)
            # The review fixes one primary language, whose label can contain a slash.
            desired['文案语言'] = card['language']
            if scope.get('batch_scoped_record_keys'):
                desired['唯一键'] += '|' + scope['batch_id']
            key = desired['唯一键']
            directory = day / 'delivery' / digest(key)
            intent_file = directory / 'record-intent.json'
            prior = existing.get(key)
            # No initial attachment uploads when a manually created collision exists.
            verify(not prior or intent_file.exists(), '周表素材键碰到已有记录，请核对归属')
            upload_receipts = []
            for index, source in enumerate(card['sources'], 1):
                name = media_filename(date_value, card['rank'], card['app_name'],
                                      source_suffixes[source['path']],
                                      index if len(card['sources']) > 1 else None)
                receipt_path = directory / f'attachment-{index}.json'
                target_hash = hashlib.sha256(f'{table.app_token}\n{table.table_id}'.encode()).hexdigest()
                if receipt_path.exists():
                    verify(daily.load(receipt_path).get('target_sha256') == target_hash, '附件回执未绑定当前周表')
                receipt = upload(client, config, source['path'], source_sha256=source['sha256'], name=name,
                                 unique_key=key, receipt_path=receipt_path, variants_dir=directory / 'variants',
                                 review=card['review'], **({'original_only': True} if raw_only else {}))
                verify(receipt['target_sha256'] == target_hash, '附件上传目标不匹配')
                if raw_only:
                    verify(receipt['attachment']['sha256'] == source['sha256'], '周表只交付逐字节一致的原附件')
                upload_receipts.append(receipt)
            desired[attachment_field] = [{'file_token': receipt['file_token']} for receipt in upload_receipts]
            intent = {'scope_sha256': ledger['scope_sha256'], 'route': table.route,
                      'fields_sha256': digest(desired), 'key': key}
            if intent_file.exists():
                verify(daily.load(intent_file) == intent and prior, '已有入表意图结果未知，只核对原记录')
            else:
                verify(not search_key(client, table, key), '周表素材键已存在，请核对人工记录归属')
                write(intent_file, intent)
                client.call('POST', table.route + '/records', json={'fields': desired})
            # A new session performs an exact-key readback, independent of write response.
            independent = client_factory()
            matches = search_key(independent, table, key)
            verify(len(matches) == 1, '周表独立读回未找到唯一素材')
            row = matches[0]
            if prior:
                verify(prior['record_id'] == row['record_id'], '同一素材键的远端记录身份变化')
            attachments = readback(desired, row, attachment_field, upload_receipts, card)
            checked.append({'id': card['id'], 'key': key, 'record_id': row['record_id'],
                            'attachments': attachments, 'local_source_sha256': attachments[0]['local_source_sha256']})
        ids = [entry['record_id'] for entry in checked]
        verify(len(set(ids)) == len(checked), '多个选中素材写到同一条记录')
        observed = search_records(client_factory(), table, {'采集批次': ledger['scope_sha256'], '目标日期': date_value})
        scope_rows = {row['record_id']: daily.text_field(row['fields'].get('唯一键')) for row in observed}
        verify(len(scope_rows) == len(observed) and scope_rows == {row['record_id']: row['key'] for row in checked},
               '周表按批次和目标日的独立读回集合不一致')
        validation = {'date': date_value, 'route': table.route, 'scope_sha256': ledger['scope_sha256'],
                      'status': 'passed', 'remote_records': len(checked), 'scope_record_ids': sorted(scope_rows), 'files': checked}
        write(day / 'independent-readback.json', validation)
        receipt = {**{k: validation[k] for k in ('route', 'scope_sha256')}, 'status': 'complete',
                   'target_date': date_value, 'verified': len(checked), 'record_ids': ids,
                   'selection_sha256': sha(selection_file), 'validation_path': 'independent-readback.json',
                   'validation_sha256': sha(day / 'independent-readback.json')}
        write(day / 'sync-receipt.json', receipt)
        source_history = {card['id']: card for card in cards}
        proof = {'date': date_value, 'scope_sha256': ledger['scope_sha256'], 'route': table.route,
                 'validation_sha256': receipt['validation_sha256'],
                 'items': [{k: source_history[entry['id']][k] for k in
                            ('id', 'day', 'ad_id', 'app', 'os', 'app_id', 'sources', 'model_fingerprint', 'vector',
                             'proxy', 'template_key', 'review')} | {'record_id': entry['record_id']}
                           for entry in checked]}
        write(day / 'history.json', proof)
        ledger['verified_days'][date_value] = sha(day / 'history.json')
        publish(folder, ledger)
        for row in checked:
            verify(re.fullmatch(r'rec[A-Za-z0-9]+', row['record_id']), '远端记录 ID 不合法')
            reference = folder.parents[1] / 'source-admissions' / (row['record_id'] + '.json')
            binding = {'batch_id': scope['batch_id'], 'scope_sha256': ledger['scope_sha256'],
                       'date': date_value, 'route': table.route}
            if reference.exists():
                verify(daily.load(reference) == binding, '周复刻准入记录身份不同')
            else:
                write(reference, binding)
        delivery.append({'date': date_value, 'receipt_sha256': sha(day / 'sync-receipt.json'), **receipt})
    all_ids = [rid for item in delivery for rid in item['record_ids']]
    verify(len(all_ids) == len(set(all_ids)) == len(result['items']), '周交付记录集合不同')
    if scope.get('window_policy') == PRESET_WINDOW:
        batch_rows = search_records(client_factory(), table, {'采集批次':ledger['scope_sha256']})
        verify(len(batch_rows) == len(all_ids) and {row['record_id'] for row in batch_rows} == set(all_ids),
               '周表按原预设批次读回的完整记录集合不同')
    payload = {'scope_sha256': ledger['scope_sha256'], 'route': table.route, 'days': delivery,
               'verified_records': len(all_ids)}
    write(folder / 'weekly-sync-receipt.json', payload)
    ledger.update(phase='REPORT_PENDING', delivery_sha256=sha(folder / 'weekly-sync-receipt.json'))
    publish(folder, ledger)
    return payload


def search_records(client, table, fields):
    conditions = [{'field_name': name, 'operator': 'is', 'value': [value]} for name, value in fields.items()]
    results, cursors, cursor = [], set(), None
    while True:
        params = {'page_size': 100, 'text_field_as_array': 'true'}
        if cursor:
            params['page_token'] = cursor
        result = client.call('POST', table.route + '/records/search', params=params,
                             json={'filter': {'conjunction': 'and', 'conditions': conditions}})
        results.extend(daily.normalize_record_texts(row) for row in result.get('items', []))
        if not result.get('has_more'):
            break
        cursor = result.get('page_token')
        verify(cursor and cursor not in cursors, '独立读回分页没有推进')
        cursors.add(cursor)
    verify(all(all(daily.text_field(row['fields'].get(name)) == value for name, value in fields.items())
               for row in results), '远端独立读回偏离原查询条件')
    return results


def search_key(client, table, key):
    return search_records(client, table, {'唯一键': key})


def load_delivery(folder, ledger):
    path = folder / 'weekly-sync-receipt.json'
    verify(sha(path) == ledger['delivery_sha256'], '周入表回执变化')
    delivery = daily.load(path)
    verify(delivery['scope_sha256'] == ledger['scope_sha256']
           and [item['date'] for item in delivery['days']] == batch_dates(ledger), '入表未覆盖七日')
    ids = []
    for item in delivery['days']:
        day = folder / 'days' / item['date']
        verify(sha(day / 'sync-receipt.json') == item['receipt_sha256']
               and sha(day / 'selection.json') == item['selection_sha256']
               and sha(day / 'independent-readback.json') == item['validation_sha256'],
               '日级独立读回证据变化')
        files = daily.load(day / 'independent-readback.json')
        verify(files['status'] == 'passed' and files['route'] == delivery['route']
               and files['scope_sha256'] == delivery['scope_sha256']
               and files['remote_records'] == len(files['files']) == item['verified']
               and [row['record_id'] for row in files['files']] == item['record_ids'],
               '独立读回条目、表和数量不一致')
        ids.extend(row['id'] for row in files['files'])
    verify(len(set(ids)) == delivery['verified_records'] == len(ids), '周独立读回选中集合异常')
    return delivery


def verify_remote_attachments(folder, ledger, table, *, client_factory=daily.Feishu, fetch=download):
    synced = load_delivery(folder, ledger)
    verify(synced['route'] == table.route, '附件核验与原入表路由不同')
    binding = {'scope_sha256': ledger['scope_sha256'], 'route': table.route,
               'delivery_sha256': ledger['delivery_sha256']}
    directory = folder / 'attachment-download-readback'
    rows = [row for item in synced['days'] for row in
            daily.load(folder / 'days' / item['date'] / 'independent-readback.json')['files']]
    verify(len(rows) == synced['verified_records'], '附件核验记录覆盖不完整')
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    worker = local()

    def verify_record(row):
        record_id = row['record_id']
        verify(re.fullmatch(r'rec[A-Za-z0-9]+', record_id), '附件读回记录标识无效')
        attachments = row['attachments']
        verify(attachments and all(item['attachment_sha256'] == item['local_source_sha256']
                                   for item in attachments), '须下载校验实际上传的原附件')
        receipt = {**binding, 'record_id': record_id, 'attachments': attachments}
        saved = directory / (record_id + '.json')
        if saved.is_file():
            verify(daily.load(saved) == receipt, '已有原附件下载回执变化')
        else:
            if not hasattr(worker, 'client'):
                worker.client = client_factory()
                schema = worker.client.listing(table.route + '/fields')
                worker.field = table.validate_schema(schema, {mixed.DEFAULT_ATTACHMENT_FIELD: 17})[mixed.DEFAULT_ATTACHMENT_FIELD]
            client, field = worker.client, worker.field
            current = search_key(client, table, row['key'])
            verify(len(current) == 1 and current[0]['record_id'] == record_id, '原附件记录独立读回失败')
            actual = current[0]['fields'].get(field['field_name'], [])
            fields = ('file_token', 'name', 'size')
            verify([tuple(item[k] for k in fields) for item in actual] ==
                   [tuple(item[k] for k in fields) for item in attachments], '原附件读回标识、名称或大小有变化')
            with TemporaryDirectory(dir=directory) as temp:
                for index, item in enumerate(attachments):
                    target = Path(temp) / str(index)
                    fetch(client, ledger['scope'], field, record_id, item, target)
                    verify(target.stat().st_size == item['size'] and sha(target) == item['local_source_sha256'],
                           '飞书重新下载的附件大小或 SHA-256 与原件不同')
                    target.unlink()
            write(saved, receipt)
        return record_id, sha(saved), len(attachments)

    with ThreadPoolExecutor(max_workers=3) as executor:
        verified = list(executor.map(verify_record, rows))
    result = {**binding, 'status': 'passed', 'verified_records': len(rows),
              'verified_attachments': sum(count for _, _, count in verified),
              'receipt_sha256_by_record': {record: digest_value for record, digest_value, _ in verified}}
    path = folder / 'weekly-attachment-download-readback.json'
    if path.exists():
        verify(daily.load(path) == result, '逐附件下载总回执变化')
    else:
        write(path, result)
    return result


def report_endpoints(settings, values):
    key = settings.get('feishu_report_env_key', CHANNEL_ENVS['feishu'])
    verify(key in (CHANNEL_ENVS['feishu'], 'AFIZZY_ALERT_FEISHU_CHAT_ID'), '周报私密配置项不合法')
    return {CHANNEL_ENVS['feishu']: values.get(key, ''),
            CHANNEL_ENVS['wecom']: values.get(CHANNEL_ENVS['wecom'], '')}


def report_payload(folder, ledger, table):
    result = bound_selection(folder, ledger, table)
    verify(not result['counts'].get('previous_template_pending'), '上一次周批次历史有待核素材，正式周报告暂缓')
    verify(not result['counts'].get('content_held'), '仍有内容、语言或原件待核，正式周报告暂缓')
    delivery = load_delivery(folder, ledger)
    verified_ids = [row['id'] for item in delivery['days']
                    for row in daily.load(folder / 'days' / item['date'] / 'independent-readback.json')['files']]
    verify(delivery['route'] == table.route
           and set(verified_ids) == {r['id'] for r in result['items']}
           == {r['id'] for r in result['rows'] if r['status'] == 'selected'},
           '周报告、选集和新周表独立读回集合不同')
    scope = ledger['scope']
    per_day = Counter(row['day'] for row in result['rows'])
    same_preset = scope.get('window_policy') == PRESET_WINDOW
    if same_preset:
        verify(ledger['preset_collection'].get('unavailable', 0) == 0, '部分原件未取得，正式周报告暂缓')
        verify(dict(per_day) == ledger['preset_collection']['counts_by_date'], '预设全量原件计数与周报告不同')
        title = 'Afizzy 周采集 · 预设 30 天'
        report_anchor = scope['collection_label']
    else:
        verify(all(per_day[day] == ledger['collected_days'][day]['new'] for day in scope['days']), '广告上新统计与全量封账不同')
        start, end = (date.fromisoformat(scope['days'][index]).strftime('%m.%d') for index in (0, -1))
        title = (f'Afizzy 周采集 · 隔离验收小样 {start}' if scope.get('acceptance_sample_limit')
                 else f'Afizzy 周采集 · {start}–{end}')
        report_anchor = scope['days'][-1]
    stats = daily_report.aggregate(result['rows'], scope['policy']['report_products'], weekly=True)
    stats.update(target_date=report_anchor, verified_records=len(verified_ids),
                 marker=f'AFIZZY-WEEK-{scope["batch_id"]}-{ledger["scope_sha256"][:12]}',
                 history_status=result['previous']['status'])
    card = daily_report.build_card(stats, table.url, title=title)
    wecom = wecom_report.build_payload(stats, table.url, title=title) if 'wecom' in scope['report_channels'] else None
    if result['previous']['status'] == BASELINE:
        note = '仅统计本次单日验收小样' if scope.get('acceptance_sample_limit') else '首批基线 · 批次内去重'
        card['elements'].insert(-1, {'tag': 'div', 'text': {'tag': 'lark_md', 'content': note}})
        if wecom:
            content = wecom['markdown']['content']
            wecom['markdown']['content'] = content + '\n\n' + note
            verify(len(wecom['markdown']['content'].encode()) <= 4096, '企微周报告超过单条长度')
    return {'stats': stats, 'feishu': card, 'wecom': wecom}


def send_channel(folder, channel, endpoint, payload, approved, *, client_factory, post):
    destination_hash = hashlib.sha256(endpoint.encode()).hexdigest()
    verify(destination_hash == approved, '周报告目标与批准身份不符')
    if channel == 'wecom':
        url = urlsplit(endpoint)
        verify(url.scheme == 'https' and url.netloc == 'qyapi.weixin.qq.com'
               and url.path == '/cgi-bin/webhook/send' and parse_qs(url.query).get('key') and not url.fragment,
               '企微周目标不合法')
    else:
        verify(re.fullmatch(r'oc_[A-Za-z0-9]+', endpoint), '飞书周目标不合法')
    directory = folder / 'report' / channel
    receipt_file, intent_file = directory / 'receipt.json', directory / 'send-intent.json'
    binding = {'marker': payload['stats']['marker'], 'payload_sha256': digest(payload[channel]),
               'destination_sha256': destination_hash}
    if receipt_file.exists():
        receipt = daily.load(receipt_file)
        verify(all(receipt[key] == value for key, value in binding.items())
               and receipt['status'] == 'sent', '周报告发送结果未知或回执变化，只核对原发送')
        return receipt
    verify(not intent_file.exists(), '周报告发送意图未核，只核对原发送')
    write(intent_file, binding)
    try:
        if channel == 'feishu':
            # Feishu's UUID supplies additional remote idempotency. Local unknowns still never resend.
            value = client_factory().call('POST', 'im/v1/messages', params={'receive_id_type': 'chat_id'},
                                          json={'receive_id': endpoint, 'msg_type': 'interactive',
                                                'content': json.dumps(payload[channel], ensure_ascii=False),
                                                'uuid': digest(binding)[:50]})
            verify(isinstance(value.get('message_id'), str) and value['message_id'].startswith('om_'), '缺飞书消息确认')
            info = {'message_id': value['message_id']}
            if value.get('chat_id'):
                verify(value['chat_id'] == endpoint, '飞书发送响应的群身份不一致')
                info['post_response_chat_verified'] = True
            if value.get('chat_id') and value.get('body', {}).get('content'):
                daily_report.verify_message(value, {'message_id': value['message_id'], 'chat_id': endpoint},
                                            payload[channel])
                info['post_response_content_verified'] = True
        else:
            response = post(endpoint, json=payload[channel], timeout=30, allow_redirects=False)
            code = response.json()['errcode']
            verify(response.status_code == 200 and type(code) is int and code == 0, '企微未确认接受')
            info = {'http_status': 200, 'errcode': 0}
    except Exception as error:
        write(receipt_file, {**binding, 'status': 'unknown', 'error_type': type(error).__name__})
        raise ValueError(channel + ' 周报告发送未确认，只核对原发送') from None
    receipt = {**binding, 'status': 'sent', **info}
    write(receipt_file, receipt)
    return receipt


def report(folder, ledger, table, settings, *, client_factory=daily.Feishu, post=None, values=None):
    payload = report_payload(folder, ledger, table)
    if ledger['scope'].get('window_policy') == PRESET_WINDOW:
        verify_remote_attachments(folder, ledger, table, client_factory=client_factory)
    file = folder / 'report/payload.json'
    if file.exists():
        verify(daily.load(file) == payload, '周报告 payload 已冻结')
    else:
        write(file, payload)
    channels = ledger['scope']['report_channels']
    approved = ledger['scope'].get('report_destination_sha256', {})
    verify(channels and settings.get('report_destination_sha256') == approved, '周报告没有冻结的授权渠道及目的地')
    if values is None:
        values = report_endpoints(settings, project_env_values())
    if post is None:
        import requests
        post = requests.post
    receipts, pending = {}, []
    for channel in channels:
        try:
            receipts[channel] = send_channel(folder, channel, values.get(CHANNEL_ENVS[channel], ''),
                                             payload, approved.get(channel), client_factory=client_factory, post=post)
        except ValueError as error:
            pending.append(str(error))
    if not pending:
        ledger.update(phase='COMPLETED', report_receipts=receipts)
        publish(folder, ledger)
    return {'status': ledger['phase'], 'receipts': receipts, 'pending': pending}
