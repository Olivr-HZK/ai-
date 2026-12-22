"""Copy main-table requests and verified attachment references into Imitator."""
from collections import Counter, defaultdict
from hashlib import sha256
from pathlib import Path
import argparse
import json
import os
import re
import time
from uuid import uuid4

from history import LANGUAGE_NAMES, state_receipts
from logo_requests import MAIN, POOL, PRODUCTS, RECORD, lock, private_save, record_route, strings, text

MAIN_FIELDS = ['广告主', '素材类型', '竞品素材（图片/视频/Playable）去除男频',
               '复刻需求类型', '复刻目标语言', '复刻附件', '复刻执行标识',
               '复刻执行进度', '复刻执行说明', '产品', '复刻任务ID']
POOL_FIELDS = ['需求标题', '主表记录ID', '需求键', '产品', '操作', '需求状态', '来源',
               '目标语言', '已完成语言', '复刻结果', 'Replica任务ID', '执行说明', '使用风险', '复刻说明']
MAIN_FILTER = {'conjunction': 'or', 'conditions': [
    {'field_name': field, 'operator': 'isNotEmpty', 'value': []}
    for field in ('复刻附件', '复刻需求类型', '复刻执行标识', '复刻任务ID')
]}
TRANSLATION_NAME = re.compile(r'_(?:translation|仅换口播)_([^.]+)\.(?:mp4|mov|webm|mkv)$', re.I)
REVIEW = {'高风险': '高', '待复查': '中', '未发现风险': '低'}
PROBLEM_STATES = {'failed', 'needs_review', 'source_failed', 'upload_unknown', 'logo_unknown',
                  'write_unknown', 'attachment_unknown', 'image_unknown'}


def scan(client, table, fields, filter_by=None):
    body = {'field_names': fields}
    if filter_by:
        body['filter'] = filter_by
    rows, cursors = {}, set()
    params = {'page_size': 300}
    while True:
        page = client.call('POST', record_route(table) + '/search', params=params, json=body)
        for entry in page.get('items') or []:
            rid = entry['record_id']
            if rid in rows or not RECORD.fullmatch(rid):
                raise ValueError('多维表格分页返回重复或无效记录')
            rows[rid] = entry
        if not page.get('has_more'):
            return rows
        cursor = page.get('page_token')
        if not cursor or cursor in cursors:
            raise ValueError('多维表格分页未继续')
        cursors.add(cursor)
        params['page_token'] = cursor


def files(value):
    return {a['file_token']: (a['name'], a['size']) for a in value or []
            if a.get('file_token') and a.get('name') and type(a.get('size')) is int}


def completed_languages(media, receipts):
    done = []
    for _, (name, _) in media.items():
        match = TRANSLATION_NAME.search(name)
        if match:
            language = LANGUAGE_NAMES.get(match[1].lower(), match[1])
            if language in LANGUAGE_NAMES.values() and language not in done:
                done.append(language)
    for _, state, _ in receipts:
        for receipt in state.get('attachment_receipts') or []:
            token = receipt.get('token')
            if token in media and media[token] == (receipt.get('name'), receipt.get('size')):
                language = LANGUAGE_NAMES.get(receipt.get('language'))
                if language and language not in done:
                    done.append(language)
    return done


def mirror_rows(row, receipts, existing):
    rid, f = row['record_id'], row['fields']
    media = files(f.get('复刻附件'))
    selected = f.get('产品') if f.get('产品') in PRODUCTS else ''
    # The original watcher predates the product field. Its frozen brand is the
    # evidence for historical Afizzy ownership after a source row is edited.
    by_product = defaultdict(list)
    for plan, state, stamp in receipts:
        product = plan.get('product') or plan.get('brand')
        if isinstance(product, str) and product.lower() in PRODUCTS and state.get('record_id') == rid:
            by_product[product.lower()].append((plan, state, stamp))
    history_product = next(iter(by_product)) if len(by_product) == 1 else ''
    current_product = selected or history_product
    evidence = defaultdict(dict)
    for product, attempts in by_product.items():
        for _, state, _ in attempts:
            own_tokens = [state.get('feishu_token')]
            own_tokens.extend(a.get('token') for a in state.get('attachment_receipts') or [])
            for token in own_tokens:
                if token in media:
                    evidence[product][token] = media[token]
    known_tokens = {token for group in evidence.values() for token in group}
    unassigned = {token: identity for token, identity in media.items() if token not in known_tokens}
    if unassigned:
        # Older manually-delivered records can have no product evidence.
        evidence[history_product or (selected if not by_product else '')].update(unassigned)
    products = list(dict.fromkeys([*by_product, *evidence, current_product]))
    results = []
    for product in products:
        attempts = by_product.get(product, [])
        attachments = evidence.get(product, {})
        if not product and not attachments and not attempts and any(
                default['fields'].get('来源') == '网页' for default in existing):
            continue
        if not attempts and not attachments and not media and not (
                f.get('复刻需求类型') or f.get('复刻执行标识') or f.get('复刻任务ID')):
            continue
        if not attempts and not attachments and media and not (
                product == current_product and selected and f.get('复刻需求类型')):
            continue
        prior = attempts[0][1] if attempts else {}
        job = prior.get('job_id') or (text(f.get('复刻任务ID')) if product == current_product else '')
        delivered = completed_languages(attachments, attempts)
        requested = [LANGUAGE_NAMES[code] for plan, _, _ in attempts
                     for code in plan.get('languages', []) if code in LANGUAGE_NAMES]
        if product == current_product:
            requested.extend(name for name in strings(f.get('复刻目标语言')) if name in LANGUAGE_NAMES.values())
        requested = list(dict.fromkeys([*requested, *delivered]))
        translating = bool(requested) or product == current_product and '替换语言' in strings(f.get('复刻需求类型'))
        stage = prior.get('stage', '')
        if stage in PROBLEM_STATES or (product == current_product and not stage
                                      and f.get('复刻执行进度') in ('失败', '需人工处理')):
            status = '需核对'
        elif attachments and (not translating or requested and set(requested) <= set(delivered)):
            status = '已完成'
        elif product:
            status = '沿原任务查询'
        else:
            status = '待补产品'
        patch = {'需求标题': text(f.get('广告主')) or rid, '主表记录ID': rid,
                 '需求键': f'{rid}:{product or "pending"}', '原素材': [rid],
                 '来源': '主表迁移', '操作': '换 Logo 并翻译' if translating else '换 Logo',
                 '需求状态': status}
        if product:
            patch['产品'] = product
        if requested:
            patch['目标语言'] = requested
        if delivered:
            patch['已完成语言'] = '、'.join(delivered)
        if job and re.fullmatch(r'[A-Za-z0-9_-]{1,100}', job):
            patch['Replica任务ID'] = job
        # A typed, independently tracked current request must keep its own job.
        notes = {'已完成': '已同步主表成品。', '待补产品': '等待主表补选产品。',
                 '沿原任务查询': '由主表监听领取和执行，需求池同步进度。',
                 '需核对': '主表原执行需要核对，保留已交付成品及原回执。'}
        patch['执行说明'] = notes[status]
        if not product and attachments:
            patch['执行说明'] += '历史记录未留存可核验的产品。'
        review_source = next((state for _, state, _ in attempts
                              if state.get('stage') == 'verified' and
                              (state.get('logo_usage_risk') or state.get('visual_review_message'))), {})
        risk = REVIEW.get(review_source.get('logo_usage_risk'))
        if risk:
            patch['使用风险'] = risk
        explanation = text(review_source.get('visual_review_message'))
        if explanation:
            patch['复刻说明'] = explanation
        results.append((patch, attachments))
    return results


def same_value(key, actual, intended):
    if key == '目标语言':
        return set(strings(actual)) == set(intended)
    if key == '复刻结果':
        return set(files(actual)) == {entry['file_token'] for entry in intended}
    return text(actual) == intended


def merge_existing(patch, attachments, current):
    fields = current['fields']
    patch = {key: val for key, val in patch.items() if key not in ('原素材', '来源', '需求标题', '主表记录ID')}
    originals = files(fields.get('复刻结果'))
    all_files = {**originals, **attachments}
    if originals != all_files:
        patch['复刻结果'] = [{'file_token': token} for token in all_files]
    for key in ('复刻说明', '使用风险'):
        if text(fields.get(key)):
            patch.pop(key, None)
    target = list(dict.fromkeys([*strings(fields.get('目标语言')), *patch.get('目标语言', [])]))
    done = list(dict.fromkeys([*filter(None, text(fields.get('已完成语言')).split('、')),
                              *filter(None, patch.get('已完成语言', '').split('、'))]))
    if target:
        patch['目标语言'] = target
        patch['操作'] = '换 Logo 并翻译'
    if done:
        patch['已完成语言'] = '、'.join(done)
    if patch['需求状态'] == '已完成' and not set(target) <= set(done):
        patch['需求状态'] = fields.get('需求状态') if fields.get('需求状态') in ('待执行', '执行中') else '沿原任务查询'
    if (fields.get('需求状态') == '已取消' or fields.get('来源') == '网页'
            and (patch['需求状态'] != '已完成' or not attachments
                 or fields.get('需求状态') in ('失败', '需核对'))):
        # Update a website request's state only when the matching main result
        # delivers its entire request. Keep manual holds and cancellations.
        for key in ('需求状态', '执行说明', 'Replica任务ID'):
            patch.pop(key, None)
    if fields.get('Replica任务ID') and not patch.get('Replica任务ID'):
        patch.pop('Replica任务ID', None)
    return {key: value for key, value in patch.items() if not same_value(key, fields.get(key), value)}


def plan(main, pool, runtime, held):
    grouped = defaultdict(list)
    by_key = defaultdict(list)
    for entry in pool.values():
        f = entry['fields']
        grouped[text(f.get('主表记录ID'))].append(entry)
        by_key[text(f.get('需求键'))].append(entry)
    planned, duplicates, claimed = [], [], set()
    for rid, entry in main.items():
        existing = grouped[rid]
        rows = mirror_rows(entry, list(state_receipts(runtime, rid)), existing)
        for patch, attachments in rows:
            key = patch['需求键']
            if key in held:
                continue
            candidates = by_key[key]
            if len(candidates) > 1:
                duplicates.append(key)
                continue
            if not candidates and patch.get('产品') and len(rows) == 1:
                candidates = [old for old in by_key[rid+':pending']
                              if old['fields'].get('需求状态') == '待补产品'
                              and not files(old['fields'].get('复刻结果'))
                              and rid+':pending' not in held]
                if len(candidates) > 1:
                    duplicates.append(key)
                    continue
            current = candidates[0] if candidates else None
            if current:
                record_id = current['record_id']
                if record_id in claimed:
                    duplicates.append(key)
                    continue
                claimed.add(record_id)
                changed = merge_existing(patch, attachments, current)
                if changed:
                    planned.append({'key': key, 'record_id': record_id, 'fields': changed, 'media': attachments})
            else:
                if attachments:
                    patch['复刻结果'] = [{'file_token': token} for token in attachments]
                planned.append({'key': key, 'fields': patch, 'media': attachments})
    return planned, duplicates


def confirmed(item, row):
    if not row or row['record_id'] != item.get('record_id', row['record_id']):
        return False
    fields = row['fields']
    media = files(fields.get('复刻结果'))
    return (all(same_value(key, fields.get(key), val) for key, val in item['fields'].items() if key != '原素材')
            and all(token in media and tuple(identity) == media[token]
                    for token, identity in item['media'].items()))


def write_batch(client, journal_dir, batch, method):
    path = journal_dir/'pending'/f'{uuid4().hex}.json'
    private_save(path, batch)
    payload = [{'fields': entry['fields'], **({'record_id': entry['record_id']} if 'record_id' in entry else {})}
               for entry in batch]
    result = client.call('POST', record_route(POOL) + '/batch_' + method, json={'records': payload})
    rows = result.get('records') or []
    ids = [r['record_id'] for r in rows]
    if len(set(ids)) != len(batch):
        raise ValueError('飞书写回的数量与请求不一致')
    readback = client.call('POST', record_route(POOL) + '/batch_get', json={'record_ids': ids})
    by_key = {text(r['fields'].get('需求键')): r for r in readback.get('records') or []}
    if not all(confirmed(entry, by_key.get(entry['key'])) for entry in batch):
        raise ValueError('飞书需求或成品引用未完整读回')
    private_save(journal_dir/'confirmed'/path.name, [{'key': entry['key'],
                 'id': by_key[entry['key']]['record_id']} for entry in batch])
    path.unlink()


def run(client, state, runtime, *, dry_run=False, only=None):
    main = scan(client, MAIN, MAIN_FIELDS, MAIN_FILTER)
    if only:
        main = {rid: entry for rid, entry in main.items() if rid in only}
    journal = state/'queue'/'main-mirror'
    with lock(state/'queue'/'intake.lock'):
        pool = scan(client, POOL, POOL_FIELDS)
        by_key, keys_by_source = defaultdict(list), defaultdict(set)
        for old in pool.values():
            fields = old['fields']
            key = text(fields.get('需求键'))
            by_key[key].append(old)
            keys_by_source[text(fields.get('主表记录ID'))].add(key)
        held = set()
        for path in (journal/'pending').glob('*.json'):
            batch = json.loads(path.read_bytes())
            if all(len(by_key[entry['key']]) == 1 and confirmed(entry, by_key[entry['key']][0]) for entry in batch):
                if not dry_run:
                    private_save(journal/'confirmed'/path.name, [{'key': entry['key'],
                                 'id': by_key[entry['key']][0]['record_id']} for entry in batch])
                    path.unlink()
            else:
                held.update(entry['key'] for entry in batch)
        for rid in main:
            for key in {*keys_by_source[rid], *(rid+':'+p for p in PRODUCTS)}:
                prior = state/'queue'/'intents'/(sha256(key.encode()).hexdigest()+'.json')
                if prior.is_file() and json.loads(prior.read_bytes()).get('stage') == 'intent':
                    held.add(key)
        planned, duplicate = plan(main, pool, runtime, held)
        stats = {'main': len(main), 'pool_before': len(pool), 'pending': sorted(held), 'duplicates': duplicate,
                 'changes': dict(Counter('update' if 'record_id' in entry else 'create' for entry in planned)),
                 'planned_status': dict(Counter(entry['fields'].get('需求状态', '其他更新') for entry in planned)),
                 'attachment_references': sum(len(entry['media']) for entry in planned)}
        print(json.dumps(stats, ensure_ascii=False), flush=True)
        if dry_run:
            return
        for method in ('update', 'create'):
            subset = [entry for entry in planned if ('record_id' in entry) == (method == 'update')]
            for offset in range(0, len(subset), 40):
                batch = subset[offset:offset+40]
                write_batch(client, journal, batch, method)
                print(f'{method} verified {offset + len(batch)}/{len(subset)}', flush=True)
        private_save(journal/'status.json', {**stats, 'checked_at': time.time()})


def main():
    base = Path.home()/'oliver/afizzy-state/data'
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state', type=Path, default=base/'imitator')
    parser.add_argument('--main', type=Path, default=base/'replica-main-table-worker')
    parser.add_argument('--once', action='store_true')
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--record-id', action='append')
    args = parser.parse_args()
    from ua_workflows.social_chat_browser_daily import Feishu
    os.umask(0o077)
    with lock(args.state/'main-mirror.lock'):
        while True:
            try:
                run(Feishu(), args.state, args.main, dry_run=args.dry_run, only=args.record_id)
            except Exception as error:
                if args.once or args.dry_run or args.record_id:
                    raise
                print('主表需求同步暂缓', str(error), flush=True)
            if args.once or args.dry_run or args.record_id:
                return
            time.sleep(90)


if __name__ == '__main__':
    main()
