"""Feishu demand intake with source checks and durable write reconciliation."""
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
import fcntl
import json
import os
import re
import tempfile
import time

APP = 'Adz4bj9ECaCCJrsgkj7coheYn3c'
MAIN = 'tblwhAqPfQoBXK3Q'
POOL = 'tbl8BXEId5O16zue'
SOURCE = '竞品素材（图片/视频/Playable）去除男频'
POOL_URL = f'https://scnmrtumk0zm.feishu.cn/base/{APP}?table={POOL}'
PRODUCTS = ('afizzy', 'afmuse')
LANGUAGES = {
    '英语': 'en', '日语': 'ja', '德语': 'de', '法语': 'fr', '韩语': 'ko', '西班牙语': 'es',
    '葡萄牙语': 'pt', '意大利语': 'it', '土耳其语': 'tr', '俄语': 'ru', '印尼语': 'id', '阿拉伯语': 'ar', '中文': 'zh',
}
RECORD = re.compile(r'rec[A-Za-z0-9]+')
PROTECTED = {'需核对', '失败', '已取消'}


class RequestError(ValueError):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status


def text(value):
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return ''.join(x.get('text', '') for x in value if isinstance(x, dict))
    return ''


def strings(value):
    return [v for v in value if isinstance(v, str)] if isinstance(value, list) else [value] if isinstance(value, str) else []


def record_route(table):
    return f'bitable/v1/apps/{APP}/tables/{table}/records'


def private_save(path, data):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, delete=False) as writer:
        tmp = Path(writer.name)
        try:
            json.dump(data, writer, ensure_ascii=False, indent=2)
            writer.flush()
            os.fsync(writer.fileno())
            tmp.replace(path)
        finally:
            tmp.unlink(missing_ok=True)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


@contextmanager
def lock(path):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with path.open('a') as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        yield


class Requests:
    def __init__(self, root, client):
        self.root = Path(root)
        self.client = client

    def record(self, table, rid):
        if not RECORD.fullmatch(rid):
            raise RequestError('记录标识无效')
        if table == MAIN:
            p = self.client.call('POST', record_route(table) + '/batch_get',
                json={'record_ids': [rid]})
            rows = p.get('records') or []
            if len(rows) != 1 or rows[0].get('record_id') != rid:
                raise RequestError('原素材记录已变化或无权读取', 409)
            return rows[0]
        value = self.client.call('GET', f'{record_route(table)}/{rid}')['record']
        if value.get('record_id') != rid:
            raise RequestError('需求行身份不符', 409)
        return value

    def key_rows(self, rid):
        value = self.client.call('POST', record_route(POOL) + '/search', params={'page_size': 100},
            json={'filter': {'conjunction': 'and', 'conditions': [
                {'field_name': '主表记录ID', 'operator': 'is', 'value': [rid]}]}})
        if value.get('has_more'):
            raise RequestError('原素材需求过多，先核对记录', 409)
        return [r for r in value.get('items', []) if text(r['fields'].get('主表记录ID')) == rid]

    def put(self, rid, fields):
        return self.client.call('PUT', f'{record_route(POOL)}/{rid}', json={'fields': fields})

    @staticmethod
    def summary(row):
        f = row['fields']
        return {'id': row['record_id'], 'product': f.get('产品') or '',
                'languages': strings(f.get('目标语言')),
                'completed_languages': [name for name in text(f.get('已完成语言')).split('、') if name],
                'status': f.get('需求状态') or '需核对',
                'action': 'translation' if f.get('操作') == '换 Logo 并翻译' else 'logo',
                'job': text(f.get('Replica任务ID')), 'note': text(f.get('执行说明')),
                'risk': text(f.get('使用风险')), 'explanation': text(f.get('复刻说明')),
                'url': f'{POOL_URL}&record={row["record_id"]}'}

    def matching(self, source, product: str, key: str):
        rows = [r for r in self.key_rows(source) if text(r['fields'].get('需求键')) == key
                or r['fields'].get('产品') == product]
        if len(rows) > 1:
            raise RequestError('同素材同产品存在多条记录，需先核对', 409)
        return rows[0] if rows else None

    def intake(self, source, variants, user, *, origin='网页'):
        if origin not in ('网页', '主表迁移'):
            raise RequestError('请求来源不受支持')
        rid = source.get('_record_id', '')
        if not RECORD.fullmatch(rid) or not isinstance(variants, list) or not 1 <= len(variants) <= len(PRODUCTS):
            raise RequestError('请选择已核验的原视频和有效产品')
        normalized = {}
        for row in variants:
            if not isinstance(row, dict):
                raise RequestError('出片配置无效')
            product, action, languages = (row.get(k) for k in ('product', 'action', 'languages'))
            if (product not in PRODUCTS or product in normalized or action not in ('logo', 'translation')
                    or not isinstance(languages, list) or any(v not in LANGUAGES for v in languages)
                    or bool(languages) != (action == 'translation')):
                raise RequestError('每个产品只能配一组操作，翻译必须选择有效语言')
            normalized[product] = list(dict.fromkeys(languages))
        results = []
        for product, languages in normalized.items():
            with lock(self.root / 'intake.lock'):
                original = self.record(MAIN, rid)['fields']
                attachments = original.get(SOURCE) or []
                if len(attachments) != 1 or attachments[0].get('file_token') != source.get('_file_token'):
                    raise RequestError('飞书原视频与浏览中的归档不符，请刷新核对', 409)
                results.append(self._submit_one(source, product, languages, user, original, origin))
        return results

    def _submit_one(self, source, product, languages, user, original, origin):
        rid = source['_record_id']
        key = f'{rid}:{product}'
        for path in (self.root/'main-mirror'/'pending').glob('*.json'):
            batch = json.loads(path.read_bytes())
            if any(entry['key'].split(':', 1)[0] == rid for entry in batch):
                raise RequestError('这条素材的主表同步回执正在核对，请稍后查看需求池', 409)
        current = self.matching(rid, product, key)
        journal = self.root / 'intents' / (sha256(key.encode()).hexdigest() + '.json')
        prior = json.loads(journal.read_bytes()) if journal.is_file() else {}
        if prior.get('stage') == 'intent':
            saved = prior['fields']
            if not current or not self._matches(current, saved):
                raise RequestError('上次飞书写入回执待核对，已拦截重复提交', 409)
            private_save(journal, {**prior, 'stage': 'confirmed', 'record_id': current['record_id']})
        placeholders = []
        if not current:
            placeholders = [r for r in self.key_rows(rid)
                            if text(r['fields'].get('需求键')) == rid + ':pending'
                            and r['fields'].get('需求状态') == '待补产品' and not r['fields'].get('产品')]
            if len(placeholders) > 1:
                raise RequestError('存在多个待选产品占位，请核对原需求', 409)
        if current:
            existing = strings(current['fields'].get('目标语言'))
            if set(languages) <= set(existing):
                return {**self.summary(current), 'reused': True}
            if current['fields'].get('需求状态') in PROTECTED:
                raise RequestError('原需求需人工核对，保留原任务', 409)
            merged = list(dict.fromkeys([*existing, *languages]))
            fields = {'目标语言': merged, '操作': '换 Logo 并翻译'}
            old_status = current['fields'].get('需求状态')
            if old_status == '已完成':
                fields['需求状态'] = '待执行'
        else:
            same_main = (original.get('产品') or 'afizzy') == product and (
                bool(original.get('复刻执行标识')) or bool(original.get('复刻附件')))
            fields = {'需求标题': source['name'], '主表记录ID': rid, '原素材': [rid], '需求键': key,
                      '产品': product, '目标语言': languages,
                      '操作': '换 Logo 并翻译' if languages else '换 Logo',
                      '需求状态': '沿原任务查询' if same_main else '待执行',
                      '来源': origin, '提交人': str(user.get('display_name') or 'Guru 成员')[:100],
                      '执行说明': '优先核对主表已有执行，保留原任务和成品。' if same_main else '网页已登记。需求池开始领取后才会启动 Replica。'}
            if placeholders:
                current = placeholders[0]
        intent = {'stage': 'intent', 'at': time.time(), 'key': key, 'fields': fields}
        private_save(journal, intent)
        try:
            if current:
                self.put(current['record_id'], fields)
            else:
                self.client.call('POST', record_route(POOL), json={'fields': fields})
        except Exception:
            # Bitable may have applied the request even when the transport failed.
            pass
        verified = self.matching(rid, product, key)
        if not verified or not self._matches(verified, fields):
            raise RequestError('飞书写入结果待核对，暂勿重复提交', 503)
        private_save(journal, {**intent, 'stage': 'confirmed', 'record_id': verified['record_id']})
        return {**self.summary(verified), 'reused': False}

    @staticmethod
    def _matches(row, fields):
        live = row['fields']
        for key in ('需求键', '产品', '主表记录ID', '操作', '来源'):
            if key in fields and text(live.get(key)) != fields[key]:
                return False
        return '目标语言' not in fields or set(strings(live.get('目标语言'))) == set(fields['目标语言'])
