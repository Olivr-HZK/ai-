"""Frozen route and schema for the isolated Afizzy weekly table."""
from dataclasses import dataclass
import hashlib
import json
import re
from urllib.parse import urlsplit

from .shared.config import CONFIG_DIR


GROWING_SELECT_FIELDS = frozenset({'广告主', '投放渠道', '投放地区', '文案语言'})


def digest(value):
    return hashlib.sha256(json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(',', ':')
    ).encode()).hexdigest()


def schema_digest(fields):
    # Keep IDs, types, and business-relevant properties, including options.
    normalized = []
    for field in fields:
        properties = dict(field.get('property') or {})
        if isinstance(properties.get('options'), list):
            properties['options'] = sorted(properties['options'], key=lambda option: option['id'])
        normalized.append({**{key: field[key] for key in ('field_name', 'field_id', 'type')},
                           'property': properties})
    return digest(sorted(normalized, key=lambda field: field['field_id']))


def select_option_baseline(fields):
    """Freeze existing option IDs for fields whose vocabulary grows during ingestion."""
    baseline = {}
    for field in fields:
        options = (field.get('property') or {}).get('options')
        if field['field_name'] in GROWING_SELECT_FIELDS and field['type'] in (3, 4) and isinstance(options, list):
            baseline[field['field_name']] = sorted(option['id'] for option in options)
    return baseline


@dataclass(frozen=True)
class TableContext:
    app_token: str
    table_id: str
    schema_sha256: str
    base_url: str
    view_id: str | None = None
    select_option_ids: tuple[tuple[str, frozenset[str]], ...] = ()

    @classmethod
    def weekly(cls, setting):
        app, table = setting['app_token'], setting['table_id']
        if (not re.fullmatch(r'[A-Za-z0-9]+', app or '')
                or not re.fullmatch(r'tbl[A-Za-z0-9]+', table or '')
                or not re.fullmatch(r'[a-f0-9]{64}', setting.get('schema_sha256') or '')):
            raise ValueError('周表必须有明确的 Base、表 ID 和已批准 schema 哈希')
        protected = {'tblwhAqPfQoBXK3Q'}
        for name in ('social_chat_browser_daily', 'replica_main_table', 'replica_request_pool'):
            value = json.loads((CONFIG_DIR / (name + '.json')).read_text())
            value = value.get('feishu', value)
            protected.update(value.get(key) for key in ('table_id', 'source_table_id', 'request_table_id'))
        if table in protected:
            raise ValueError('周表不能指向已有日表或需求池')
        base_url = setting['base_url']
        url = urlsplit(base_url)
        if (url.scheme != 'https' or not url.hostname or url.username or url.password or url.port
                or not url.hostname.endswith(('.feishu.cn', '.larksuite.com'))
                or url.path != '/base/' + app or url.query or url.fragment):
            raise ValueError('周表链接与配置 Base 不匹配')
        view = setting.get('view_id')
        if view is not None and not re.fullmatch(r'vew[A-Za-z0-9]+', view):
            raise ValueError('周表视图 ID 不合法')
        baseline = setting.get('select_option_baseline', {})
        if (not isinstance(baseline, dict) or baseline.keys() - GROWING_SELECT_FIELDS
                or any(not isinstance(ids, list) or any(not isinstance(id_, str) or not id_ for id_ in ids)
                       or len(set(ids)) != len(ids) for ids in baseline.values())):
            raise ValueError('周表动态选项的批准快照无效')
        option_ids = tuple(sorted((name, frozenset(ids)) for name, ids in baseline.items()))
        return cls(app, table, setting['schema_sha256'], base_url, view, option_ids)

    @property
    def route(self):
        return f'bitable/v1/apps/{self.app_token}/tables/{self.table_id}'

    @property
    def url(self):
        return self.base_url + '?table=' + self.table_id + (f'&view={self.view_id}' if self.view_id else '')

    def validate_schema(self, schema, required):
        names = {field['field_name']: field for field in schema}
        ids = {field['field_id'] for field in schema}
        frozen = dict(self.select_option_ids)
        comparable = []
        for field in schema:
            approved = frozen.get(field['field_name'])
            options = (field.get('property') or {}).get('options')
            if approved is not None and isinstance(options, list):
                if (len({option['id'] for option in options}) != len(options)
                        or len({option['name'] for option in options}) != len(options)):
                    raise ValueError('周表动态字段存在重复选项')
                field = {**field, 'property': {**field['property'],
                         'options': [option for option in options if option['id'] in approved]}}
            comparable.append(field)
        if len(names) != len(schema) or len(ids) != len(schema) or schema_digest(comparable) != self.schema_sha256:
            raise ValueError('实际周表 schema 与批准快照不一致')
        for name, kind in required.items():
            expected = kind if isinstance(kind, tuple) else (kind,)
            if names.get(name, {}).get('type') not in expected:
                raise ValueError('周表缺少所需字段或类型不符：' + name)
        return names
