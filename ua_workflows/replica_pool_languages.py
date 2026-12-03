"""Resolve the demand pool's language columns from their stable Feishu field IDs."""
from ua_workflows.social_chat_browser_daily import Feishu

POOL = 'tblKXqqPOYqk3XPd'
TEST_POOL = 'tblu5PVgCDkc4htE'
# Keep canonical input keys stable for old scheduler signatures and local checkpoints.
LANGUAGE_FIELDS = {
    'fldWvbQgNT': ('目标语言（单选）', 3),
    'fldhz2oRl8': ('目标语言', 4),
}


class PoolFeishu(Feishu):
    def call(self, method, route, **kwargs):
        table, marker, operation = route.partition('/records')
        reads_pool = (marker and table.rsplit('/', 1)[-1] in {POOL, TEST_POOL} and
                      (method == 'GET' or (method == 'POST' and operation in ('/search', '/batch_get'))))
        if not reads_pool:
            return super().call(method, route, **kwargs)
        schema = {item['field_id']: item for item in self.listing(table + '/fields')}
        names = {}
        for fid, (canonical, kind) in LANGUAGE_FIELDS.items():
            field = schema.get(fid)
            if not field or field.get('type') != kind:
                raise ValueError(f'需求池目标语言字段 {fid} 缺失或类型已变化')
            names[canonical] = field['field_name']
        result = super().call(method, route, **kwargs)
        rows = [result['record']] if 'record' in result else result.get('records', result.get('items', []))
        for row in rows:
            fields = row['fields']
            # Snapshot both values before replacing keys, even when columns trade names.
            values = {key: fields.get(name) for key, name in names.items()}
            fields.update(values)
        return result


def target_languages(fields):
    multi = fields.get('目标语言')
    if multi:
        return [multi] if isinstance(multi, str) else list(multi)
    single = fields.get('目标语言（单选）')
    return [single] if single else []
