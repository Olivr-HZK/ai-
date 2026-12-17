"""Weekly-only admission tied to independently verified original attachments."""
from pathlib import Path
import re

from .afizzy_table_context import TableContext
from .afizzy_weekly import WEEKLY_ROOT, WORKFLOW, batch_path, read_batch
from .guangdada_direct import sha
from .shared.config import DATA_DIR
from .social_chat_browser_daily import load, text_field
from .social_chat_replica import source_identity

RUNTIME = DATA_DIR / 'replica-weekly-table-worker'


def context(settings):
    if not settings.get('workflow_id'):
        return None
    if settings['workflow_id'] != WORKFLOW:
        raise ValueError('未知复刻工作流')
    route = TableContext.weekly(settings)
    if not settings.get('expected_account') or settings.get('auth_mode') != 'browser':
        raise ValueError('周监听必须绑定现有认证桥与已核准账号')
    return route


def check_runtime(path):
    requested = Path(path).absolute()
    if requested != RUNTIME.absolute() or requested.resolve() != RUNTIME.absolute():
        raise ValueError('周复刻必须使用独立的受保护运行目录')


def delivered_source(row, table, source_field, *, root=WEEKLY_ROOT):
    rid = row['record_id']
    fields = row['fields']
    date = text_field(fields.get('目标日期'))
    if not re.fullmatch(r'rec[A-Za-z0-9]+', rid) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', date or ''):
        return None
    ref = root / 'source-admissions' / (rid + '.json')
    if not ref.exists():
        return None
    value = load(ref)
    if value['date'] != date or value['route'] != table.route:
        return None
    batch = batch_path(root, value['batch_id'])
    ledger = read_batch(batch)
    day = batch / 'days' / date
    scope = ledger['scope']['feishu']
    if (scope['schema_sha256'] != table.schema_sha256
            or value['scope_sha256'] != ledger['scope_sha256']
            or ledger['verified_days'].get(date) != sha(day / 'history.json')):
        return None
    receipt_path, validation_path = day / 'sync-receipt.json', day / 'independent-readback.json'
    receipt = load(receipt_path)
    if (receipt['route'] != table.route or receipt['validation_sha256'] != sha(validation_path)
            or receipt['validation_sha256'] != load(day / 'history.json')['validation_sha256']):
        return None
    verified = load(validation_path)
    records = [item for item in verified['files'] if item['record_id'] == rid]
    if (verified['status'] != 'passed' or verified['route'] != table.route
            or len(records) != 1 or text_field(fields.get('唯一键')) != records[0]['key']):
        return None
    observed = [source_identity(src) for src in fields.get(source_field) or []]
    expected = [source_identity(src) for src in records[0]['attachments']]
    if observed != expected:
        return None
    return {'scope_sha256': ledger['scope_sha256'], 'record_id': rid,
            'attachment_sha256s': [src['attachment_sha256'] for src in records[0]['attachments']]}
