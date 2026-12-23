"""Main-table image/video Logo requests and video translation after mandatory Logo."""
from __future__ import annotations

import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import uuid

from ua_workflows import social_chat_browser_daily as daily
from ua_workflows.replica_request_pool import RequestRunner, PoolState, DemandBlocked, plan_request, fingerprint, record, LANGUAGES
from ua_workflows.replica_main_translation import MainTranslationMixin
from ua_workflows.replica_main_images import MainImagesMixin, plan_images
from ua_workflows.replica_main_fixed_logo import MainFixedLogoMixin
from ua_workflows.replica_logo_workflow import POLICY as FIXED_LOGO_POLICY
from ua_workflows.replica_products import AFMUSE, PRODUCT_FIELD, afmuse_logo_result, has_selected_product, product_value
from ua_workflows.replica_studio_api import LOGO_USAGE_RISKS, ReplicaError, logo_review_fields, logo_usage_risk, save_private
from ua_workflows.social_chat_media_orientation import POLICY
from ua_workflows.social_chat_replica import APP, TABLE, State, ReplicaFeishu, source_identity, TERMINAL
from ua_workflows.replica_recovery import UNKNOWN
from ua_workflows.replica_error_messages import describe_error, progress_error
from ua_workflows.shared.config import DATA_DIR

ROOT = Path(__file__).resolve().parents[1]
CONFIG = ROOT / 'config/replica_main_table.json'
TYPE, LANGUAGE, PORTRAIT = '复刻需求类型', '复刻目标语言', '复刻人物参考图'
STATUS, PROGRESS, MESSAGE = '复刻需求状态', '复刻执行进度', '复刻执行说明'
EXECUTION, JOB = '复刻执行标识', '复刻任务ID'
USAGE_RISK = '换logo风险'
SOURCE, RESULT = '竞品素材（图片/视频/Playable）去除男频', '复刻附件'
ACTIONS = ['替换logo', '替换语言']
WEEKLY_TABLE = 'tblXooXCcXYgXfPj'
AFMUSE_COLUMNS = {
    TYPE: 'Afmuse 复刻需求', LANGUAGE: 'Afmuse 翻译', RESULT: 'Afmuse 成品',
    USAGE_RISK: 'Afmuse 复刻风险', MESSAGE: 'Afmuse 执行说明', STATUS: 'Afmuse 复刻需求状态',
    PROGRESS: 'Afmuse 复刻执行进度', EXECUTION: 'Afmuse 复刻执行标识', JOB: 'Afmuse 复刻任务ID',
}
AFIZZY_COLUMNS = {key: name.replace('Afmuse ', 'Afizzy ', 1) for key, name in AFMUSE_COLUMNS.items()}
AFMUSE_RISKS = {'高风险': '高', '待复查': '中', '未发现风险': '低', '未评估': None}
AFIZZY_HOLD = 'afizzy-before-column-rename.json'


def weekly_module():
    from ua_workflows import replica_weekly_table
    return replica_weekly_table


def weekly_context(settings):
    return weekly_module().context(settings) if settings.get('workflow_id') else None


def request_action(value):
    choices = [value] if isinstance(value, str) else value
    if not isinstance(choices, list) or not choices or any(x not in ACTIONS for x in choices):
        return None
    return '替换语言' if '替换语言' in choices else '替换logo'


def config(path=CONFIG):
    v = daily.load(path)
    table = weekly_context(v)
    if ((table is None and (v.get('app_token') != APP or v.get('table_id') not in (TABLE, WEEKLY_TABLE)))
            or v.get('trigger_mode') != 'request_type' or v.get('trigger_field') != TYPE
            or v.get('trigger_values') != ACTIONS
            or v.get('source_field') != SOURCE or v.get('target_field') != RESULT
            or v.get('allowed_actions') != ACTIONS or v.get('translation_requires_logo') is not True
            or v.get('video_logo_policy') not in (None, FIXED_LOGO_POLICY)):
        raise ValueError('Main-table request destination or type trigger changed')
    if 'afmuse_fields' in v:
        ids = v['afmuse_fields']
        if (table or v['table_id'] not in (TABLE, WEEKLY_TABLE) or not isinstance(ids, dict)
                or ids.keys() != set(AFMUSE_COLUMNS.values())
                or any(not isinstance(field_id, str) or not re.fullmatch(r'fld[A-Za-z0-9]+', field_id)
                       for field_id in ids.values())
                or len(set(ids.values())) != len(ids) or set(ids.values()) & set(v['fields'].values())):
            raise ValueError('Afmuse main-table columns must have independent Feishu field IDs')
        v['fields'] = {**v['fields'], **{key: ids[name] for key, name in AFMUSE_COLUMNS.items()}}
    if 'afizzy_named_fields' in v and (v['afizzy_named_fields'] is not True or table or
                                       v['table_id'] not in (TABLE, WEEKLY_TABLE) or v.get('afmuse_fields')):
        raise ValueError('Afizzy column mode applies only to the original main or weekly watcher')
    return v


def request_fields(f, rid):
    return {'关联原素材': [rid], '需求类型': f.get(TYPE), '目标语言': f.get(LANGUAGE) or [],
            '人物参考图': f.get(PORTRAIT) or [], '处理来源': '原素材', '目标品牌': 'Afizzy'}


def input_fingerprint(row):
    fields = request_fields(row['fields'], row['record_id'])
    value = row['fields'].get(PRODUCT_FIELD)
    if value not in (None, '', 'afizzy'):
        fields['目标品牌'] = value
    return fingerprint(fields)


def plan(row, *, existing_logo=False, week=None):
    f, rid = row['fields'], row['record_id']
    action = request_action(f.get(TYPE))
    if action is None:
        raise DemandBlocked('当前仅开放替换logo和替换语言，未提交其他动作')
    if f.get(RESULT) and not (existing_logo and action == '替换语言'):
        raise DemandBlocked('本行已有复刻附件，保留现有结果，不自动覆盖或重复提交')
    fields = request_fields(f, rid)
    try:
        product = product_value(f)
    except ReplicaError as error:
        raise DemandBlocked(str(error)) from error
    fields['需求类型'] = action
    languages = fields['目标语言']
    if action == '替换语言':
        if (not isinstance(languages, list) or not languages
                or any(lang not in LANGUAGES for lang in languages)):
            raise DemandBlocked('请先在复刻目标语言选择至少一个支持的语言，补齐后会自动继续')
        fields = {**fields, '目标语言': languages[:1]}
    if week is not None and (fields['人物参考图'] or f.get('素材类型') not in ('图片', '视频')
                             or (f.get('素材类型') == '图片' and week.get('image_logo_enabled') is not True)):
        raise DemandBlocked('该需求不在周表已核准能力内')
    if f.get('素材类型') == '图片':
        value = plan_images({**row, 'fields': {**f, TYPE: action}}, SOURCE, product=product)
    else:
        value = plan_request({'record_id': rid, 'fields': fields}, row, allow_missing_date=week is None, **({'source_field': SOURCE} if week is not None else {}))
    if action == '替换语言':
        value['languages'] = list(dict.fromkeys(LANGUAGES[x] for x in languages))
        value['pipeline'] = ['logo', 'translation']
    value['input_fingerprint'] = input_fingerprint(row)
    if product == AFMUSE:
        value.update(product=AFMUSE, brand='Afmuse')
    value.pop('projection', None)
    return value


class MainTableFeishu(ReplicaFeishu):
    """Use the public batch reader for single main-table records, without writes."""
    table_id = TABLE

    def __init__(self, table=None):
        self.weekly_table = table
        super().__init__()

    def call(self, method, route, **kwargs):
        table = getattr(self, 'weekly_table', None)
        destination = table.route if table else f'bitable/v1/apps/{APP}/tables/{self.table_id}'
        if table and route.startswith('bitable/'):
            if not route.startswith(destination + '/'):
                raise ValueError('阻止周监听访问其他表')
            read = method == 'GET' or method == 'POST' and route in (
                destination + '/records/search', destination + '/records/batch_get')
            if not read:
                table.validate_schema(self.listing(destination + '/fields'), {})
        prefix = destination + '/records/'
        rid = route[len(prefix):] if route.startswith(prefix) else ''
        single = method == 'GET' and re.fullmatch(r'rec[A-Za-z0-9]+', rid)
        search = method == 'POST' and route == prefix + 'search'
        if not (single or search):
            return super().call(method, route, **kwargs)
        refreshed = False
        while True:
            try:
                if search:
                    return super().call(method, route, **kwargs)
                value = super().call('POST', prefix + 'batch_get', json={'record_ids': [rid]})
                break
            except ValueError as error:
                if any(code in str(error) for code in ('code=99991663', 'code=99991668')):
                    if refreshed:
                        raise ReplicaError('read_failed', 'Feishu read credentials are temporarily unavailable') from None
                    if table:
                        ReplicaFeishu.__init__(self)
                    else:
                        self.__init__()
                    refreshed = True
                    continue
                if 'code=1254607' in str(error):
                    raise ReplicaError('read_failed', 'Main-table record temporarily not ready') from None
                raise
        rows = value.get('records')
        if value.get('absent_record_ids') or value.get('forbidden_record_ids'):
            raise ReplicaError('read_failed', 'Main-table record unavailable; no business operation replayed')
        if not isinstance(rows, list) or len(rows) != 1 or rows[0].get('record_id') != rid:
            raise ValueError('Feishu batch record identity mismatch')
        return {'record': rows[0]}


class MainProductTableFeishu:
    """Present a product's physical fields under the pipeline's stable names."""

    def __init__(self, client):
        self.client = client

    @property
    def session(self):
        return self.client.session

    def listing(self, route):
        if not route.endswith('/fields'):
            raise ValueError('Unexpected product branch listing')
        schema = self.client.listing(route)
        by_name = {field['field_name']: field for field in schema}
        shared = [field for field in schema if field['field_name'] not in self.columns]
        return shared + [{**by_name[name], 'field_name': key} for key, name in self.columns.items()
                         if name in by_name]

    @classmethod
    def row(cls, value):
        original = value['fields']
        fields = {key: val for key, val in original.items() if key not in cls.columns}
        fields.update({key: original[name] for key, name in cls.columns.items() if name in original})
        fields[PRODUCT_FIELD] = cls.product
        if cls.product == AFMUSE:
            fields[USAGE_RISK] = next((level for level, label in AFMUSE_RISKS.items()
                                      if label == fields.get(USAGE_RISK)), '未评估')
            fields['_legacy_afmuse_execution'] = (original.get(PRODUCT_FIELD) == AFMUSE and
                                                   any(original.get(key) for key in (EXECUTION, JOB, RESULT)))
        return {**value, 'fields': fields}

    @classmethod
    def writes(cls, fields):
        if set(fields) - cls.columns.keys():
            raise ValueError('Product branch attempted to write a shared field')
        return {cls.columns[key]: AFMUSE_RISKS[value] if cls.product == AFMUSE and key == USAGE_RISK else value
                for key, value in fields.items()}

    def call(self, method, route, **kwargs):
        if method == 'POST' and route in ('drive/v1/medias/upload_prepare', 'drive/v1/medias/upload_finish'):
            if route.endswith('/upload_prepare') and (
                    kwargs['json'].get('parent_type') != 'bitable_file' or kwargs['json'].get('parent_node') != APP):
                raise ValueError('Product branch attachment must belong to the main table base')
            return self.client.call(method, route, **kwargs)
        if route.endswith('/records/search') and method == 'POST':
            body = kwargs['json']
            condition = body['filter']
            kwargs['json'] = {**body, 'filter': {**condition, 'conditions': [
                {**entry, 'field_name': self.columns[entry['field_name']]}
                for entry in condition['conditions']]}}
            result = self.client.call(method, route, **kwargs)
            return {**result, 'items': [self.row(row) for row in result.get('items') or []]}
        if route.endswith('/records/batch_update') and method == 'POST':
            body = kwargs['json']
            kwargs['json'] = {**body, 'records': [{**entry, 'fields': self.writes(entry['fields'])}
                                                 for entry in body['records']]}
        elif method == 'PUT' and '/records/' in route:
            body = kwargs['json']
            kwargs['json'] = {**body, 'fields': self.writes(body['fields'])}
        elif method != 'GET':
            raise ValueError('Unexpected product branch table operation')
        result = self.client.call(method, route, **kwargs)
        return {**result, 'record': self.row(result['record'])} if result.get('record') else result


class AfmuseMainTableFeishu(MainProductTableFeishu):
    columns = AFMUSE_COLUMNS
    product = AFMUSE


class AfizzyMainTableFeishu(MainProductTableFeishu):
    columns = AFIZZY_COLUMNS
    product = 'afizzy'


def afizzy_request_value(fields):
    action = request_action(fields.get(TYPE))
    selected = fields.get(LANGUAGE) or []
    if isinstance(selected, str):
        selected = [selected]
    languages = sorted({v for v in selected if isinstance(v, str)}) if action == '替换语言' else []
    return [action, languages]


class MainState(PoolState):
    def __init__(self, root, settings):
        root = Path(root).resolve()
        table = weekly_context(settings)
        if table:
            weekly_module().check_runtime(root)
        identity = {'workflow': settings['workflow_id'] if table else 'main_table_replica',
                    'app_token': table.app_token if table else APP, 'table_id': settings.get('table_id', TABLE),
                    'source_field': SOURCE, 'target_field': RESULT}
        if settings.get('afmuse_fields'):
            identity['afmuse_fields'] = settings['afmuse_fields']
        if table:
            identity.update(schema_sha256=table.schema_sha256, expected_account=settings['expected_account'],
                            source_field_id=settings['fields'][SOURCE], target_field_id=settings['fields'][RESULT],
                            image_logo_enabled=settings.get('image_logo_enabled') is True,
                            video_logo_policy=settings.get('video_logo_policy'))
        if not (root / 'scope.json').exists():
            save_private(root / 'scope.json', {'version': 1, **identity,
                'target_date': 'manual-main-table', 'items': [],
                'source_field': SOURCE, 'target_field': RESULT, 'date_field': '目标日期',
                'media_type_field': '素材类型', 'media_orientation_policy': POLICY})
        State.__init__(self, root)
        if (any(self.scope.get(key) != value for key, value in identity.items())
                or self.scope.get('afmuse_fields') != settings.get('afmuse_fields')):
            raise ValueError('Main-table runtime belongs to another workflow')

    def path(self, record_id):
        item = self.items[record_id]
        if item.get('existing_logo'):
            return self.root / 'translation-followups' / item['execution_id'] / (record_id + '.json')
        return super().path(record_id)

    def get(self, record_id):
        item = self.items[record_id]
        if 'weekly_logo_receipt' in item and not self.path(record_id).exists():
            return {**item['weekly_logo_receipt'], 'record_id': record_id, 'stage': 'downloaded'}
        if item.get('existing_logo') and not self.path(record_id).exists():
            logo = item['existing_logo']
            return {'record_id': record_id, 'stage': 'analysis_ready', 'job_id': logo['job_id'],
                    'project_id': logo['job_id'], 'logo_prerequisite_complete': True,
                    'prerequisite_logo_result_file': logo['result_file'],
                    'logo_usage_risk': logo.get('usage_risk')}
        return super().get(record_id)

    def install_followup(self, item):
        with self._mutex:
            rid = item['record_id']
            old = self.items.get(rid)
            if old:
                if self.get(rid)['stage'] != 'verified':
                    raise DemandBlocked('原任务尚未完成')
                archive = self.root / 'translation-followups' / 'history' / (rid + '-' + old['execution_id'] + '.json')
                if not archive.exists():
                    save_private(archive, {'item': old, 'state': self.get(rid)})
            items = [v for v in self.scope['items'] if v['record_id'] != rid] + [item]
            candidate = {**self.scope, 'items': items}
            save_private(self.root / 'scope.json', candidate)
            self.scope, self.items = candidate, {v['record_id']: v for v in items}


class MainRunner(MainImagesMixin, MainFixedLogoMixin, MainTranslationMixin, RequestRunner):
    require_product = False

    def __init__(self, state, settings, *args, feishu=None, require_product=False, **kwargs):
        owned = feishu is None
        self.settings = settings
        self.table_id = settings.get('table_id', TABLE)
        self.weekly_table = weekly_context(settings)
        self.require_product = require_product
        if self.weekly_table and kwargs.get('api_factory') is None:
            from .replica_studio_api import ReplicaAPI
            def weekly_api():
                api = ReplicaAPI.configured(auth_mode=settings['auth_mode'],
                                            expected_account=settings['expected_account'], confirm_paid=True)
                api.require_shared_capacity = True
                return api
            kwargs['api_factory'] = weekly_api
        super().__init__(state, settings, *args, feishu=self.table_client() if owned else feishu, **kwargs)
        self._owns_feishu = owned

    def table_client(self):
        table = getattr(self, 'weekly_table', None)
        client = MainTableFeishu(table) if table else MainTableFeishu()
        client.table_id = self.table_id
        if self.settings.get('afmuse_fields'):
            return AfmuseMainTableFeishu(client)
        return AfizzyMainTableFeishu(client) if self.settings.get('afizzy_named_fields') else client

    def refresh_feishu(self):
        if self._owns_feishu and (self.feishu is None or time.monotonic() - self._feishu_auth_at >= 3600):
            self.feishu = self.table_client()
            self._feishu_auth_at = time.monotonic()

    def observe(self, phase, **extra):
        if not any(v['stage'] not in TERMINAL or v['stage'] in UNKNOWN for v in self.state.all()):
            return self.state.summary(scheduling='main_table', batch_phase='waiting_request', **extra)
        # Skip RequestRunner's historical pool label; use the shared pipeline watchdog.
        return super(RequestRunner, self).observe(phase, **extra)

    def destination_route(self):
        table = getattr(self, 'weekly_table', None)
        return table.route if table else f'bitable/v1/apps/{APP}/tables/{self.table_id}'

    def validate_destination_fields(self, schema):
        fields = {f['field_name']: f for f in schema}
        types = {TYPE: (3, 4), LANGUAGE: 4, PORTRAIT: 17, STATUS: 3, PROGRESS: 3, MESSAGE: 1,
                 EXECUTION: 1, JOB: 1, SOURCE: 17, RESULT: 17}
        if self.settings.get('afmuse_fields'):
            options = (fields.get(TYPE, {}).get('property') or {}).get('options', [])
            if {option.get('name') for option in options} != set(ACTIONS):
                raise ValueError('Afmuse request options must match the original main-table options')
        if self.settings['fields'].get(USAGE_RISK):
            types[USAGE_RISK] = 3
            risk_field = fields.get(USAGE_RISK, {})
            options = (risk_field.get('property') or {}).get('options', [])
            risk_values = {'高', '中', '低'} if self.settings.get('afmuse_fields') else set(LOGO_USAGE_RISKS)
            if not risk_values <= {option.get('name') for option in options}:
                raise ValueError('Main-table usage risk select options changed')
        if getattr(self, 'weekly_table', None):
            self.weekly_table.validate_schema(schema, types)
        for name, kind in types.items():
            if (fields.get(name, {}).get('field_id') != self.settings['fields'].get(name)
                    or fields[name]['type'] not in (kind if isinstance(kind, tuple) else (kind,))):
                raise ValueError('Main-table request field identity/type changed: ' + name)

    def requested_rows(self):
        rows, cursor = [], None
        while True:
            params = {'page_size': 100}
            if cursor:
                params['page_token'] = cursor
            try:
                value = self.feishu.call('POST', self.route + '/records/search', params=params, json={
                    'filter': {'conjunction': 'and', 'conditions': [
                        {'field_name': TYPE, 'operator': 'isNotEmpty', 'value': []}]}})
            except ValueError as error:
                if 'code=1254607' in str(error):
                    raise ReplicaError('read_failed', 'Main-table request query temporarily not ready') from None
                raise
            # Options can be removed from the live select field. Referring to
            # a removed option makes Feishu reject the entire filter. Query
            # nonempty requests, then retain the exact supported actions here.
            for item in value.get('items') or []:
                row = daily.normalize_record_texts(item)
                if request_action(row['fields'].get(TYPE)) in ACTIONS:
                    rows.append(row)
            if not value.get('has_more'):
                return rows
            next_cursor = value.get('page_token')
            if not next_cursor or next_cursor == cursor:
                raise ReplicaError('read_failed', 'Main-table query did not advance')
            cursor = next_cursor

    def afizzy_holds(self):
        path = self.state.root / AFIZZY_HOLD
        if not self.settings.get('afizzy_named_fields'):
            return path, {}
        value = daily.load(path)
        if value.get('table_id') != self.table_id or not isinstance(value.get('requests'), dict):
            raise ValueError('Missing Afizzy pre-rename admission protection')
        return path, value['requests']

    def _admit(self):
        self.refresh_feishu()
        table = getattr(self, 'weekly_table', None)
        gate = None
        if self.settings.get("table_id") == WEEKLY_TABLE:
            gate = daily.load(self.state.root / 'admission-gate.json')
            if (gate.get('table_id') != self.table_id or gate.get('mode') not in ('pilot', 'open')
                    or any(not isinstance(gate.get(key), list) for key in ('pilot', 'hold'))):
                raise ValueError('Invalid weekly admission gate')
            pilot, hold = set(gate['pilot']), set(gate['hold'])
        candidates = self.requested_rows()
        hold_path, protected = self.afizzy_holds()
        holds = protected
        if protected:
            requested = {row['record_id'] for row in candidates}
            holds = {rid: value for rid, value in protected.items() if rid in requested}
            if holds != protected:
                save_private(hold_path, {'table_id': self.table_id, 'requests': holds})
        for candidate in candidates:
            rid = candidate['record_id']
            if gate is not None and (rid in hold or (gate['mode'] == 'pilot' and rid not in pilot)):
                continue
            if rid in self.state.items:
                old = self.state.items[rid]
                if (request_action(candidate['fields'].get(TYPE)) != '替换语言' or self.state.get(rid)['stage'] != 'verified'
                        or input_fingerprint(candidate) == old['input_fingerprint']):
                    continue
            row = record(self.feishu, self.route, rid)
            f = row['fields']
            if rid in holds and afizzy_request_value(f) == holds[rid]:
                continue
            if f.get('_legacy_afmuse_execution'):
                continue
            if (not table and not self.settings.get('afmuse_fields') and rid not in self.state.items
                    and f.get(PRODUCT_FIELD) == AFMUSE
                    and any(f.get(AFMUSE_COLUMNS[key]) for key in (TYPE, EXECUTION, JOB, RESULT))):
                continue
            if self.require_product and not has_selected_product(f):
                continue
            delivery = weekly_module().delivered_source(row, table, SOURCE) if table else None
            if table and not delivery:
                continue
            if request_action(f.get(TYPE)) == '替换语言' and f.get(RESULT):
                if not table or rid in self.state.items:
                    self._admit_existing_logo(row)
                continue
            if request_action(f.get(TYPE)) not in ACTIONS or f.get(RESULT):
                continue
            try:
                item = plan(row, week=self.settings if table else None)
                if table:
                    item['weekly_delivery'] = delivery
                if gate is not None and not self.settings.get('afmuse_fields') and rid in gate.get('reuse', {}):
                    binding = gate['reuse'][rid]
                    if (item['action'] != '替换logo' or item.get('media_type', '视频') != '视频'
                            or item['source'] != binding['source']):
                        raise DemandBlocked('本行原附件或需求已变化，需要重新核对跨表成品')
                    item['weekly_logo_receipt'] = binding['receipt']
                if item['action'] == '替换语言':
                    if self.now() < self._video_check_after:
                        continue
                    try:
                        settings = self.api.translation_settings()
                    except ReplicaError as error:
                        if not self._replica_can_wait(error):
                            raise
                        self._video_check_after = self.now() + 60
                        self.health.alert('replica_wait', message='Replica等待恢复；暂缓领取视频翻译需求')
                        continue
                    if not settings.get('available'):
                        raise DemandBlocked('平台翻译服务暂不可用，未上传视频或提交翻译')
                    if any(lang not in settings.get('enabled', item['languages']) for lang in item['languages']):
                        raise DemandBlocked('所选目标语言尚未在平台启用，未上传；请更换语言或联系平台维护')
                path = self.state.root / 'admissions' / (rid + '.json')
                if path.exists():
                    saved = daily.load(path)
                    if (saved['input_fingerprint'] != input_fingerprint(row) or saved['source'] != item['source']
                            or saved.get('sources') != item.get('sources')
                            or saved.get('weekly_delivery') != item.get('weekly_delivery')
                            or saved.get('brand_reference') != item.get('brand_reference')
                            or saved.get('weekly_logo_receipt') != item.get('weekly_logo_receipt')
                            or f.get(EXECUTION) not in (None, '', saved['execution_id'])):
                        raise DemandBlocked('原需求参数已变化，保留原执行记录，需先核对')
                    item = saved
                elif f.get(EXECUTION):
                    raise DemandBlocked('本行已有执行标识，但本机缺少原断点，先核对，不重复提交')
                else:
                    item.update(execution_id=str(uuid.uuid4()), requested_at=self.now(), trigger_mode='request_type')
                    if item['action'] == '替换语言' and item.get('engine') != 'videolab':
                        item['translation_policy'] = 'legacy-voice' if table else 'text-voice-remove-cta-v1'
                    if (item['action'] == '替换logo' and item.get('product') != AFMUSE and item.get('engine') != 'videolab'
                            and self.settings.get('video_logo_policy') == FIXED_LOGO_POLICY):
                        item['video_logo_policy'] = FIXED_LOGO_POLICY
                    save_private(path, item)
                if item.get('weekly_logo_receipt'):
                    progress, message = '下载回填中', '已核对主表同一原件和参数，等待回填已有换 Logo 成片'
                else:
                    progress = '上传中'
                    message = ('已检测到图片替换logo需求，等待Video Lab GPT Image 2'
                               if item.get('engine') == 'videolab' else '已检测到' + item['action'] + '需求，等待上传及自动分析')
                current = self._write_fields(rid, {EXECUTION: item['execution_id'], PROGRESS: progress, MESSAGE: message})
                cf = current['fields']
                if (request_action(cf.get(TYPE)) != item['action'] or cf.get(EXECUTION) != item['execution_id']
                        or input_fingerprint(current) != item['input_fingerprint'] or cf.get(RESULT)
                        or (self.require_product and not has_selected_product(cf))):
                    raise DemandBlocked('领取期间本行需求、参数或结果已变化，未提交')
                with self._guard:
                    self.state.add(item)
            except DemandBlocked as error:
                self._write_fields(rid, {PROGRESS: '需人工处理', MESSAGE: describe_error(error, stage='validation', trusted=True)})

    def _admit_existing_logo(self, row):
        from ua_workflows.replica_studio_api import step_state
        rid, fields = row['record_id'], row['fields']
        if self.require_product and not has_selected_product(fields):
            return
        try:
            table = getattr(self, 'weekly_table', None)
            item = plan(row, existing_logo=True, week=self.settings if table else None)
            if table:
                item['weekly_delivery'] = weekly_module().delivered_source(row, table, SOURCE)
                if not item['weekly_delivery']:
                    raise DemandBlocked('无法核验周表原件归属')
            attachments = [source_identity(v) for v in fields[RESULT]]
            if len({a['file_token'] for a in attachments}) != len(attachments):
                raise DemandBlocked('复刻附件存在重复标识')
            job_id = daily.text_field(fields.get(JOB))
            if not job_id or not all(c.isalnum() or c in '-_' for c in job_id):
                raise DemandBlocked('缺少原Logo任务ID')
            old = self.state.items.get(rid)
            if old and (old['source'] != item['source'] or self.state.get(rid).get('job_id') != job_id
                        or old.get('weekly_delivery') != item.get('weekly_delivery')):
                raise DemandBlocked('原任务或原附件与记录不一致')
            job = self.api.job(job_id)
            view = job.get('logo_replace_view') or {}
            if step_state(job, 'logo') != 'ready' or not view.get('result_file'):
                return
            if item.get('product') == AFMUSE:
                try:
                    afmuse_logo_result(job)
                except ReplicaError as error:
                    raise DemandBlocked(str(error)) from error
            elif job.get('product') == AFMUSE:
                raise DemandBlocked('原成品属于 afmuse，请核对本行产品后继续')
            reused = (old or {}).get('weekly_logo_receipt') or {}
            if (job.get('source_name') and job['source_name'] != item['source_name']
                    and reused.get('job_id') != job_id):
                raise DemandBlocked('原任务素材名称与当前记录不一致')
            settings = self.api.translation_settings()
            if not settings.get('available') or any(lang not in settings.get('enabled', []) for lang in item['languages']):
                raise DemandBlocked('翻译服务或所选语言暂不可用')
            path = self.state.root / 'translation-admissions' / rid / (item['input_fingerprint'] + '.json')
            if path.exists():
                saved = daily.load(path)
                if (saved['source'] != item['source'] or saved['existing_attachments'] != attachments
                        or saved['existing_logo']['job_id'] != job_id
                        or saved.get('weekly_delivery') != item.get('weekly_delivery')):
                    raise DemandBlocked('原任务或已有附件已变化')
                item = saved
            else:
                existing_translations = (job.get('translation') or {}).get('languages') or {}
                legacy = any(entry.get('status') == 'completed' and set(entry.get('parts') or ['voice']) == {'voice'}
                             for entry in existing_translations.values())
                item.update(execution_id=str(uuid.uuid4()), requested_at=self.now(), trigger_mode='request_type',
                            existing_attachments=attachments,
                            existing_logo={'job_id': job_id, 'result_file': view['result_file'],
                                           'usage_risk': logo_review_fields(job)['logo_usage_risk']},
                            translation_policy='legacy-voice' if legacy or table else 'text-voice-remove-cta-v1')
                if old:
                    previous = self.state.get(rid)
                    fixed_input = previous.get('fixed_logo_input')
                    prior_fixed = (old.get('existing_logo') or {}).get('fixed_delivery')
                    if prior_fixed:
                        if (sum(a['file_token'] == prior_fixed['file_token'] for a in attachments) != 1
                                or old['existing_logo']['result_file'] != view['result_file']):
                            raise DemandBlocked('固定Logo片尾成品或Replica主体与原交付回执不一致')
                        item['existing_logo']['fixed_delivery'] = prior_fixed
                    elif fixed_input:
                        output = previous.get('output') or {}
                        matching = [a for a in attachments if a == {'file_token': previous.get('feishu_token'),
                                    'name': output.get('name'), 'size': output.get('size')}]
                        if (len(matching) != 1 or not output.get('sha256') or not fixed_input.get('sha256')
                                or fixed_input.get('result_file') != view['result_file']):
                            raise DemandBlocked('固定Logo片尾成品或Replica主体与原交付回执不一致')
                        item['existing_logo']['fixed_delivery'] = {
                            'file_token': matching[0]['file_token'], 'sha256': output['sha256'],
                            'logo_input_sha256': fixed_input['sha256']}
                save_private(path, item)
            current = self._write_fields(rid, {EXECUTION: item['execution_id'], PROGRESS: '复刻中',
                                                MESSAGE: '已检测到Logo成品，等待核验并翻译口播'})
            if (input_fingerprint(current) != item['input_fingerprint']
                    or current['fields'].get(EXECUTION) != item['execution_id']
                    or [source_identity(v) for v in current['fields'].get(RESULT, [])] != attachments
                    or (self.require_product and not has_selected_product(current['fields']))):
                raise DemandBlocked('领取时需求或附件发生变化')
            with self._guard:
                if self.record_available(rid):
                    self.state.install_followup(item)
        except DemandBlocked as error:
            self._write_fields(rid, {PROGRESS: '需人工处理', MESSAGE: describe_error(error, stage='validation', trusted=True)})

    def _eligible(self, rid):
        self.refresh_feishu()
        item = self.state.items[rid]
        row = record(self.feishu, self.route, rid)
        f = row['fields']; files = f.get(SOURCE) or []
        if f.get('_legacy_afmuse_execution') or (self.require_product and not has_selected_product(f)):
            return False
        if self.settings.get('afizzy_named_fields') and self.afizzy_holds()[1].get(rid) == afizzy_request_value(f):
            return False
        try:
            sources = [source_identity(x) for x in files]
        except (KeyError,TypeError):
            sources = None
        valid = (item['action'] in ACTIONS and request_action(f.get(TYPE)) == item['action']
                 and f.get(EXECUTION) == item['execution_id']
                 and input_fingerprint(row) == item['input_fingerprint']
                 and f.get('素材类型') == item.get('media_type','视频')
                 and (f.get('目标日期') or None) == item['target_date']
                 and sources == item.get('sources',[item['source']]))
        value = self.state.get(rid)
        table = getattr(self, 'weekly_table', None)
        if table:
            self.validate_destination_fields(self.feishu.listing(self.route + '/fields'))
            proof = weekly_module().delivered_source(row, table, SOURCE)
            valid = valid and bool(proof) and proof == item.get('weekly_delivery')
            hashes = (proof or {}).get('attachment_sha256s')
            if hashes and value.get('source_sha256'):
                valid = valid and hashes == [value['source_sha256']]
            if hashes and value.get('image_sources'):
                image_hashes = [x['sha256'] for x in value['image_sources']]
                valid = valid and image_hashes == hashes[:len(image_hashes)]
        if item.get('existing_logo'):
            from ua_workflows.replica_main_translation import _same_attachments, _merge_attachments
            baseline = [{'token': x['file_token'], 'name': x['name'], 'size': x['size']}
                        for x in item['existing_attachments']]
            receipts = value.get('attachment_receipts') or []
            valid = valid and daily.text_field(f.get(JOB)) == item['existing_logo']['job_id'] and (
                _same_attachments(row, RESULT, baseline) or
                bool(receipts) and _same_attachments(row, RESULT, _merge_attachments(baseline, receipts)))
        elif f.get(RESULT):
            if value.get('delivery_kind') in {'translation_multi','image_multi'}:
                receipts = value.get('attachment_receipts') or []
                valid = valid and len(f[RESULT]) == len(receipts) and bool(receipts) and {
                    (x.get('file_token'), x.get('name'), x.get('size')) for x in f[RESULT]} == {
                    (x['token'], x['name'], x['size']) for x in receipts}
            else:
                valid = valid and len(f[RESULT]) == 1 and f[RESULT][0].get('file_token') == value.get('feishu_token')
        if not valid:
            value.update(stage='needs_review', error='本行需求、参数或原附件已变化，停止新增操作')
            self.state.put(rid, value)
        return valid

    def _sync_progress(self):
        names = {'queued': '上传中', 'source_ready': '上传中', 'uploaded': '分析中',
                 'image_processing': '复刻中', 'image_unknown': '需人工处理',
                 'analysis_ready': '复刻中', 'logo_submitting': '复刻中', 'logo_accepted': '复刻中',
                 'logo_ready': '下载回填中', 'downloaded': '下载回填中', 'feishu_uploaded': '下载回填中',
                 'write_intent': '下载回填中', 'verified': '已完成', 'failed': '失败',
                 'source_failed': '失败', 'needs_review': '需人工处理'}
        self.refresh_feishu()
        rows = {r['record_id']: r for r in self.requested_rows()}
        risk_only_writes = 0
        for v in self.state.all():
            rid = v['record_id']; row = rows.get(rid)
            if row is None:
                continue
            if (input_fingerprint(row) != self.state.items[rid]['input_fingerprint']
                    or row['fields'].get(EXECUTION) != self.state.items[rid]['execution_id']):
                continue
            review_message = v.get('visual_review_message')
            message = v.get('last_message') or review_message or ''
            if review_message and v.get('visual_review_flagged') and v['stage'] in {
                'logo_ready', 'downloaded', 'feishu_uploaded', 'write_intent',
            }:
                message = review_message
            fields = {PROGRESS: names.get(v['stage'], '需人工处理'), MESSAGE: v.get('error') or message}
            if v.get('error') or v['stage'] in UNKNOWN or v['stage'] in {'failed', 'source_failed', 'needs_review', 'image_unknown'}:
                fields[MESSAGE] = progress_error(v)
            if v.get('job_id'):
                fields[JOB] = v['job_id']
            if v['stage'] == 'verified':
                fields[STATUS] = '结果返回'
                fields[MESSAGE] = review_message or '成品已下载核验并写回本行复刻附件'
                if self.settings['fields'].get(USAGE_RISK) and not self._is_image(rid):
                    delivered = {a['token'] for a in v.get('attachment_receipts', []) if a.get('token')}
                    if v.get('feishu_token'):
                        delivered.add(v['feishu_token'])
                    if delivered and delivered <= {a.get('file_token') for a in row['fields'].get(RESULT) or []}:
                        fields[USAGE_RISK] = logo_usage_risk(v)
            # Feishu omits empty text cells or returns null after clearing them.
            # Progress fields here are text/select values; an empty cell already
            # satisfies an empty message and must not trigger another write.
            changed = {k for k, value in fields.items() if (row['fields'].get(k) or '') != value}
            if changed == {USAGE_RISK}:
                # Let older verified rows catch up without monopolizing request scans.
                if risk_only_writes >= 5:
                    continue
                risk_only_writes += 1
            if changed:
                self._write_fields(rid, fields)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('action', choices=['watch', 'pause', 'status', 'plan'])
    p.add_argument('--config', type=Path, default=CONFIG)
    p.add_argument('--run-dir', type=Path)
    p.add_argument('--poll-interval', type=float, default=15)
    p.add_argument('--background', action='store_true')
    args = p.parse_args(argv); settings = config(args.config)
    table = weekly_context(settings)
    if table:
        default_run = weekly_module().RUNTIME
    elif settings.get('afmuse_fields'):
        default_run = DATA_DIR / ('replica-weekly-table-afmuse-worker' if settings['table_id'] == WEEKLY_TABLE
                                  else 'replica-main-table-afmuse-worker')
    elif settings['table_id'] == WEEKLY_TABLE:
        default_run = DATA_DIR / 'replica-weekly-table-worker'
    else:
        default_run = DATA_DIR / 'replica-main-table-worker'
    args.run_dir = args.run_dir or default_run
    if settings.get('afmuse_fields') and args.run_dir.resolve() in {
        (DATA_DIR/'replica-main-table-worker').resolve(), (DATA_DIR/'replica-weekly-table-worker').resolve(),
    }:
        raise ValueError('Afmuse branch requires an independent runtime directory')
    if table:
        weekly_module().check_runtime(args.run_dir)
    if args.action == 'pause':
        save_private(args.run_dir / 'pause-requested', {'requested_at': time.time()}); return
    if args.action == 'status':
        w = args.run_dir / 'worker.json'; progress = args.run_dir / 'progress.json'
        print(json.dumps({'worker': daily.load(w) if w.exists() else None,
                          'progress': daily.load(progress) if progress.exists() else None}, ensure_ascii=False)); return
    if args.action == 'plan':
        # Read-only, without initializing a Replica account or creating runtime scope.
        obj = MainRunner.__new__(MainRunner)
        obj.weekly_table, obj.settings = table, settings
        obj.table_id = settings['table_id']
        obj.feishu = obj.table_client()
        obj.route = obj.destination_route()
        if table or settings.get('afmuse_fields') or settings.get('afizzy_named_fields'):
            obj.validate_destination_fields(obj.feishu.listing(obj.route + '/fields'))
        print(json.dumps({'requested_record_ids': [r['record_id'] for r in obj.requested_rows()
                                                   if not table or weekly_module().delivered_source(r, table, SOURCE)],
                          'business_submitted': False, 'table_id': settings['table_id']},
                         ensure_ascii=False)); return
    if not settings.get('watcher_enabled') or not 1 <= args.poll_interval <= 300:
        raise ValueError('Main-table watcher is disabled or polling interval invalid')
    if table:
        from .replica_submit_capacity import load_capacity
        load_capacity(settings['expected_account'], required=True)
    args.run_dir.mkdir(parents=True, exist_ok=True)
    if args.background:
        with (args.run_dir / 'worker.log').open('a') as log:
            child = subprocess.Popen([sys.executable, '-u', '-m', 'ua_workflows.replica_main_table', 'watch',
                '--config', str(args.config.resolve()), '--run-dir', str(args.run_dir.resolve()),
                '--poll-interval', str(args.poll_interval)], cwd=ROOT, stdin=subprocess.DEVNULL,
                stdout=log, stderr=log, start_new_session=True,
                env={**os.environ, 'PATH': '/opt/homebrew/bin:/usr/local/bin:' + os.environ.get('PATH', '')})
        print(json.dumps({'pid': child.pid, 'run_dir': str(args.run_dir)})); return
    fd = os.open(args.run_dir / 'watcher.lock', os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd); print(json.dumps({'already_running': True})); return
    worker = {'pid': os.getpid(), 'started_at': time.time(), 'phase': 'initializing',
              'table_id': settings['table_id'], 'trigger_mode': 'request_type', 'trigger_field': TYPE,
              'trigger_values': ACTIONS, 'demand_pool_bound': False,
              'auth_mode': settings.get('auth_mode'), 'video_logo_policy': settings.get('video_logo_policy'),
              'usage_risk_enabled': bool(settings['fields'].get(USAGE_RISK))}
    if settings.get('afmuse_fields'):
        worker.update(product=AFMUSE, trigger_field=AFMUSE_COLUMNS[TYPE])
    elif settings.get('afizzy_named_fields'):
        worker.update(product='afizzy', trigger_field=AFIZZY_COLUMNS[TYPE])
    save_private(args.run_dir / 'worker.json', worker)
    try:
        (args.run_dir / 'pause-requested').unlink(missing_ok=True)
        runner = MainRunner(MainState(args.run_dir, settings), settings, poll_interval=args.poll_interval,
                            require_product=not table and settings['table_id'] == TABLE)
        # The control lane admits new requests before its normal progress sync.
        # Slow historical progress writes must not block watcher startup.
        worker['phase'] = 'watching_main_table'; save_private(args.run_dir / 'worker.json', worker)
        runner.run(); worker['phase'] = 'paused'
    except BaseException as error:
        worker.update(phase='needs_attention', error=getattr(error, 'code', type(error).__name__)); raise
    finally:
        worker['finished_at'] = time.time(); save_private(args.run_dir / 'worker.json', worker); os.close(fd)


if __name__ == '__main__': main()
