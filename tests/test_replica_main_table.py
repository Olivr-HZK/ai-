"""Offline main-table-only execution; reject every other table/API mutation."""
import asyncio
import copy
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

import test_replica_pipeline as pipeline
from test_replica_request_pool import API as PoolAPI
from ua_workflows import replica_main_table as main
from ua_workflows.replica_studio_api import FIXED_LOGO_OPTIONS, LOGO_USAGE_RISKS, ReplicaError, digest, logo_review_fields, save_private

TYPES = {main.SOURCE:17, main.RESULT:17, main.TYPE:3, main.LANGUAGE:4, main.PORTRAIT:17,
         main.STATUS:3, main.PROGRESS:3, main.MESSAGE:1, main.EXECUTION:1, main.JOB:1}
SCHEMA = [{'field_name':n, 'field_id':'field-'+str(i), 'type':t} for i,(n,t) in enumerate(TYPES.items())]


def row(status='新建', action='替换logo'):
    return {'record_id':'recMain', 'fields':{main.STATUS:status, main.TYPE:action,
        main.LANGUAGE:['日语'] if action == '替换语言' else [], '目标日期':'2026-10-29',
        '素材类型':'视频', '广告主':'Fixture', '文案语言':['英语'],
        main.SOURCE:[{'file_token':'original-token', 'name':'source.mp4', 'size':3,
                      'url':'https://fixture.invalid/source.mp4'}]}}


class Feishu:
    def __init__(self, table_id=main.TABLE):
        self.table_id = table_id
        self.rows = {'recMain':row()}; self.calls=[]; self.lock=threading.RLock();self.tokens={};self.lose_write=False
        stream=Mock(); stream.iter_content.side_effect=lambda size:iter([b'src'])
        self.session=Mock()
        self.session.get.return_value.__enter__=Mock(return_value=stream)
        self.session.get.return_value.__exit__=Mock(return_value=False)

    def listing(self, route):
        assert route == f'bitable/v1/apps/{main.APP}/tables/{self.table_id}/fields', route
        self.calls.append(('GET',route,{})); return copy.deepcopy(SCHEMA)

    def call(self, method, route, **kwargs):
        assert route.startswith(f'bitable/v1/apps/{main.APP}/tables/{self.table_id}/'), route
        self.calls.append((method,route,copy.deepcopy(kwargs)))
        with self.lock:
            if route.endswith('/records/search') and method == 'POST':
                assert kwargs['json']['filter'] == {'conjunction':'and','conditions':[
                    {'field_name':main.TYPE,'operator':'isNotEmpty','value':[]}]}
                return {'items':copy.deepcopy([r for r in self.rows.values() if r['fields'].get(main.TYPE)])}
            rid=route.rsplit('/',1)[-1]
            if method == 'GET': return {'record':copy.deepcopy(self.rows[rid])}
            if method == 'PUT':
                fields=kwargs['json']['fields']
                assert set(fields) <= {main.STATUS,main.PROGRESS,main.MESSAGE,main.EXECUTION,main.JOB,main.USAGE_RISK}
                self.rows[rid]['fields'].update(copy.deepcopy(fields))
                return {'record':copy.deepcopy(self.rows[rid])}
            if method == 'POST' and route.endswith('/batch_update'):
                if self.lose_write:raise TimeoutError('Write receipt lost')
                for r in kwargs['json']['records']:
                    assert set(r['fields']) == {main.RESULT}
                    value=copy.deepcopy(r['fields'])
                    for a in value[main.RESULT]:a.update(self.tokens.get(a['file_token'],{'name':'result.mp4','size':6}))
                    self.rows[r['record_id']]['fields'].update(value)
                return {}
        raise AssertionError((method,route))


class API(PoolAPI):
    def job(self,jid):
        value=super().job(jid);value['source_file']='source.mp4'
        view = value['logo_replace_view']
        report = getattr(self.backend, 'logo_review_report', None)
        if view['state'] == 'replaced' and report is not None:
            view.update(report=copy.deepcopy(report), warning=None, flagged=False)
        for lang,row in value['translation']['languages'].items():
            row['video_file']='translations/'+lang+'/video.mp4'
            options=getattr(self.backend,'translation_options',{}).get(jid,{})
            row.update(parts=options.get('parts',['voice']),input=options.get('input','swap'),trim_removed=[])
        return value

    def smart_logo(self,job,options):
        if getattr(self.backend,'logo_hold',False) or getattr(self.backend,'logo_fail',False):
            value=pipeline.API.smart_logo(self,job,options)
            if getattr(self.backend,'logo_fail',False):self.backend.errors.add(job['id'])
            return value
        return super().smart_logo(job,options)

    def translate(self,job,options):
        self.backend.events.append(('translate',job['id']))
        if not hasattr(self.backend,'translation_options'):self.backend.translation_options={}
        self.backend.translation_options[job['id']]=copy.deepcopy(options)
        return super().translate(job,options)

    def download_plan(self,ids,**kwargs):
        if kwargs.get('step')=='translation':
            return {'projects':[{'project_id':ids[0],'files':[
                {'name':'result.mp4','bytes':6,'url':'/api/jobs/'+ids[0]+'/files/translations/'+lang+'/video.mp4'}
                for lang in kwargs['languages']]}]}
        return super().download_plan(ids,**kwargs)

    def download(self,jid,file,path):
        value=super().download(jid,file,path)
        if file['url'].endswith('/files/source.mp4'):
            self.backend.events.append(('verify-logo-input',jid))
            if getattr(self.backend,'wrong_source',False):
                path.write_bytes(b'wrong!')
                from ua_workflows.replica_studio_api import digest
                value['sha256']=digest(path)
        return value


class MainReadTests(unittest.TestCase):
    def test_main_record_uses_batch_reader_and_preserves_raw_fields(self):
        client = main.MainTableFeishu.__new__(main.MainTableFeishu)
        route = f'bitable/v1/apps/{main.APP}/tables/{main.TABLE}/records/'
        value = row()
        value['fields']['链接'] = [{'type': 'url', 'text': '查看详情', 'link': 'https://fixture.invalid/ad'}]
        with patch.object(main.ReplicaFeishu, 'call', autospec=True, return_value={'records': [value]}) as call:
            result = client.call('GET', route + 'recMain', params={'text_field_as_array': 'true'})
        call.assert_called_once_with(client, 'POST', route + 'batch_get', json={'record_ids': ['recMain']})
        self.assertEqual(result, {'record': value})

    def test_other_routes_and_uncertain_writes_are_forwarded_once(self):
        client = main.MainTableFeishu.__new__(main.MainTableFeishu)
        for method, route in [('GET', 'bitable/v1/apps/other/tables/other/records/recMain'),
                              ('PUT', f'bitable/v1/apps/{main.APP}/tables/{main.TABLE}/records/recMain')]:
            with self.subTest(method=method), patch.object(main.ReplicaFeishu, 'call', autospec=True,
                                                          side_effect=TimeoutError('lost receipt')) as call:
                with self.assertRaises(TimeoutError):
                    client.call(method, route, json={'fields': {}})
                call.assert_called_once_with(client, method, route, json={'fields': {}})

    def test_wrong_or_missing_batch_record_blocks(self):
        client = main.MainTableFeishu.__new__(main.MainTableFeishu)
        route = f'bitable/v1/apps/{main.APP}/tables/{main.TABLE}/records/recMain'
        for value in [{'records': []}, {'records': [{'record_id': 'recOther'}]},
                      {'records': [row(), row()]}, {'records': [], 'absent_record_ids': ['recMain']},
                      {'records': [row()], 'forbidden_record_ids': ['recMain']}]:
            with self.subTest(value=value), patch.object(main.ReplicaFeishu, 'call', return_value=value):
                with self.assertRaises((ValueError, ReplicaError)):
                    client.call('GET', route)

    def test_batch_reader_refreshes_expired_token_without_replaying_writes(self):
        client = main.MainTableFeishu.__new__(main.MainTableFeishu)
        route = f'bitable/v1/apps/{main.APP}/tables/{main.TABLE}/records/recMain'
        with patch.object(main.ReplicaFeishu, 'call', side_effect=[ValueError('code=99991663'), {'records': [row()]}]) as call, \
             patch.object(main.MainTableFeishu, '__init__', return_value=None) as refresh:
            self.assertEqual(client.call('GET', route)['record']['record_id'], 'recMain')
        refresh.assert_called_once()
        self.assertEqual(call.call_count, 2)

    def test_search_refreshes_once_and_repeated_expiry_defers_the_read(self):
        client = main.MainTableFeishu.__new__(main.MainTableFeishu)
        route = f'bitable/v1/apps/{main.APP}/tables/{main.TABLE}/records/search'
        query = {'params': {'page_token': 'cursor'}, 'json': {'field_names': [main.TYPE]}}
        for code, after in [('99991663', {'items': [row()]}), ('99991668', {'items': [row()]}),
                            ('99991663', ValueError('code=99991668'))]:
            with self.subTest(code=code, after=after), patch.object(main.MainTableFeishu, '__init__', return_value=None) as refresh, \
                 patch.object(main.ReplicaFeishu, 'call', side_effect=[ValueError('code=' + code), after]) as call:
                if isinstance(after, Exception):
                    with self.assertRaises(ReplicaError) as error:
                        client.call('POST', route, **query)
                    self.assertEqual(error.exception.code, 'read_failed')
                else:
                    self.assertEqual(client.call('POST', route, **query), after)
                refresh.assert_called_once()
                self.assertEqual(call.call_count, 2)
                self.assertEqual(call.call_args_list[0], call.call_args_list[1])


class MainFixture(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory(); self.root=Path(self.temp.name).resolve()
        self.settings={'expected_account':'account-a','fields':{f['field_name']:f['field_id'] for f in SCHEMA}}
        self.client=Feishu(); self.backend=pipeline.Backend()
        self.backend.routes=set(); self.backend.translations=[]
        self.state=main.MainState(self.root,self.settings)
        self.runner=main.MainRunner(self.state,self.settings,api_factory=lambda:API(self.backend),feishu=self.client,poll_interval=.01)
        self.task=None
        self.patches=[patch('builtins.print'),patch('ua_workflows.replica_cli.decode_video'),
            patch('ua_workflows.replica_translation.decode_video'),
            patch('ua_workflows.social_chat_media_orientation.require_non_landscape',return_value={'allowed':True}),
            patch('ua_workflows.social_chat_replica.upload_attachment',return_value='result-token')]
        self.patches.extend([
            patch('ua_workflows.replica_main_translation.video_duration',return_value=28.4),
            patch('ua_workflows.replica_main_translation.require_non_landscape',return_value={'allowed':True}),
            patch('ua_workflows.replica_main_translation.upload_attachment',side_effect=self.upload_language)])
        for p in self.patches:p.start()

    def upload_language(self,client,config,path,name):
        token='token-'+name;self.client.tokens[token]={'name':name,'size':path.stat().st_size};return token

    async def asyncTearDown(self):
        self.runner._request_stop()
        if self.task is not None: await asyncio.wait_for(self.task,8)
        for p in reversed(self.patches):p.stop()
        self.temp.cleanup()

    async def until(self,predicate):
        async def wait():
            while not predicate():
                if self.task.done():await self.task;self.fail('Worker stopped')
                await asyncio.sleep(.005)
        await asyncio.wait_for(wait(),8)

    def start(self):self.task=asyncio.create_task(self.runner.run_async())


class MainProductBranchTests(MainFixture):
    async def test_renamed_afizzy_ignores_other_product_and_protects_untouched_old_demand(self):
        physical = row()
        fields = physical['fields']
        fields['Afizzy 复刻需求'] = fields.pop(main.TYPE)
        fields['Afizzy 翻译'] = fields.pop(main.LANGUAGE)
        fields['Afmuse 复刻需求'] = ['替换语言']
        fields['Afmuse 翻译'] = ['韩语']
        projected = main.AfizzyMainTableFeishu.row(physical)
        self.assertEqual(projected['fields'][main.TYPE], '替换logo')
        self.assertEqual(projected['fields'][main.LANGUAGE], [])
        self.assertEqual(projected['fields'][main.PRODUCT_FIELD], 'afizzy')
        self.assertEqual(main.AfizzyMainTableFeishu.writes({main.RESULT: [], main.USAGE_RISK: '未发现风险'}),
                         {'Afizzy 成品': [], 'Afizzy 复刻风险': '未发现风险'})
        self.client.rows['recMain'] = projected
        self.runner.settings = {**self.settings, 'afizzy_named_fields': True}
        hold = self.root / main.AFIZZY_HOLD
        save_private(hold, {'table_id': main.TABLE, 'requests': {'recMain': ['替换logo', []]}})
        self.runner._admit()
        self.assertNotIn('recMain', self.state.items)
        projected['fields'][main.TYPE] = None
        self.runner._admit()
        self.assertEqual(json.loads(hold.read_bytes())['requests'], {})
        projected['fields'][main.TYPE] = '替换logo'
        self.runner._admit()
        self.assertIn('recMain', self.state.items)

    async def test_same_main_row_triggers_distinct_product_language_admissions(self):
        class SameTable(Feishu):
            def listing(self, route):
                schema = super().listing(route)
                for index, (key, name) in enumerate(main.AFMUSE_COLUMNS.items()):
                    field = {'field_name': name, 'field_id': f'fldAfmuse{index}',
                             'type': TYPES.get(key, 3)}
                    if key == main.TYPE:
                        field['property'] = {'options': [{'name': value} for value in main.ACTIONS]}
                    if key == main.USAGE_RISK:
                        field['property'] = {'options': [{'name': value} for value in ('高', '中', '低')]}
                    schema.append(field)
                return schema

            def call(self, method, route, **kwargs):
                if route.endswith('/records/search'):
                    key = kwargs['json']['filter']['conditions'][0]['field_name']
                    self.calls.append((method, route, copy.deepcopy(kwargs)))
                    return {'items': [copy.deepcopy(r) for r in self.rows.values() if r['fields'].get(key)]}
                if method == 'PUT':
                    self.calls.append((method, route, copy.deepcopy(kwargs)))
                    self.rows[route.rsplit('/', 1)[-1]]['fields'].update(kwargs['json']['fields'])
                    return {}
                return super().call(method, route, **kwargs)

        self.client = SameTable()
        f = self.client.rows['recMain']['fields']
        f.update({main.PRODUCT_FIELD: 'afizzy', main.TYPE: ['替换语言'], main.LANGUAGE: ['日语'],
                  main.AFMUSE_COLUMNS[main.TYPE]: ['替换语言'], main.AFMUSE_COLUMNS[main.LANGUAGE]: ['英语']})
        template = json.loads(main.CONFIG.read_text())
        template.update(self.settings)
        template['afmuse_fields'] = {
            name: f'fldAfmuse{i}' for i, name in enumerate(main.AFMUSE_COLUMNS.values())}
        path = self.root/'afmuse-config.json'
        save_private(path, template)
        branch_settings = main.config(path)
        muse_state = main.MainState(self.root/'afmuse', branch_settings)
        muse_client = main.AfmuseMainTableFeishu(self.client)
        self.runner.feishu = self.client
        muse = main.MainRunner(muse_state, branch_settings, api_factory=lambda: API(self.backend),
                               feishu=muse_client, require_product=True)

        self.runner._admit()
        muse._admit()

        az, am = self.state.items['recMain'], muse_state.items['recMain']
        self.assertEqual((az.get('product', 'afizzy'), az['languages']), ('afizzy', ['ja']))
        self.assertEqual((am['product'], am['languages']), ('afmuse', ['en']))
        self.assertNotEqual(az['execution_id'], am['execution_id'])
        self.assertEqual(f[main.EXECUTION], az['execution_id'])
        self.assertEqual(f[main.AFMUSE_COLUMNS[main.EXECUTION]], am['execution_id'])
        self.assertTrue(self.runner._eligible('recMain'))
        self.assertTrue(muse._eligible('recMain'))
        self.assertEqual([entry[2]['json']['filter']['conditions'][0]['field_name'] for entry in self.client.calls
                          if entry[1].endswith('/records/search')], [main.TYPE, main.AFMUSE_COLUMNS[main.TYPE]])

    async def test_afmuse_receipts_have_an_independent_scope_and_result_fields(self):
        branch = {**self.settings, 'afmuse_fields': {
            name: f'fldAfmuse{i}' for i, name in enumerate(main.AFMUSE_COLUMNS.values())}}
        with self.assertRaises(ValueError):
            main.MainState(self.root, branch)
        client = Mock()
        client.call.return_value = {}
        adapter = main.AfmuseMainTableFeishu(client)
        route = f'bitable/v1/apps/{main.APP}/tables/{main.TABLE}/records/batch_update'
        payload = {main.RESULT: [{'file_token': 'afmuse-output'}], main.USAGE_RISK: '高风险',
                   main.MESSAGE: '复查画面'}
        adapter.call('POST', route, json={'records': [{'record_id': 'recMain', 'fields': payload}]})
        self.assertEqual(client.call.call_args.kwargs['json']['records'][0]['fields'],
                         {'Afmuse 成品': [{'file_token': 'afmuse-output'}], 'Afmuse 复刻风险': '高',
                          'Afmuse 执行说明': '复查画面'})
        with self.assertRaises(ValueError):
            adapter.call('PUT', route, json={'fields': {main.SOURCE: []}})
        self.assertEqual(client.call.call_count, 1)

    async def test_legacy_and_new_afmuse_fields_do_not_claim_the_same_request(self):
        record = self.client.rows['recMain']
        record['fields'].update({main.PRODUCT_FIELD: 'afmuse', main.AFMUSE_COLUMNS[main.TYPE]: '替换logo'})
        self.runner._admit()
        self.assertNotIn('recMain', self.state.items)
        self.assertFalse(self.client.rows['recMain']['fields'].get(main.EXECUTION))

        record['fields'][main.EXECUTION] = 'old-afmuse-execution'
        projected = main.AfmuseMainTableFeishu.row(record)
        self.assertTrue(projected['fields']['_legacy_afmuse_execution'])
        self.assertNotIn(main.EXECUTION, projected['fields'])
        self.runner.settings = {**self.settings, 'afmuse_fields': {
            name: f'fldAfmuse{i}' for i, name in enumerate(main.AFMUSE_COLUMNS.values())}}
        self.client.rows['recMain'] = projected
        self.runner._admit()
        self.assertNotIn('recMain', self.state.items)

    async def test_branch_indexes_use_pinned_field_ids_and_keep_old_option_values(self):
        settings = json.loads(main.CONFIG.read_text())
        settings['afmuse_fields'] = {name: f'fldAfmuse{i}' for i, name in enumerate(main.AFMUSE_COLUMNS.values())}
        path = self.root/'afmuse-config.json'
        save_private(path, settings)
        loaded = main.config(path)
        self.assertEqual(loaded['fields'][main.RESULT], settings['afmuse_fields']['Afmuse 成品'])
        self.assertEqual(loaded['trigger_values'], ['替换logo', '替换语言'])
        settings['afmuse_fields']['Afmuse 成品'] = settings['fields'][main.RESULT]
        save_private(path, settings)
        with self.assertRaises(ValueError):
            main.config(path)


class WeeklyListenerTests(MainFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.settings['table_id'] = main.WEEKLY_TABLE
        self.client = Feishu(main.WEEKLY_TABLE)
        self.state = main.MainState(self.root / 'weekly', self.settings)
        self.runner = main.MainRunner(self.state, self.settings, api_factory=lambda: API(self.backend),
                                      feishu=self.client, poll_interval=.01)

    async def test_pilot_reuses_verified_logo_and_keeps_other_rows_unclaimed(self):
        other = row()
        other['record_id'] = 'recOther'
        self.client.rows['recOther'] = other
        path = self.root / 'result.mp4'
        path.write_bytes(b'result')
        source = main.source_identity(self.client.rows['recMain']['fields'][main.SOURCE][0])
        receipt = {'job_id': 'existing-job', 'output': {'path': str(path), 'name': path.name,
            'size': 6, 'sha256': digest(path), 'full_decode_passed': True}}
        save_private(self.state.root / 'admission-gate.json', {'table_id': main.WEEKLY_TABLE, 'mode': 'pilot',
            'pilot': ['recMain'], 'hold': [], 'reuse': {'recMain': {'source': source, 'receipt': receipt}}})
        self.start()
        await self.until(lambda: 'recMain' in self.state.items and self.state.get('recMain')['stage'] == 'verified')
        self.assertEqual(self.state.get('recMain')['job_id'], 'existing-job')
        self.assertNotIn('recOther', self.state.items)
        self.assertFalse(self.backend.logos)
        self.assertEqual(self.client.rows['recMain']['fields'][main.RESULT][0]['file_token'], 'result-token')
        with self.assertRaises(ValueError):
            main.MainState(self.state.root, {**self.settings, 'table_id': main.TABLE})

    async def test_weekly_afmuse_claim_cannot_reuse_an_afizzy_result(self):
        settings = json.loads(main.CONFIG.read_text())
        settings['table_id'] = main.WEEKLY_TABLE
        settings['expected_account'] = self.settings['expected_account']
        settings['afmuse_fields'] = {name: f'fldAfmuse{i}' for i, name in enumerate(main.AFMUSE_COLUMNS.values())}
        cfg = self.root/'weekly-afmuse-config.json'
        save_private(cfg, settings)
        settings = main.config(cfg)
        state = main.MainState(self.root/'weekly-afmuse', settings)
        save_private(state.root/'admission-gate.json', {
            'table_id': main.WEEKLY_TABLE, 'mode': 'pilot', 'pilot': ['recMain'],
            'hold': [], 'reuse': {'recMain': {'source': 'Afizzy-only receipt'}},
        })
        self.client.rows['recMain'] = row(action='替换语言')
        self.client.rows['recMain']['fields'].update({main.PRODUCT_FIELD: 'afmuse', main.LANGUAGE: ['韩语']})
        other = row()
        other['record_id'] = 'recOther'
        other['fields'][main.PRODUCT_FIELD] = 'afmuse'
        self.client.rows['recOther'] = other
        with (patch.object(main.MainRunner, 'validate_destination_fields'),
              patch.object(API, 'translation_settings', return_value={'available': True, 'enabled': ['ko']})):
            runner = main.MainRunner(state, settings, api_factory=lambda: API(self.backend),
                                     feishu=self.client, poll_interval=.01)
            runner._admit()
        self.assertEqual(set(state.items), {'recMain'})
        self.assertEqual((state.items['recMain']['product'], state.items['recMain']['languages']), ('afmuse', ['ko']))
        self.assertNotIn('weekly_logo_receipt', state.items['recMain'])


class MainTests(MainFixture):
    async def test_logo_trigger_waits_for_product_and_clearing_it_holds_original_claim(self):
        self.runner.require_product = True
        fields = self.client.rows['recMain']['fields']
        self.runner._admit()
        self.assertNotIn('recMain', self.state.items)
        self.assertFalse(any(method == 'PUT' for method, *_ in self.client.calls))
        fields['产品'] = 'afmuse'
        self.runner._admit()
        self.assertEqual(self.state.items['recMain']['product'], 'afmuse')
        self.assertTrue(self.runner._eligible('recMain'))
        fields.pop('产品')
        self.assertFalse(self.runner._eligible('recMain'))
        self.assertEqual(self.state.get('recMain')['stage'], 'queued')

    async def test_afmuse_product_is_frozen_at_admission_without_altering_afizzy_fingerprint(self):
        entry = row()
        old = main.input_fingerprint(entry)
        entry['fields']['产品'] = 'afizzy'
        self.assertEqual(main.input_fingerprint(entry), old)
        self.assertNotIn('product', main.plan(entry))
        entry['fields']['产品'] = 'afmuse'
        afmuse = main.plan(entry)
        self.assertEqual(afmuse['product'], 'afmuse')
        self.assertEqual(afmuse['brand'], 'Afmuse')
        self.assertNotEqual(afmuse['input_fingerprint'], old)
        self.client.rows['recMain'] = entry
        self.settings['video_logo_policy'] = main.FIXED_LOGO_POLICY
        self.runner._admit()
        self.assertEqual(self.state.items['recMain']['product'], 'afmuse')
        self.assertNotIn('video_logo_policy', self.state.items['recMain'])
        self.client.rows['recMain']['fields']['产品'] = 'afizzy'
        self.assertFalse(self.runner._eligible('recMain'))

    def risk_schema(self):
        field = {'field_name': main.USAGE_RISK, 'field_id': 'field-risk', 'type': 3,
                 'property': {'options': [{'name': option} for option in LOGO_USAGE_RISKS]}}
        self.settings['fields'][main.USAGE_RISK] = field['field_id']
        return SCHEMA + [field]

    def test_usage_risk_comes_from_platform_report_and_missing_is_not_clear(self):
        clean = {'status': 'done', 'residual_frames': [], 'smudge_frames': []}
        for report, flag, expected in [
            (clean, False, '未发现风险'),
            (None, False, '未评估'),
            (clean, True, '待复查'),
            ({**clean, 'review': ['品牌框与人物重叠，需人工查看']}, False, '待复查'),
            ({**clean, 'smudge_frames': [7]}, False, '高风险'),
            ({**clean, 'warnings': ['浮动水印全屏擦除没做完，可能有残留']}, False, '高风险'),
        ]:
            with self.subTest(expected=expected, report=report, flag=flag):
                result = logo_review_fields({'logo_replace_view': {'flagged': flag, 'report': report}})
                self.assertEqual(result['logo_usage_risk'], expected)

    async def test_verified_historical_risk_is_filled_only_for_matching_attachment(self):
        self.runner.validate_destination_fields(self.risk_schema())
        self.runner._admit()
        value = self.state.get('recMain')
        value.update(stage='verified', job_id='old-job', feishu_token='delivered',
                     visual_review_flagged=True, visual_review_message='平台建议人工查看：第 2 张截图仍能看到原品牌')
        self.state.put('recMain', value)
        row_fields = self.client.rows['recMain']['fields']
        row_fields[main.RESULT] = [{'file_token': 'other'}]
        self.runner._sync_progress()
        self.assertNotIn(main.USAGE_RISK, row_fields)
        row_fields[main.RESULT] = [{'file_token': 'delivered'}]
        self.runner._sync_progress()
        self.assertEqual(row_fields[main.USAGE_RISK], '高风险')
        self.assertEqual(self.state.get('recMain')['stage'], 'verified')
        self.assertEqual(self.backend.logos, [])

    async def test_new_logo_policy_submits_on_device_and_delivers_only_composed_result(self):
        self.settings['video_logo_policy'] = main.FIXED_LOGO_POLICY
        story = {'result_file': 'logo/result.mp4', 'sha256': 'a' * 64}
        device = API(self.backend)
        device.authenticate = Mock(return_value={'account_id': 'account-a', 'scopes': ['read', 'run', 'download']})
        device.logo_replace = Mock(side_effect=device.smart_logo)
        self.runner.fixed_logo_api_factory = lambda: device

        def finish(api, job, checkpoint, output):
            self.assertIs(api, device)
            final = output / job['id'] / 'fixed-logo-with-cta.mp4'
            final.parent.mkdir(parents=True, exist_ok=True)
            final.write_bytes(b'composed')
            return {'path': str(final), 'size': final.stat().st_size, 'sha256': digest(final),
                    'logo_input': story, 'cta_id': 'cta-en', 'language': 'en', 'full_decode_passed': True,
                    'visual_review_flagged': False, 'visual_review_message': None}

        self.client.tokens['result-token'] = {'name': 'source_logo_cta.mp4', 'size': len(b'composed')}
        with patch('ua_workflows.replica_main_fixed_logo.require_fixed_logo_tools'), \
             patch('ua_workflows.replica_main_fixed_logo.fixed_submission_options', return_value=10) as prepare, \
             patch('ua_workflows.replica_main_fixed_logo.finish_fixed_logo', side_effect=finish):
            self.start()
            await self.until(lambda: bool(self.state.items) and self.state.get('recMain')['stage'] == 'verified')
            prepare.assert_called_once()
        device.logo_replace.assert_called_once()
        self.assertEqual(device.logo_replace.call_args.args[1], FIXED_LOGO_OPTIONS)
        self.assertEqual(self.backend.logos, ['job-source'])
        self.assertEqual(self.backend.downloads, [])
        self.assertEqual(self.client.rows['recMain']['fields'][main.RESULT][0]['name'], 'source_logo_cta.mp4')
        self.assertEqual(self.state.get('recMain')['fixed_logo_input'], story)

    async def test_existing_admission_keeps_its_policy_and_wrong_device_account_is_blocked(self):
        self.runner._admit()
        self.settings['video_logo_policy'] = main.FIXED_LOGO_POLICY
        self.runner._admit()
        self.assertFalse(self.runner._uses_fixed_logo('recMain'))
        self.runner.fixed_logo_api_factory = lambda: Mock(
            authenticate=Mock(return_value={'account_id': 'wrong', 'scopes': ['read', 'run', 'download']}))
        with self.assertRaises(ReplicaError) as error:
            self.runner._fixed_logo_api()
        self.assertEqual(error.exception.code, 'account_changed')
        self.assertEqual(self.backend.logos, [])

    async def test_failure_writeback_is_readable_but_durable_error_stays_original(self):
        self.runner._admit()
        raw = 'apiverse 视频任务失败：output audio may be related to copyright restrictions. Request id: fixture-secret'
        value = self.state.get('recMain')
        value.update(stage='failed', error=raw)
        self.state.put('recMain', value)
        self.runner._sync_progress()
        fields = self.client.rows['recMain']['fields']
        self.assertIn('输出音频可能涉及版权限制', fields[main.MESSAGE])
        self.assertNotIn('Request id', fields[main.MESSAGE])
        self.assertEqual(fields[main.PROGRESS], '失败')
        self.assertEqual(self.state.get('recMain')['error'], raw)
        self.assertEqual(self.backend.uploads, [])
        self.assertEqual(self.backend.logos, [])

    async def test_unknown_upload_writeback_keeps_no_replay_explanation(self):
        self.runner._admit()
        value = self.state.get('recMain')
        value.update(stage='upload_unknown', error='read_failed')
        self.state.put('recMain', value)
        self.runner._sync_progress()
        fields = self.client.rows['recMain']['fields']
        self.assertIn('是否成功尚未确认', fields[main.MESSAGE])
        self.assertIn('请勿重复提交', fields[main.MESSAGE])
        self.assertEqual(self.state.get('recMain')['stage'], 'upload_unknown')
        self.assertEqual(self.backend.uploads, [])

    async def test_direct_video_without_date_completes_once_and_keeps_business_fields(self):
        fields = self.client.rows['recMain']['fields']
        for name in ['目标日期', '广告主', '文案语言']:
            fields.pop(name)
        fields[main.TYPE] = ['替换logo']
        before = copy.deepcopy(fields)
        self.start()
        await self.until(lambda: bool(self.state.items) and self.state.get('recMain')['stage'] == 'verified')
        self.assertIsNone(self.state.items['recMain']['target_date'])
        for name, value in before.items():
            if name != main.STATUS:
                self.assertEqual(fields[name], value)
        self.assertNotIn('目标日期', fields)
        self.assertNotIn('广告主', fields)
        self.runner._control_once()
        self.runner._upload_once()
        self.assertEqual(self.backend.uploads, ['job-source'])
        self.assertEqual(self.backend.logos, ['job-source'])

    async def test_direct_video_translation_with_empty_date_completes(self):
        self.client.rows['recMain'] = row(None, '替换语言')
        self.client.rows['recMain']['fields']['目标日期'] = ''
        self.start()
        await self.until(lambda: bool(self.state.items) and self.state.get('recMain')['stage'] == 'verified')
        self.assertEqual(self.backend.logos, ['job-source'])
        self.assertEqual(self.backend.translations, [('job-source', ['ja'])])
        self.assertEqual(self.client.rows['recMain']['fields']['目标日期'], '')

    async def test_undated_admission_survives_restart_and_blank_readback(self):
        fields = self.client.rows['recMain']['fields']
        fields['目标日期'] = ''
        self.runner._admit()
        execution = self.state.items['recMain']['execution_id']
        fields.pop('目标日期')
        state = main.MainState(self.root, self.settings)
        runner = main.MainRunner(state, self.settings, api_factory=lambda: API(self.backend), feishu=self.client)
        runner._admit()
        self.assertTrue(runner._eligible('recMain'))
        runner.check_delivery_record(self.client.rows['recMain'], state.items['recMain'])
        self.assertEqual(state.items['recMain']['execution_id'], execution)
        self.assertEqual(self.backend.uploads, [])

    async def test_undated_source_changes_block_upload_and_delivery(self):
        fields = self.client.rows['recMain']['fields']
        fields.pop('目标日期')
        self.runner._admit()
        before = copy.deepcopy(fields)
        for mutation in [lambda f: f.update({'目标日期': '2026-11-20'}),
                         lambda f: f.update({'素材类型': '图片'}),
                         lambda f: f[main.SOURCE][0].update(file_token='changed')]:
            with self.subTest(mutation=mutation):
                fields.clear()
                fields.update(copy.deepcopy(before))
                mutation(fields)
                self.assertFalse(self.runner._eligible('recMain'))
                with self.assertRaises(ValueError):
                    self.runner.check_delivery_record(self.client.rows['recMain'], self.state.items['recMain'])
        self.assertEqual(self.backend.uploads, [])

    async def test_invalid_nonempty_date_stays_blocked_and_pool_still_requires_date(self):
        from ua_workflows.replica_request_pool import plan_request
        for date in ['today', '2026/11/20', 1795162457]:
            with self.subTest(date=date):
                candidate = row()
                candidate['fields']['目标日期'] = date
                with self.assertRaises(main.DemandBlocked):
                    main.plan(candidate)
        candidate = row()
        candidate['fields'].pop('目标日期')
        with self.assertRaises(main.DemandBlocked):
            plan_request({'record_id': 'recMain', 'fields': main.request_fields(candidate['fields'], 'recMain')}, candidate)

    async def test_multiselect_translation_with_logo_uses_one_translation_workflow(self):
        self.client.rows['recMain'] = row(None, '替换语言')
        self.client.rows['recMain']['fields'][main.TYPE] = ['替换logo', '替换语言']
        self.start()
        await self.until(lambda: self.state.get('recMain')['stage'] == 'verified' if self.state.items else False)
        self.assertEqual(self.backend.logos, ['job-source'])
        self.assertEqual(self.backend.translations, [('job-source', ['ja'])])
        self.assertEqual(self.backend.translation_options['job-source']['parts'], ['text', 'voice'])

    async def test_multiselect_logo_only_is_admitted(self):
        self.client.rows['recMain'] = row(None, '替换logo')
        self.client.rows['recMain']['fields'][main.TYPE] = ['替换logo']
        self.start()
        await self.until(lambda: self.state.get('recMain')['stage'] == 'verified' if self.state.items else False)
        self.assertEqual(self.backend.logos, ['job-source'])
        self.assertEqual(self.backend.translations, [])

    def test_type_schema_accepts_single_and_multi_select(self):
        import copy
        schema = copy.deepcopy(SCHEMA)
        next(field for field in schema if field['field_name'] == main.TYPE)['type'] = 4
        self.runner.validate_destination_fields(schema)

    async def test_unchanged_progress_uses_one_snapshot_without_per_record_reads(self):
        self.runner._admit()
        self.runner._sync_progress()
        # Real Feishu omits an empty text cell after a clear, unlike this fake.
        self.client.rows['recMain']['fields'].pop(main.MESSAGE, None)
        self.client.calls.clear()
        self.runner._sync_progress()
        self.assertEqual(len(self.client.calls),1)
        self.assertTrue(self.client.calls[0][1].endswith('/records/search'))
        self.assertEqual(self.backend.uploads,[])

    async def test_null_progress_message_does_not_trigger_write(self):
        self.runner._admit()
        self.runner._sync_progress()
        self.client.rows['recMain']['fields'][main.MESSAGE] = None
        self.client.calls.clear()
        self.runner._sync_progress()
        self.assertEqual(len(self.client.calls), 1)
        self.assertTrue(self.client.calls[0][1].endswith('/records/search'))
        self.assertEqual(self.backend.uploads, [])

    async def test_old_progress_message_is_cleared_once(self):
        self.runner._admit()
        self.runner._sync_progress()
        self.client.rows['recMain']['fields'][main.MESSAGE] = 'old error'
        self.client.calls.clear()
        self.runner._sync_progress()
        writes = [call for call in self.client.calls if call[0] == 'PUT']
        self.assertEqual(len(writes), 1)
        self.assertEqual(writes[0][2]['json']['fields'][main.MESSAGE], '')
        self.client.rows['recMain']['fields'].pop(main.MESSAGE, None)
        self.client.calls.clear()
        self.runner._sync_progress()
        self.assertEqual(len(self.client.calls), 1)
        self.assertEqual(self.backend.uploads, [])

    async def test_only_logo_option_can_be_queried_without_referencing_removed_language_option(self):
        self.client.rows={'recMain':row(None,'替换logo')}
        self.assertEqual([r['record_id'] for r in self.runner.requested_rows()],['recMain'])
        self.assertEqual(self.backend.uploads,[])

    async def test_nonempty_unsupported_options_are_filtered_locally(self):
        self.client.rows={'recMain':row(None,'替换人物')}
        self.assertEqual(self.runner.requested_rows(),[])
        self.runner._control_once();self.runner._upload_once()
        self.assertEqual(self.backend.uploads,[])

    async def test_no_request_never_starts_regardless_of_hidden_status(self):
        with patch('ua_workflows.replica_request_entry.SourceEntry') as creator:
            for status in [None,'新建','修改中','已完成','已验收','结果返回']:
                self.client.rows['recMain']['fields'][main.STATUS]=status
                self.client.rows['recMain']['fields'].pop(main.TYPE,None)
                self.runner._control_once();self.runner._upload_once()
            creator.assert_not_called()
        self.assertEqual(self.state.items,{})
        self.assertEqual(self.backend.uploads,[])

    async def test_logo_full_roundtrip_same_row_no_pool_no_duplicates(self):
        self.client.rows['recMain']=row(None); original=copy.deepcopy(self.client.rows['recMain']['fields'])
        schema = self.risk_schema()
        self.client.listing = Mock(return_value=schema)
        self.backend.logo_review_report = {
            'residual_frames': [2, 5], 'smudge_frames': [7],
            'review': ['品牌字样边缘需复查'], 'warnings': ['建议核对片尾'],
            'trim': {'warnings': ['6.37 秒附近转场切点调整至 6.500 秒']},
        }
        self.start();await self.until(lambda:self.client.rows['recMain']['fields'].get(main.USAGE_RISK)=='高风险')
        f=self.client.rows['recMain']['fields']
        self.assertEqual(f[main.RESULT][0]['file_token'],'result-token')
        self.assertEqual(f[main.PROGRESS], '已完成')
        self.assertEqual(f[main.STATUS], '结果返回')
        self.assertEqual(f[main.MESSAGE], '平台建议人工查看：第 2、5 张截图仍能看到原品牌；第 7 张截图有糊块；'
                         '品牌字样边缘需复查；建议核对片尾；6.37 秒附近转场切点调整至 6.500 秒')
        self.assertTrue(self.state.get('recMain')['visual_review_flagged'])
        for name in [main.SOURCE,main.TYPE,main.LANGUAGE,'目标日期','素材类型','广告主']:
            self.assertEqual(f[name],original[name])
        self.assertEqual(self.state.get('recMain')['stage'],'verified')
        self.assertEqual(list(self.client.rows),['recMain'])
        self.assertEqual(self.backend.logos,['job-source'])
        f[main.STATUS]='已验收';self.runner._events['control'].set()
        await self.until(lambda:f[main.STATUS]=='结果返回')
        self.assertEqual(len(self.backend.uploads),1);self.assertEqual(len(self.backend.logos),1)
        self.assertNotIn('request_table_id',self.state.scope)

    async def test_other_types_never_admitted_or_submitted(self):
        for action in ['替换人物']:
            self.client.rows['recMain']=row('已验收',action)
            # Server-side query excludes these; stale candidates cannot authorize admission.
            with patch.object(self.runner,'requested_rows',return_value=[self.client.rows['recMain']]):
                self.runner._control_once();self.runner._upload_once()
            self.assertNotIn(main.PROGRESS,self.client.rows['recMain']['fields'])
            with self.assertRaises(main.DemandBlocked):main.plan(self.client.rows['recMain'])
        self.assertEqual(self.state.items,{})
        self.assertEqual(self.backend.uploads,[]);self.assertEqual(self.backend.translations,[])
        self.assertEqual(self.backend.routes,set());self.assertEqual(self.backend.logos,[])

    async def test_existing_output_is_preserved_and_not_submitted(self):
        r=row('已验收');r['fields'][main.RESULT]=[{'file_token':'historic'}];self.client.rows['recMain']=r
        self.runner._control_once();self.runner._upload_once()
        self.assertEqual(self.backend.uploads,[]);self.assertEqual(r['fields'][main.RESULT],[{'file_token':'historic'}])
        self.assertNotIn(main.PROGRESS,r['fields'])

    async def test_mutated_source_or_input_or_new_result_blocks_before_upload(self):
        for mutation in [lambda f:f[main.SOURCE][0].update(file_token='changed'),
                         lambda f:f.pop(main.TYPE),
                         lambda f:f.update({main.RESULT:[{'file_token':'external'}]})]:
            with self.subTest(mutation=mutation):
                self.client.rows['recMain']=row('已验收');self.state.items.clear();self.state.scope['items']=[]
                path=self.root/'admissions/recMain.json';path.unlink(missing_ok=True)
                self.runner._admit();mutation(self.client.rows['recMain']['fields']);self.runner._upload_once()
                self.assertEqual(self.state.get('recMain')['stage'],'needs_review')
        self.assertEqual(self.backend.uploads,[])

    async def test_missing_checkpoint_never_reuses_foreign_execution_id(self):
        self.client.rows['recMain']=row('已验收');self.client.rows['recMain']['fields'][main.EXECUTION]='foreign'
        self.runner._admit();self.assertEqual(self.state.items,{})
        self.assertEqual(self.client.rows['recMain']['fields'][main.EXECUTION],'foreign')

    async def test_wrong_schema_and_temporary_query_failures(self):
        bad=copy.deepcopy(SCHEMA);bad[0]['field_id']='changed'
        with self.assertRaises(ValueError):self.runner.validate_destination_fields(bad)
        with patch.object(self.client,'call',side_effect=ValueError('code=1254607')):
            with self.assertRaises(ReplicaError) as found:self.runner.requested_rows()
            self.assertEqual(found.exception.code,'read_failed')

    async def test_query_pagination_is_read_only_and_main_table_only(self):
        with patch.object(self.client,'call',side_effect=[{'items':[row('已验收')],'has_more':True,'page_token':'next'},
                                                        {'items':[],'has_more':False}]) as call:
            self.assertEqual(len(self.runner.requested_rows()),1)
            self.assertEqual(call.call_args_list[1].kwargs['params']['page_token'],'next')

    async def test_hidden_status_does_not_gate_request_or_upload(self):
        for status in [None,'新建','修改中','已完成','已验收','结果返回']:
            with self.subTest(status=status):
                r=row(status);self.client.rows['recMain']=r
                self.assertEqual(main.plan(r)['action'],'替换logo')
        self.runner._admit()
        self.client.rows['recMain']['fields'][main.STATUS]='修改中'
        self.assertTrue(self.runner._eligible('recMain'))
        self.runner._upload_once()
        self.assertEqual(len(self.backend.uploads),1)


if __name__=='__main__':unittest.main()
