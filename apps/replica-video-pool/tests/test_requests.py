import sys
from pathlib import Path
import unittest
from contextlib import contextmanager
from tempfile import TemporaryDirectory
from copy import deepcopy

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from logo_requests import Requests, RequestError, MAIN, POOL, SOURCE

class FakeFeishu:
    def __init__(self):
        self.rows = []
        self.creations = 0
        self.fail = False
        self.source = {'record_id': 'recOrigin', 'fields': {SOURCE: [{'file_token': 'origin-token'}]}}

    def call(self, method, path, **kwargs):
        if MAIN in path and path.endswith('batch_get'):
            return {'records': [deepcopy(self.source)]}
        assert POOL in path
        if path.endswith('search'):
            return {'items': deepcopy(self.rows), 'has_more': False}
        if method == 'POST':
            self.creations += 1
            if self.fail:
                raise TimeoutError
            self.rows.append({'record_id': f'recNew{self.creations}',
                              'fields': deepcopy(kwargs['json']['fields'])})
            return {'record': deepcopy(self.rows[-1])}
        record, = [r for r in self.rows if path.endswith('/' + r['record_id'])]
        record['fields'].update(kwargs['json']['fields'])
        return {'record': deepcopy(record)}

class TestIntake(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.client = FakeFeishu()
        self.service = Requests(Path(self.temp.name), self.client)
        self.source = {'_record_id': 'recOrigin', '_file_token': 'origin-token', 'name': '样片'}

    def submit(self, lang, product='afmuse'):
        return self.service.intake(self.source, [{'product': product, 'action': 'translation', 'languages': [lang]}],
                                   {'display_name': '测试成员'})[0]

    def test_idempotency_and_new_languages_stay_in_original_record(self):
        first = self.submit('日语')
        self.assertTrue(self.submit('日语')['reused'])
        self.assertEqual(first['id'], self.submit('德语')['id'])
        self.assertEqual(self.client.creations, 1)
        self.assertEqual(self.client.rows[0]['fields']['目标语言'], ['日语', '德语'])
        self.assertNotEqual(first['id'], self.submit('英语', 'afizzy')['id'])

    def test_unknown_create_is_never_retried_blindly(self):
        self.client.fail = True
        with self.assertRaises(RequestError): self.submit('日语')
        self.client.fail = False
        with self.assertRaises(RequestError): self.submit('日语')
        self.assertEqual(self.client.creations, 1)

    def test_existing_main_execution_is_held_for_reuse(self):
        self.client.source['fields'].update({'产品': 'afmuse', '复刻执行标识': 'booked'})
        self.assertEqual(self.submit('日语')['status'], '沿原任务查询')

    def test_source_mismatch_blocks_generation_intake(self):
        self.client.source['fields'][SOURCE][0]['file_token'] = 'new-token'
        with self.assertRaises(RequestError): self.submit('日语')
        self.assertEqual(self.client.creations, 0)
