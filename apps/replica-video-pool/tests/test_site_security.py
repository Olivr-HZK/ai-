import http.client
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import unittest

from site_server import SiteServer
from test_requests import FakeFeishu


class TestSecurity(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.secret = self.root/'secret.json'
        self.secret.write_text(json.dumps({
            'clientId': 'fixture-imitator', 'clientSecret': 'fixture-only',
            'tokenEndpointAuthMethod': 'client_secret_basic',
        }))
        self.secret.chmod(0o600)
        config = self.root/'sso.json'
        config.write_text(json.dumps({
            'issuer': 'https://auth.upupup.today/realms/guru', 'client_id': 'fixture-imitator',
            'base_url': 'https://imitator.myguru.cn', 'token_endpoint_auth_method': 'client_secret_basic',
            'client_secret_file': str(self.secret), 'admin_subjects': [], 'allowed_subjects': [],
            'access_policy': 'guru_realm_members',
        }))
        self.server = SiteServer(0, self.root, self.root, self.root, self.root, config, False)
        Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def request(self, method, path, **headers):
        c = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=3)
        c.request(method, path, headers={'Host': 'imitator.myguru.cn', **headers})
        r = c.getresponse()
        return r.status, r.read(), r.getheader('Set-Cookie')

    def test_private_assets_and_writes_require_real_identity(self):
        for route in ('/api/feed', '/video/2026-12-20/R0001', '/api/history/2026-12-20/R0001'):
            self.assertEqual(self.request('GET', route)[0], 401)
        self.assertEqual(self.request('GET', '/')[0], 200)
        self.assertEqual(self.request('GET', '/', Host='external.invalid')[0], 403)
        self.assertEqual(self.request('POST', '/api/requests', Origin='https://external.invalid')[0], 403)
        self.assertEqual(self.request('POST', '/api/requests', Origin='https://imitator.myguru.cn')[0], 401)

    def test_company_realm_policy_does_not_demand_subject_allowlist(self):
        sso = self.server.identity.sso
        self.assertTrue(sso.subject_allowed('member-other-than-owner'))
        self.assertFalse(sso.subject_allowed(''))

    def test_trial_only_accepts_one_request_from_selected_member(self):
        member = {'id': 'selected-member'}
        self.server.trial_user = member['id']
        calls = []

        class Queue:
            def intake(self, row, variants, user):
                calls.append((row, variants, user))
                return [{'id': 'recTrial'}]

        self.server.queue = Queue
        self.assertFalse(self.server.can_submit({'id': 'other-member'}))
        self.assertTrue(self.server.can_submit(member))
        row = {'id': '2026-12-20/R0001', '_record_id': 'recOrigin'}
        variants = [{'product': 'afmuse', 'action': 'logo', 'languages': []}]
        self.assertEqual(self.server.submit(row, variants, member), [{'id': 'recTrial'}])
        self.assertFalse(self.server.can_submit(member))
        from logo_requests import RequestError
        with self.assertRaises(RequestError):
            self.server.submit(row, variants, member)
        self.assertEqual(len(calls), 1)

    def test_login_cookie_is_isolated_and_secure(self):
        self.server.identity.sso.begin = lambda: ('https://auth.upupup.today/test', 'fixture-browser-binding')
        status, _, cookie = self.request('GET', '/auth/login')
        self.assertEqual(status, 303)
        self.assertIn('Secure', cookie)
        self.assertIn('HttpOnly', cookie)
        self.assertIn('SameSite=Lax', cookie)

    def test_intake_only_records_each_product_via_http(self):
        from logo_requests import Requests
        client = FakeFeishu()
        self.server.intake_only = True
        self.server.allow_submit = True
        self.server.identity.sso.user = lambda token: {'id': 'member', 'display_name': '成员'} if token == 'fixture' else None
        self.server.queue = lambda: Requests(self.root/'queue', client)
        from site_server import SiteHandler
        from unittest.mock import patch
        source = {'id': '2026-12-20/R0001', '_record_id': 'recOrigin',
                  '_file_token': 'origin-token', 'name': '测试原件'}
        variants = [{'product': 'afmuse', 'action': 'translation', 'languages': ['日语']},
                    {'product': 'afizzy', 'action': 'translation', 'languages': ['德语']}]
        connection = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=3)
        with patch.object(SiteHandler, 'row', return_value=source):
            connection.request('POST', '/api/requests', json.dumps({'source': source['id'], 'variants': variants}),
                               {'Host': 'imitator.myguru.cn', 'Origin': 'https://imitator.myguru.cn',
                                'Cookie': 'imitator_session=fixture', 'Content-Type': 'application/json'})
            response = connection.getresponse()
            self.assertEqual(response.status, 200)
            payload = json.loads(response.read())['requests']
        connection.close()
        self.assertEqual([(r['product'], r['languages'], r['status']) for r in payload],
                         [('afmuse', ['日语'], '待执行'), ('afizzy', ['德语'], '待执行')])
