"""Authenticated Imitator origin. Keep the localhost preview separate."""
import argparse
from hashlib import sha256
from http.server import ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import threading
from urllib.parse import parse_qs, urlsplit

from history import HASH, LANGUAGE_NAMES, verify_result
from logo_requests import POOL, Requests, RequestError, lock, private_save
from server import Handler, PreviewServer, ROOT, STATIC
from site_auth import Sessions, Problem, cookie, named_cookie

class SiteHandler(Handler):
    def valid_host(self):
        return self.headers.get('Host') == 'imitator.myguru.cn'

    def session(self, name='imitator_session'):
        return named_cookie(self.headers.get('Cookie'), name)

    def redirect(self, location, *values):
        self.send_response(303)
        self.send_header('Location', location)
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Referrer-Policy', 'no-referrer')
        self.send_header('Content-Length', '0')
        for value in values:
            self.send_header('Set-Cookie', value)
        self.end_headers()

    def handle_read(self, head=False):
        if not self.valid_host():
            self.send_error(403)
            return
        parsed = urlsplit(self.path)
        path = parsed.path
        if path.startswith('/auth/'):
            if head:
                self.send_error(405)
            else:
                self.auth_read(parsed)
            return
        if path == '/healthz':
            self.send_json({'ok': True, 'auth_required': True}, head)
            return
        user = self.server.identity.sso.user(self.session())
        if path == '/api/me':
            self.send_json({'preview': False, 'authenticated': bool(user),
                            'can_submit': self.server.can_submit(user),
                            'intake_only': self.server.intake_only,
                            'intake_trial': bool(user and self.server.trial_user == user.get('id')),
                            'name': user.get('display_name') if user else None}, head)
            return
        if path != '/' and path[1:] not in STATIC and not user:
            self.send_json({'error': '请先用 Guru 登录'}, head, status=401)
            return
        if path.startswith('/api/queue/'):
            match = re.fullmatch(r'/api/queue/(20[0-9]{2}-[0-9]{2}-[0-9]{2})/(R[0-9]+)', path)
            row = self.row(*match.groups()) if match else None
            if not row:
                self.send_error(404)
                return
            try:
                queue = self.server.queue()
                values = [{**queue.summary(r), 'media': self.outputs(r)} for r in queue.key_rows(row['_record_id'])]
            except Exception:
                self.send_json({'error': '飞书需求暂时无法读取'}, head, status=503)
                return
            self.send_json({'requests': values}, head)
            return
        if path.startswith('/queue-result/'):
            match = re.fullmatch(r'/queue-result/(rec[A-Za-z0-9]+)/([a-z0-9]+)', path)
            if not match:
                self.send_error(404)
                return
            rid, variant = match.groups()
            try:
                row = self.server.queue().record(POOL, rid)
                result = self.output(row, variant)
                if not result or not verify_result(result['_path'], result['_size'],
                                                   result['_path'].stat().st_mtime_ns, result['_sha']):
                    self.send_error(404)
                    return
                self.video(result, head)
            except (OSError, ValueError, TypeError, KeyError):
                self.send_error(404)
            return
        super().handle_read(head)

    def output(self, row, variant):
        rid = row['record_id']
        parent = (self.server.state/'jobs'/rid).resolve()
        if not parent.is_relative_to(self.server.state/'jobs'):
            return None
        journal = parent/'delivery'/f'{variant}.json'
        if not journal.is_file():
            return None
        receipt = json.loads(journal.read_text())
        tokens = {a.get('file_token') for a in row['fields'].get('复刻结果') or []}
        if receipt.get('stage') != 'complete' or not receipt.get('token') or receipt['token'] not in tokens:
            return None
        file = receipt.get('file') or {}
        path = Path(file.get('path', '')).resolve()
        if (not file.get('path') or not path.is_relative_to(parent) or path.suffix.lower() != '.mp4'
                or not HASH.fullmatch(file.get('sha256') or '') or not path.is_file()
                or path.stat().st_size != file.get('size')):
            return None
        return {'_path': path, '_size': file['size'], '_sha': file['sha256'],
                'name': file['name'], 'language': LANGUAGE_NAMES.get(variant, ''),
                'video': f'/queue-result/{rid}/{variant}'}

    def outputs(self, row):
        rid = row['record_id']
        if not re.fullmatch(r'rec[A-Za-z0-9]+', rid):
            return []
        results = []
        for path in (self.server.state/'jobs'/rid/'delivery').glob('*.json'):
            if re.fullmatch(r'[a-z0-9]+', path.stem) and (item := self.output(row, path.stem)):
                results.append({key: value for key, value in item.items() if not key.startswith('_')})
        return results

    def auth_read(self, parsed):
        sessions = self.server.identity
        sso = sessions.sso
        try:
            if parsed.path == '/auth/login':
                location, binding = sso.begin()
                self.redirect(location, cookie('imitator_oidc', binding, 300, '/auth'))
            elif parsed.path == '/auth/callback':
                token = sso.callback_login(parse_qs(parsed.query, keep_blank_values=True), self.session('imitator_oidc'))
                sessions.rotate(self.session())
                self.redirect('/', cookie('imitator_session', token, 28800),
                              cookie('imitator_oidc', '', 0, '/auth'))
            elif parsed.path == '/auth/logged-out':
                values = parse_qs(parsed.query).get('state', [])
                if len(values) != 1:
                    raise Problem('登出状态无效', 401)
                sso.complete_logout(values[0])
                self.redirect('/')
            else:
                self.send_error(404)
        except Problem:
            self.redirect('/?auth_error=1', cookie('imitator_oidc', '', 0, '/auth'))

    def do_POST(self):
        auth = self.server.identity.sso
        if not self.valid_host() or self.headers.get('Origin') != auth.base:
            self.send_error(403)
            return
        user = auth.user(self.session())
        if not user:
            self.send_json({'error': '请先用 Guru 登录'}, False, status=401)
            return
        path = urlsplit(self.path).path
        if path == '/auth/logout':
            self.redirect(auth.logout(self.session()), cookie('imitator_session', '', 0))
            return
        if path != '/api/requests' or not self.server.can_submit(user):
            self.send_json({'error': '提交尚未启用'}, False, status=403)
            return
        if self.headers.get('Content-Type') != 'application/json':
            self.send_error(415)
            return
        try:
            length = int(self.headers.get('Content-Length', '0'))
            if not 0 < length <= 20000:
                self.send_error(413)
                return
            payload = json.loads(self.rfile.read(length))
            match = re.fullmatch(r'(20[0-9]{2}-[0-9]{2}-[0-9]{2})/(R[0-9]+)', payload.get('source', ''))
            row = self.row(*match.groups()) if match else None
            if not row:
                raise RequestError('原视频缺少已核验入库记录', 409)
            records = self.server.submit(row, payload.get('variants'), user)
            self.send_json({'requests': records}, False)
        except RequestError as exc:
            self.send_json({'error': str(exc)}, False, status=exc.status)
        except (ValueError, TypeError, AttributeError):
            self.send_json({'error': '出片配置无效或暂时无法核验'}, False, status=400)
        except Exception:
            self.send_json({'error': '提交结果暂时无法确认，请先查看已有需求'}, False, status=503)


class SiteServer(PreviewServer):
    def __init__(self, port, archive, cache, worker, state, config, allow_submit, queue_factory=None, trial_user=None,
                 intake_only=False):
        self.archive, self.cache, self.worker = archive, cache, worker
        self.state = state
        self.poster_slots = threading.BoundedSemaphore(2)
        self.identity = Sessions(state / 'guru', config)
        self.queue = queue_factory or (lambda: Requests(state / 'queue', new_client()))
        self.allow_submit = allow_submit or intake_only
        self.intake_only = intake_only
        self.trial_user = trial_user
        self.trial_receipt = state / 'intake-trial.json'
        ThreadingHTTPServer.__init__(self, ('127.0.0.1', port), SiteHandler)

    def can_submit(self, user):
        if not user:
            return False
        if not self.trial_user:
            return self.allow_submit
        if user.get('id') != self.trial_user:
            return False
        if self.trial_receipt.is_file():
            return json.loads(self.trial_receipt.read_text()).get('stage') != 'completed'
        return True

    def submit(self, row, variants, user):
        if not self.trial_user:
            return self.queue().intake(row, variants, user)
        stamp = sha256(json.dumps([row['id'], variants], sort_keys=True).encode()).hexdigest()
        with lock(self.state / 'intake-trial.lock'):
            if not self.can_submit(user):
                raise RequestError('这次试提交已登记，请到飞书需求池查看', 409)
            if self.trial_receipt.is_file():
                saved = json.loads(self.trial_receipt.read_text())
                if saved['stamp'] != stamp:
                    raise RequestError('已有一次试提交在核对，请沿用原配置重试', 409)
            marker = {'stage': 'intent', 'stamp': stamp, 'source': row['_record_id']}
            private_save(self.trial_receipt, marker)
            records = self.queue().intake(row, variants, user)
            private_save(self.trial_receipt, {**marker, 'stage': 'completed',
                                            'rows': [r['id'] for r in records]})
            return records


def new_client():
    from ua_workflows.social_chat_browser_daily import Feishu
    return Feishu()


def main():
    parser = argparse.ArgumentParser()
    base = Path.home()/'oliver/afizzy-state/data'
    parser.add_argument('--state', default=base/'imitator', type=Path)
    parser.add_argument('--archive', default=base/'afizzy_daily', type=Path)
    parser.add_argument('--worker', default=base/'replica-main-table-worker', type=Path)
    parser.add_argument('--auth-config', required=True, type=Path)
    parser.add_argument('--port', default=8792, type=int)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--enable-submit', action='store_true')
    modes.add_argument('--intake-only', action='store_true', help='开放网页入池，页面提示暂未开启生成领取')
    modes.add_argument('--trial-user', help='仅开放一次指定账号的入池验证')
    args = parser.parse_args()
    if args.trial_user and not re.fullmatch(r'[a-f0-9-]{36}', args.trial_user):
        parser.error('试提交必须绑定一个有效的本机 Guru 成员标识')
    os.umask(0o077)
    state = args.state.resolve()
    cache = state/'posters'
    cache.mkdir(parents=True, mode=0o700, exist_ok=True)
    with SiteServer(args.port, args.archive.resolve(), cache, args.worker.resolve(),
                    state, args.auth_config, args.enable_submit, trial_user=args.trial_user,
                    intake_only=args.intake_only) as server:
        print(f'Imitator origin listening on 127.0.0.1:{args.port}', flush=True)
        server.serve_forever()

if __name__ == '__main__':
    main()
