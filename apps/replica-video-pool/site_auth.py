"""Reuse the existing hardened Guru OIDC flow with isolated website sessions."""
from contextlib import contextmanager
from http.cookies import SimpleCookie, CookieError
from pathlib import Path
import sqlite3
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'creative-platform'))
from sso import Problem, SSO, digest  # noqa: E402
sys.path.pop(0)


class Sessions:
    def __init__(self, root, config):
        self.root = Path(root)
        self.root.mkdir(parents=True, mode=0o700, exist_ok=True)
        with self.db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS users(id TEXT PRIMARY KEY,username TEXT UNIQUE NOT NULL,
                    password TEXT NOT NULL,role TEXT NOT NULL,created REAL NOT NULL);
                CREATE TABLE IF NOT EXISTS sessions(token TEXT PRIMARY KEY,user_id TEXT NOT NULL,expires REAL NOT NULL);
                CREATE TABLE IF NOT EXISTS invites(token TEXT PRIMARY KEY,remaining INTEGER NOT NULL,expires REAL NOT NULL);
            """)
        self.sso = SSO(self, config)
        if not self.sso.realm_members:
            raise ValueError('Imitator must have the authorized Guru realm member policy')

    @contextmanager
    def db(self):
        conn = sqlite3.connect(self.root / 'identity.sqlite', timeout=20)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def rotate(self, token):
        if token:
            with self.db() as db:
                key = digest(token)
                db.execute("DELETE FROM sso_sessions WHERE token=?", (key,))
                db.execute("DELETE FROM sessions WHERE token=?", (key,))


def named_cookie(value, name):
    cookies = SimpleCookie()
    try:
        cookies.load(value or '')
    except CookieError:
        return None
    return cookies[name].value if name in cookies else None


def cookie(name, value, ttl, path='/'):
    return f'{name}={value}; Path={path}; Max-Age={ttl}; Secure; HttpOnly; SameSite=Lax'
