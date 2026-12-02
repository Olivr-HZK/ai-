"""Local identities and durable action receipts for the V2 pool."""
from __future__ import annotations

from contextlib import contextmanager
import fcntl
import hashlib
import json
from pathlib import Path
import re

from ua_workflows.replica_studio_api import identifier, save_private


def digest(value):
    data = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)
    return hashlib.sha256(data.encode('utf-8')).hexdigest()


def sha256_file(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def require_sha256(value):
    if not isinstance(value, str) or not re.fullmatch(r'[0-9a-f]{64}', value):
        raise ValueError('Expected a full SHA-256 identity')
    return value


def source_reservation_path(root, source_sha256):
    return Path(root) / 'v2' / 'reservations' / (require_sha256(source_sha256) + '.json')


def v2_source_reserved(root, source_sha256):
    if not isinstance(source_sha256, str) or not re.fullmatch(r'[0-9a-f]{64}', source_sha256):
        return False
    return source_reservation_path(root, source_sha256).exists()


class ActionJournal:
    """Grant one dispatch per operation identity. Further access is for reconciliation."""

    def __init__(self, root, record_id, analysis_id, generation_id=None):
        self.directory = Path(root) / 'v2' / 'rows' / identifier(record_id) / identifier(analysis_id)
        if generation_id is not None:
            self.directory = self.directory / 'generations' / identifier(generation_id)

    @contextmanager
    def _lock(self, action):
        self.directory.mkdir(parents=True, exist_ok=True)
        path = self.directory / (identifier(action) + '.json')
        with path.with_suffix('.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield path

    @staticmethod
    def _read(path):
        if not path.exists():
            return None
        entry = json.loads(path.read_text())
        if (not isinstance(entry, dict) or entry.get('schema_version') != 2
                or not isinstance(entry.get('intent'), dict) or entry.get('intent_sha256') != digest(entry['intent'])
                or entry.get('stage') not in {'intent', 'unknown', 'confirmed', 'rejected'}
                or (entry['stage'] != 'intent' and not isinstance(entry.get('receipt'), dict))):
            raise ValueError('Invalid action journal. Reconcile before dispatch.')
        return entry

    def read(self, action):
        with self._lock(action) as path:
            return self._read(path)

    def begin(self, action, intent):
        if not isinstance(intent, dict) or not intent:
            raise ValueError('Expected a nonempty action intent')
        identity = digest(intent)
        with self._lock(action) as path:
            entry = self._read(path)
            if entry:
                if entry['intent_sha256'] != identity:
                    raise ValueError('Action intent changed. Original journal is preserved.')
                return False
            save_private(path, {'schema_version': 2, 'stage': 'intent', 'intent': intent,
                                'intent_sha256': identity})
            return True

    def observe(self, action, intent, stage, receipt):
        if stage not in {'unknown', 'confirmed', 'rejected'} or not isinstance(receipt, dict) or not receipt:
            raise ValueError('Expected an explicit outcome and evidence')
        with self._lock(action) as path:
            entry = self._read(path)
            if not entry or entry['intent_sha256'] != digest(intent):
                raise ValueError('Outcome does not belong to the original intent')
            if entry['stage'] in {'confirmed', 'rejected'}:
                if entry['stage'] != stage or entry['receipt'] != receipt:
                    raise ValueError('A terminal receipt cannot be overwritten')
                return entry
            updated = {**entry, 'stage': stage, 'receipt': receipt}
            if 'receipt' in entry and entry['receipt'] != receipt:
                updated['earlier_observations'] = [*entry.get('earlier_observations', []), entry['receipt']]
            save_private(path, updated)
            return updated
