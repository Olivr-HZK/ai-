"""Persistent feedback. Only rows explicitly archived by this workflow fill live gaps."""
import hashlib
import json
import sqlite3
from contextlib import closing

from ua_workflows.shared.config import STATE_ROOT


def augment(live, before, table, database=None):
    db = database or STATE_ROOT / 'feishu-retention' / 'feedback.sqlite3'
    if not db.exists():
        if db.with_suffix('.required').exists():
            raise ValueError('Missing approved feedback archive')
        yield from live
        return
    ids, keys = set(), set()
    for row in live:
        ids.add(row.get('record_id'))
        keys.add(row['fields'].get('唯一键'))
        yield row
    with closing(sqlite3.connect(db.as_uri()+'?mode=ro', uri=True)) as conn:
        for rid, payload, fingerprint in conn.execute(
                "SELECT rid,features,checksum FROM archive WHERE tab=? AND day>=? AND day<?",
                (table, '2026-11-03', before)):
            if rid in ids:
                continue
            if hashlib.sha256(payload).hexdigest() != fingerprint:
                raise ValueError('Feedback archive checksum mismatch')
            fields = json.loads(payload)
            if fields['唯一键'] in keys:
                continue
            if not ('2026-11-03' <= fields['目标日期'] < before and
                    fields['来源'] == '每日最新' and fields['平台'] == '广大大'):
                raise ValueError('Wrong archived recommendation scope')
            keys.add(fields['唯一键'])
            yield {'record_id':rid,'fields':fields}
