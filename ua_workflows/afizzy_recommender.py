"""Daily Afizzy recommendations. Training and scoring never mutate Feishu."""
from __future__ import annotations

import argparse
import json
import math
import re
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

import numpy as np
from scipy import sparse
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.feature_extraction import DictVectorizer
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from threadpoolctl import threadpool_limits

from ua_workflows.social_chat_browser_daily import Feishu, normalize_record_texts, table_route
from ua_workflows.social_chat_product_identity import load_default_mapping, product_for

SCORE_FIELD = '推荐分'
REASON_FIELD = '推荐理由'
MAIN_TABLE = 'tblwhAqPfQoBXK3Q'
ATTACHMENT = '竞品素材（图片/视频/Playable）去除男频'
START = '2026-11-03'
CONFIG = Path(__file__).resolve().parents[1] / 'config/social_chat_browser_daily.json'
TAGS = ('风格标签', '文案语言', '投放渠道', '投放地区')
INPUT_FIELDS = ('平台', '来源', '目标日期', '唯一键', '广告主', 'App ID', '广告ID',
                '展示估值', '素材类型', '素材尺寸', '使用风险', '审核说明', *TAGS, ATTACHMENT)
OS = re.compile(r'系统\s*=\s*(iOS|Android)', re.I)
BOILERPLATE = re.compile('横屏首筛|前日结构|核验空历史|展示估值为采集时|主要画面文字优先|'
                         '完整音轨ASR|非全片人工审听|仅复核|未见明确重投')
CLIP_KEYS = ('record_id', '唯一键', '源图SHA256', '源图 SHA256', 'source_sha256', 'sha256')


def _values(value):
    return [value] if isinstance(value, str) and value else value or []


def is_positive(row):
    return bool({'替换logo', '替换语言'}.intersection(_values(row.get('复刻需求类型'))))


def clean_audit_text(text):
    parts = []
    for part in re.split('[；;\n]', OS.sub('', text or '')):
        part = re.sub(r'^(模板|风格依据|画面依据|审核依据)[:：]\s*', '', part.strip())
        if part and not BOILERPLATE.search(part) and part not in parts:
            parts.append(part)
    return ' '.join(parts)


def _groups(records, dates):
    """Project before feature construction. Only eligible past rows supply labels."""
    cutoff = min(dates)
    mapping = load_default_mapping()
    groups = defaultdict(list)
    for raw in records:
        src = raw.get('fields', raw)
        day = src.get('目标日期') or ''
        if (src.get('平台') != '广大大' or src.get('来源') != '每日最新' or day < START
                or (day >= cutoff and day not in dates)):
            continue
        row = {key: src.get(key) for key in (*INPUT_FIELDS, *CLIP_KEYS)}
        row['record_id'] = raw.get('record_id') or row['record_id']
        row['sizes'] = src.get('source_attachment_sizes') or [
            a.get('size', 0) for a in row.pop(ATTACHMENT, None) or []]
        if day < cutoff:
            row['label'] = int(is_positive(src))
        groups[day].append(row)
    if dates - groups.keys():
        raise ValueError('No eligible records for one or more target days')
    valid = {}
    for day, rows in sorted(groups.items()):
        if day < cutoff and not any(r['label'] for r in rows):
            continue
        for r in rows:
            app = (r['广告主'] or '').strip()
            r['product'] = product_for(app, r['App ID'], mapping) or app or '未知'
            r['estimate'] = max(0., float(r['展示估值'] or 0))
        rows.sort(key=lambda r: (-r['estimate'], r['广告ID'] or '', r['唯一键'] or '', r['record_id']))
        counts = Counter(r['product'] for r in rows)
        higher = Counter()
        for rank, r in enumerate(rows, 1):
            p = r['product']
            r['rank'] = rank
            r['pct'] = 1 - (rank - 1) / len(rows)
            r['prod_pct'] = 1 - higher[p] / counts[p]
            higher[p] += 1
        valid[day] = rows
    return valid


def _decay(day, as_of):
    return 0.5 ** ((date.fromisoformat(as_of) - date.fromisoformat(day)).days / 18)


def _prepare(groups, cutoff):
    """Ordered target encoding. Freeze history before each day, then ingest it."""
    train, targets = [], []
    mass, relative, count = Counter(), Counter(), Counter()
    previous = None
    for day, rows in groups.items():
        as_of = min(day, cutoff)
        if previous and previous != as_of:
            decay = _decay(previous, as_of)
            for p in mass:
                mass[p] *= decay
                relative[p] *= decay
        previous = as_of
        for r in rows:
            p = r['product']
            r['rare'] = count[p] < 20
            lift = (relative[p] + 20) / (mass[p] + 20)
            r['lift'] = 1. if r['rare'] else min(2.8, max(.25, lift))
        if day >= cutoff:
            targets.extend(rows)
            continue
        rate = sum(r['label'] for r in rows) / len(rows)
        for r in rows:
            p = r['product']
            mass[p] += 1
            relative[p] += r['label'] / rate
            count[p] += 1
            r['decay'] = _decay(day, cutoff)
            r['weight'] = r['decay'] * .5 / (rate if r['label'] else 1 - rate)
        train.extend(rows)
    return train, targets


def _metadata(r):
    dims = re.search(r'(\d+)\s*[×xX*]\s*(\d+)', r['素材尺寸'] or '')
    w, h = map(int, dims.groups()) if dims else (0, 0)
    ratio = h / w if w else 0
    os_match = OS.search(r['审核说明'] or '')
    risk = r['使用风险']
    features = {
        'media': r['素材类型'] or '', 'os': os_match[1].lower() if os_match else '',
        'risk_high': risk == '高', 'risk_mid': risk == '中', 'risk_low': risk == '低',
        'log_est': math.log1p(r['estimate']) / 10, 'est_pct_day': r['pct'],
        'est_rank_inv': 1 / math.log2(1 + r['rank']), 'est_pct_prod': r['prod_pct'],
        'hd': min(w, h) >= 700, 'square': .9 <= ratio <= 1.1, 'aspect': min(ratio, 3) / 3,
        'log_bytes': math.log1p(sum(float(s or 0) for s in r['sizes'])) / 20,
        'files': len(r['sizes']), 'prod_lift': r['lift'],
    }
    if not r['rare']:
        features['product=' + r['product']] = .35
    for field in TAGS:
        for tag in _values(r[field]):
            features[field + '=' + tag] = 1.
    return features


def _predict(train, targets):
    y = np.array([r['label'] for r in train])
    if len(set(y)) != 2:
        raise ValueError('Need both positive and negative examples before cutoff')
    weights = np.array([r['weight'] for r in train])
    vectorizer = DictVectorizer()
    x = vectorizer.fit_transform(map(_metadata, train))
    z = vectorizer.transform(map(_metadata, targets))
    tfidf = TfidfVectorizer(analyzer='char_wb', ngram_range=(2, 4), min_df=5 if len(train) >= 100 else 1,
                            max_features=3000, sublinear_tf=True)
    try:
        text = tfidf.fit_transform(clean_audit_text(r['审核说明']) for r in train)
    except ValueError as exc:
        if 'empty vocabulary' not in str(exc) and 'no terms remain' not in str(exc).lower():
            raise
        x_lr, z_lr = x, z
    else:
        x_lr = sparse.hstack([x, text], format='csr')
        z_lr = sparse.hstack([z, tfidf.transform(clean_audit_text(r['审核说明']) for r in targets)], format='csr')
    lr = LogisticRegression(C=.35, max_iter=500, random_state=42)
    hgb = HistGradientBoostingClassifier(max_depth=4, learning_rate=.05, max_iter=120,
                                         min_samples_leaf=25, l2_regularization=6,
                                         early_stopping=False, random_state=42)
    with threadpool_limits(limits=1):
        lr.fit(x_lr, y, sample_weight=weights)
        hgb.fit(x.toarray(), y, sample_weight=weights)
        return .45 * lr.predict_proba(z_lr)[:, 1] + .55 * hgb.predict_proba(z.toarray())[:, 1]


def _unit(vector):
    try:
        v = np.asarray(vector, dtype=float)
        if v.shape == (512,) and np.isfinite(v).all():
            norm = np.linalg.norm(v)
            if norm > 0 and np.isfinite(norm):
                return v / norm
    except (TypeError, ValueError, OverflowError):
        pass
    return None


def _visual(train, targets, vectors):
    """Require 20% coverage on both sides and at least two vectors per class."""
    if not vectors:
        return
    def lookup(row):
        for key in CLIP_KEYS:
            if row.get(key) and row[key] in vectors:
                vec = _unit(vectors[row[key]])
                if vec is not None:
                    return vec
        return None

    centers = np.zeros((2, 512))
    counts = Counter()
    for row in train:
        vec = lookup(row)
        if vec is not None:
            centers[row['label']] += row['decay'] * vec
            counts[row['label']] += 1
    if min(counts[0], counts[1]) < 2 or sum(counts.values()) < .2 * len(train):
        return
    neg, pos = map(_unit, centers)
    if neg is None or pos is None:
        return
    matched = [(row, v) for row in targets if (v := lookup(row)) is not None]
    if len(matched) >= .2 * len(targets):
        for row, vec in matched:
            row['visual'] = float(vec @ (pos - neg)) * .075


def _reason(row):
    tags = []
    if row.get('visual', 0) > 0:
        tags.append('视觉近似历史选片')
    if row['rare']:
        tags.append('新/低频竞品')
    elif row['lift'] >= 1.45:
        tags.append(f"高偏好竞品({row['product']})")
    risk = row['使用风险']
    end = ['高风险降权' if risk == '高' else '风险' + risk] if risk else []
    tags += [row['素材类型']] + _values(row['文案语言'])[:1] + _values(row['风格标签'])[:1]
    if row['pct'] >= .85:
        tags.append('高估值')
    elif row['prod_pct'] >= .85:
        tags.append('同产品高估值')
    return ' · '.join([s for s in tags if s][:5-len(end)] + end) or '按历史选片偏好排序'


def rerank(rows, penalty_per_seen=.025):
    """Greedy top 50. Reserve one integer tenth for each remaining rank."""
    if len(rows) > 1001:
        raise ValueError('More than 1001 rows cannot be distinct at 0.1 precision')
    remaining = list(rows)
    seen = Counter()
    previous = 1001
    for rank in range(1, len(rows) + 1):
        def effective(r):
            return r['base'] - (penalty_per_seen * seen[r['product']] if rank <= 50 else 0)
        best = max(range(len(remaining)), key=lambda i: effective(remaining[i]))
        row = remaining.pop(best)
        previous = max(len(remaining), min(previous - 1, round(effective(row) * 1000)))
        seen[row['product']] += 1
        yield {**{key: row[key] for key in ('record_id', '唯一键', '目标日期', '广告主')},
               '产品': row['product'], '原估值排名': row['rank'], '新推荐排名': rank,
               SCORE_FIELD: previous / 10, REASON_FIELD: _reason(row)}


def score(records, dates, clip_vectors: dict[str, list[float]] | None = None, *, penalty_per_seen=.025):
    dates = {date.fromisoformat(d).isoformat() for d in dates}
    cutoff = min(dates)
    groups = _groups(records, dates)
    train, targets = _prepare(groups, cutoff)
    predictions = _predict(train, targets)
    _visual(train, targets, clip_vectors)
    for row, prob in zip(targets, predictions):
        row['base'] = float(prob) + row.get('visual', 0) - (.025 if row['使用风险'] == '高' else 0)
    items = [item for d in sorted(dates, reverse=True) for item in rerank(groups[d], penalty_per_seen)]
    summary = {'cutoff_exclusive': cutoff, 'training_days': [d for d in groups if d < cutoff],
               'training_rows': len(train), 'positives': sum(r['label'] for r in train),
               'target_counts': {d: len(groups[d]) for d in sorted(dates)},
               'visual_rows': sum('visual' in r for r in targets)}
    return {'summary': summary, 'items': items}


def load_clip_vectors(cache_dir, records, *, daily_dir=None):
    """Resolve real proxy hashes by day, OS and ad ID. Never mix model revisions."""
    if not cache_dir or not Path(cache_dir).is_dir():
        return {}
    cache = Path(cache_dir)
    indexes, vectors, fingerprints = {}, {}, set()
    for raw in records:
        f = raw.get('fields', raw)
        key = f.get('唯一键') or raw.get('record_id') or f.get('record_id')
        if not key:
            continue
        digest = (f.get('proxy') or {}).get('sha256') or f.get('proxy_sha256')
        day = f.get('目标日期', '')
        if not digest and daily_dir and re.fullmatch(r'\d{4}-\d\d-\d\d', day):
            if day not in indexes:
                index = defaultdict(set)
                try:
                    path = Path(daily_dir) / day / 'normalized-media-index.json'
                    for row in json.loads(path.read_text()):
                        if row['day'] == day:
                            index[row['os'], str(row['ad_id'])].add(row['proxy']['sha256'])
                except (OSError, KeyError, ValueError, TypeError):
                    index.clear()
                indexes[day] = index
            match = OS.search(f.get('审核说明') or '')
            platform = match[1] if match else f.get('platform')
            hashes = indexes[day].get((platform, str(f.get('广告ID'))), set())
            if len(hashes) == 1:
                digest = next(iter(hashes))
        digest = digest or next((f[k] for k in CLIP_KEYS[2:] if f.get(k)), None)
        if not isinstance(digest, str) or not re.fullmatch('[0-9a-f]{64}', digest):
            continue
        try:
            obj = json.loads((cache / (digest + '.json')).read_text())
            if obj['image_sha256'] != digest or _unit(obj['vector']) is None:
                continue
            fingerprints.add(obj.get('model_fingerprint'))
            if len(fingerprints) > 1:
                return {}
            vectors[key] = obj['vector']
        except (OSError, KeyError, ValueError, TypeError):
            continue
    return vectors


def plan_recommendations(client, route, schema, scope, desired, *, history=None, data_dir=None):
    """Score an entire new batch, keyed by its frozen business identities, before ingestion."""
    policy = scope.get('recommendation_policy')
    if not policy or not desired:
        return {}
    if policy['version'] != 'logo-swap-balanced-blend-v1':
        raise ValueError('Unsupported recommendation policy')
    resolve_recommendation_fields(schema, policy['field_ids'])
    day = scope['target_date']
    keys = {f['唯一键'] for f in desired}
    if len(keys) != len(desired) or not all(keys) or any(f['目标日期'] != day for f in desired):
        raise ValueError('Invalid recommendation batch')
    if history is None:
        history = read_records(client, route, (*INPUT_FIELDS, '复刻需求类型'), before=day)
    records = [r for r in history if (r.get('fields', r).get('目标日期') or '') < day]
    records.extend({'record_id': f['唯一键'], 'fields': f} for f in desired)
    root = Path(data_dir) if data_dir else CONFIG.parents[1] / 'data'
    vectors = load_clip_vectors(root / 'social_chat_plugin_reprocess_v2/embedding-cache', records,
                                daily_dir=root / 'afizzy_daily')
    result = score(records, [day], clip_vectors=vectors, penalty_per_seen=policy['penalty_per_seen'])
    plan = {i['唯一键']: recommendation_fields(i) for i in result['items']}
    if set(plan) != keys:
        raise ValueError('Incomplete recommendation plan')
    return plan


def verify_recommendations(rows, plan):
    seen = set()
    for row in rows:
        f = normalize_record_texts(row)['fields']
        key = f.get('唯一键')
        if key not in plan:
            continue
        expected = plan[key]
        if (key in seen or f.get(REASON_FIELD) != expected[REASON_FIELD] or f.get(SCORE_FIELD) is None
                or not abs(float(f[SCORE_FIELD]) - expected[SCORE_FIELD]) < 1e-6):
            raise ValueError('Recommendation readback mismatch')
        seen.add(key)
    if seen != plan.keys():
        raise ValueError('Incomplete recommendation readback')


def business_digest(fields):
    """Exclude expiring download URLs, preserving ordered attachment identities."""
    import hashlib
    values = {}
    for k, v in fields.items():
        if k in (SCORE_FIELD, REASON_FIELD) or v is None:
            continue
        if isinstance(v, list) and v and isinstance(v[0], dict) and 'file_token' in v[0]:
            v = [[a['file_token'], a['name'], a['size']] for a in v]
        values[k] = v
    return hashlib.sha256(json.dumps(values, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def resolve_recommendation_fields(schema, field_ids=None):
    fields = list(schema.values()) if isinstance(schema, dict) else list(schema)
    resolved = {}
    for name, kind in ((SCORE_FIELD, 2), (REASON_FIELD, 1)):
        matches = [f for f in fields if f['field_name'] == name]
        if len(matches) != 1 or matches[0]['type'] != kind:
            raise ValueError('Missing, ambiguous or incompatible field ' + name)
        if field_ids is not None and (not field_ids.get(name) or matches[0].get('field_id') != field_ids[name]):
            raise ValueError('Unexpected field identity ' + name)
        resolved[name] = matches[0]
    return resolved


def recommendation_fields(item):
    value, reason = item[SCORE_FIELD], item[REASON_FIELD]
    if type(value) not in (int, float) or not 0 <= value <= 100 or not isinstance(reason, str) or not reason.strip():
        raise ValueError('Invalid recommendation')
    return {SCORE_FIELD: value, REASON_FIELD: reason}


def route_for(table_id, *, destination=False, allow_main_table=False):
    config = json.loads(CONFIG.read_text())
    main = config['feishu']['table_id']
    if not re.fullmatch('tbl[A-Za-z0-9]+', table_id) or (
            destination and table_id in (MAIN_TABLE, main)
            and not (allow_main_table is True and table_id == main == MAIN_TABLE)):
        raise ValueError('Invalid or protected destination')
    return table_route(config).rsplit('/', 1)[0] + '/' + table_id


def read_records(client, route, fields, *, day=None, before=None, view=None):
    """Read only allowlisted columns. Preserve actual URLs in rich text."""
    fields = tuple(fields)
    live = _live_records(client, route, fields, day=day, before=before, view=view)
    if (before and not day and not view and fields == (*INPUT_FIELDS, '复刻需求类型')
            and route == route_for(MAIN_TABLE)):
        # Merge at history capture. Previously frozen snapshots stay untouched.
        from ua_workflows.afizzy_feedback import augment
        yield from augment(live, before, MAIN_TABLE)
    else:
        yield from live


def _live_records(client, route, fields, *, day, before, view):
    legacy = '复刻需求类型'
    physical = legacy
    if legacy in fields and route == route_for(MAIN_TABLE):
        field, = [entry for entry in client.listing(route + '/fields') if entry.get('field_id') == 'fldiz88vZA']
        physical = field['field_name']
        if physical not in (legacy, 'Afizzy 复刻需求'):
            raise ValueError('Main-table Replica request field identity changed')
    params = {'field_names': json.dumps([physical if name == legacy else name for name in fields], ensure_ascii=False),
              'page_size': 200,
              'text_field_as_array': 'true'}
    if day:
        params['filter'] = f'CurrentValue.[目标日期]="{date.fromisoformat(day).isoformat()}"'
    if before:
        params['filter'] = f'AND(CurrentValue.[目标日期]>="{START}",CurrentValue.[目标日期]<"{before}")'
    if view:
        params['view_id'] = view
    seen = set()
    while True:
        page = client.call('GET', route + '/records', params=params)
        for raw in page.get('items') or []:
            row = normalize_record_texts(raw)
            if physical != legacy and physical in row['fields']:
                row['fields'][legacy] = row['fields'].pop(physical)
            yield row
        if not page.get('has_more'):
            break
        cursor = page.get('page_token')
        if not cursor or cursor in seen:
            raise ValueError('Pagination did not advance')
        seen.add(cursor)
        params['page_token'] = cursor


def _bind(client, route, items):
    schema = client.listing(route + '/fields')
    main = route == route_for(MAIN_TABLE)
    ids = json.loads(CONFIG.read_text())['recommendation_policy']['field_ids'] if main else None
    resolve_recommendation_fields(schema, ids)
    names = {f['field_name'] for f in schema}
    keys = ('目标日期', '唯一键', SCORE_FIELD, REASON_FIELD)
    if not set(keys) <= names:
        raise ValueError('Missing identity columns')
    if '原主表记录ID' in names:
        keys += ('原主表记录ID',)
    expected = {i['唯一键']: i for i in items}
    if not items or len(expected) != len(items) or not all(expected) or len({i['record_id'] for i in items}) != len(items):
        raise ValueError('Missing or duplicate source identity')
    bound = {}
    ids = set()
    if main:
        keys = tuple(sorted(names))
        days = sorted({item['目标日期'] for item in items})
    else:
        days = [None]
    for row in (r for day in days for r in read_records(client, route, keys, day=day)):
        f = row['fields']
        key, rid = f.get('唯一键'), row['record_id']
        if key not in expected:
            continue
        item = expected[key]
        if main and (rid != item['record_id'] or f.get('平台') != '广大大' or f.get('来源') != '每日最新'):
            raise ValueError('Changed main record identity')
        if (key in bound or not rid or rid in ids or f.get('目标日期') != item['目标日期']
                or ('原主表记录ID' in names and f.get('原主表记录ID') != item['record_id'])):
            raise ValueError('Ambiguous or changed destination identity')
        bound[key] = (rid, f)
        ids.add(rid)
    if bound.keys() != expected.keys():
        raise ValueError('Incomplete destination')
    return bound


def backfill(table_id, items, *, apply=False, allow_main_table=False, baseline=None):
    route = route_for(table_id, destination=True, allow_main_table=allow_main_table)
    if type(apply) is not bool:
        raise ValueError('Explicit boolean apply required')
    writer = Feishu()
    bound = _bind(writer, route, items)
    updates = [{'record_id': bound[item['唯一键']][0], 'fields': recommendation_fields(item)} for item in items]
    receipt = {'table_id': table_id, 'planned': len(updates), 'apply': apply, 'verified': 0}
    prior = {rid: business_digest(f) for rid, f in bound.values()} if table_id == MAIN_TABLE else {}
    if baseline is not None and prior != baseline:
        raise ValueError('Business baseline mismatch')
    if prior:
        receipt['business_sha256'] = prior
        receipt['plan'] = updates
        if any(f.get(k) is not None for rid, f in bound.values() for k in (SCORE_FIELD, REASON_FIELD)):
            raise ValueError('Existing recommendations require reconciliation')
    if not apply:
        return receipt
    for start in range(0, len(updates), 100):
        writer.call('POST', route + '/records/batch_update', json={'records': updates[start:start+100]})
    after = _bind(Feishu(), route, items)
    verified = []
    for item, update in zip(items, updates):
        rid, actual = after[item['唯一键']]
        if prior and prior.get(rid) != business_digest(actual):
            raise ValueError('Business fields changed')
        value = actual.get(SCORE_FIELD)
        if (rid != update['record_id'] or value is None or not abs(float(value) - item[SCORE_FIELD]) < 1e-6
                or actual.get(REASON_FIELD) != item[REASON_FIELD]):
            raise ValueError('Independent readback mismatch')
        verified.append({'record_id': rid, '唯一键': item['唯一键'], SCORE_FIELD: float(value),
                         REASON_FIELD: actual[REASON_FIELD]})
    return {**receipt, 'verified': len(verified), 'records': verified}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    for action in ('score', 'backfill'):
        cmd = commands.add_parser(action)
        cmd.add_argument('--dates', nargs='+', required=True)
        cmd.add_argument('--snapshot', type=Path)
        cmd.add_argument('--source-table-id', default=MAIN_TABLE)
        cmd.add_argument('--output', type=Path)
        if action == 'backfill':
            cmd.add_argument('--table-id', required=True)
            cmd.add_argument('--apply', action='store_true')
            cmd.add_argument('--allow-main-table', action='store_true')
            cmd.add_argument('--baseline', type=Path)
    args = parser.parse_args(argv)
    dates = sorted({date.fromisoformat(d).isoformat() for d in args.dates})
    if args.command == 'backfill':
        route_for(args.table_id, destination=True, allow_main_table=args.allow_main_table)
        if args.table_id == MAIN_TABLE and args.source_table_id != MAIN_TABLE:
            raise ValueError('Main-table backfill requires main source')
    if args.snapshot:
        records = json.loads(args.snapshot.read_text())
    else:
        reader = Feishu()
        route = route_for(args.source_table_id)
        records = list(read_records(reader, route, (*INPUT_FIELDS, '复刻需求类型'), before=dates[0]))
        for day in dates:
            records.extend(read_records(reader, route, INPUT_FIELDS, day=day))
    result = score(records, dates)
    if args.command == 'backfill':
        result = {'summary': result['summary'], **backfill(
            args.table_id, result['items'], apply=args.apply, allow_main_table=args.allow_main_table,
            baseline=json.loads(args.baseline.read_text()) if args.baseline else None)}
        if args.apply and not args.output:
            args.output = Path('recommendation-readback.json')
    payload = json.dumps(result, ensure_ascii=False, indent=2)
    if args.output:
        args.output.write_text(payload)
    else:
        print(payload)


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        # Feishu exceptions may include authenticated routes and response content.
        code = re.search(r'code=(\d+)', str(exc))
        raise SystemExit(f'{type(exc).__name__}: ' + (code[0] if code else 'recommendation operation failed')) from None
