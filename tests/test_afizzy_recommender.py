import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from ua_workflows import afizzy_recommender as rec

DAY = '2026-12-12'
TABLE = 'tblCopy'
SCHEMA = [{'field_name': name, 'type': kind} for name, kind in (
    ('推荐分', 2), ('推荐理由', 1), ('唯一键', 1), ('目标日期', 1), ('原主表记录ID', 1))]


def sample(day, i, selected=False):
    key = f'{day}-{i:03}'
    return {'record_id': 'id' + key, '唯一键': key, '平台': '广大大', '来源': '每日最新',
            '目标日期': day, '广告主': 'A' if i < 20 else 'B', '展示估值': 100,
            '素材类型': '视频', '审核说明': '系统=iOS；剧情互动；横屏首筛通过',
            '复刻需求类型': ['替换logo'] if selected else []}


def data():
    return [sample('2026-11-03', i, i % 2 == 0) for i in range(40)] + [sample(DAY, i) for i in range(24)]


class ModelTests(unittest.TestCase):
    def test_label_and_scope(self):
        for choice in ['替换logo', '替换语言']:
            self.assertTrue(rec.is_positive({'复刻需求类型': ['其他', choice]}))
        self.assertFalse(rec.is_positive({'取用人': 'A', '复刻附件': ['x'], '复刻需求类型': ['替换人物']}))
        rows = data() + [sample('2026-11-02', 1, True), dict(sample('2026-11-04', 2, True), 平台='其他'),
                         dict(sample('2026-11-04', 3, True), 来源='其他')]
        summary = rec.score(rows, [DAY])['summary']
        self.assertEqual((summary['training_rows'], summary['positives']), (40, 20))
        self.assertEqual(rec.clean_audit_text('系统=iOS；剧情互动；模板：剧情互动；横屏首筛通过'), '剧情互动')

    def test_no_leakage(self):
        rows = data()
        expected = json.dumps(rec.score(rows, [DAY])).encode()
        for row in rows:
            row.update({'取用人': 'a', '换logo风险': '高', 'Jason审核': 'Y', '复刻执行进度': 99,
                        '复刻执行说明': '成功', '复刻需求状态': '已完成', '复刻附件': [1]})
            if row['目标日期'] == DAY:
                row['复刻需求类型'] = ['替换语言']
        rows += [sample('2026-12-13', 1, True), sample('2026-11-30', 2)]
        self.assertEqual(json.dumps(rec.score(rows, [DAY])).encode(), expected)
        multiple = rec.score(rows, [DAY, '2026-12-13'])
        self.assertEqual(multiple['summary']['training_days'], ['2026-11-03'])

    def test_ordered_lift_and_weight(self):
        rows = [sample('2026-11-03', i, i < 10) for i in range(40)] + [sample(DAY, 1)]
        train, targets = rec._prepare(rec._groups(rows, {DAY}), DAY)
        self.assertEqual({r['lift'] for r in train}, {1})
        self.assertGreater(targets[0]['lift'], 1)
        self.assertAlmostEqual(sum(r['weight'] for r in train[:10]), sum(r['weight'] for r in train[10:]))
        self.assertFalse(any(rec._metadata(targets[0])[k] for k in ['risk_high', 'risk_mid', 'risk_low']))

    def test_strict_order_and_diversity(self):
        result = rec.score(data(), [DAY])['items']
        self.assertEqual(len(result), 24)
        scores = [r['推荐分'] for r in result]
        self.assertEqual(scores, sorted(set(scores), reverse=True))
        self.assertTrue(all(0 <= s <= 100 and round(s, 1) == s for s in scores))
        rows = [dict(sample(DAY, i), product='A' if i < 20 else 'B', base=.8, rank=i+1,
                     rare=True, pct=1, prod_pct=1, 使用风险='高', 文案语言=[], 风格标签=[]) for i in range(24)]
        self.assertEqual([i['产品'] for i in list(rec.rerank(rows))[:6]], ['A', 'B'] * 3)
        self.assertEqual([i['产品'] for i in list(rec.rerank(rows, 0))[:6]], ['A'] * 6)
        crowded = [dict(rows[0], base=.01) for _ in range(1001)]
        self.assertEqual(len({i['推荐分'] for i in rec.rerank(crowded)}), 1001)

    def test_visual(self):
        rows = data()
        plain = rec.score(rows, [DAY])
        self.assertEqual(plain, rec.score(rows, [DAY], {}))
        vec = [1.] + [0.] * 511
        vectors = {row['record_id']: vec if rec.is_positive(row) else [-1.] + [0.] * 511 for row in rows[:40]}
        rows[40]['source_sha256'] = 'hash'
        vectors['hash'] = vec
        self.assertEqual(plain, rec.score(rows, [DAY], vectors))
        vectors.update({row['唯一键']: vec for row in rows[41:46]})
        vectors[rows[-1]['唯一键']] = [float('nan')] * 512
        result = rec.score(rows, [DAY], vectors)
        self.assertEqual(result['summary']['visual_rows'], 6)
        self.assertGreater(result['items'][0]['推荐分'], plain['items'][0]['推荐分'])
        self.assertIn('视觉近似历史选片', result['items'][0]['推荐理由'])
        self.assertNotIn('视觉', result['items'][-1]['推荐理由'])


class DestinationTests(unittest.TestCase):
    def test_empty_table_and_paging(self):
        client = Mock()
        client.call.return_value = {'has_more': False, 'total': 0}
        self.assertEqual(list(rec.read_records(client, 'table', ['唯一键'])), [])
        first = {'items': [{'record_id': 'a', 'fields': {}}], 'has_more': True, 'page_token': 'next'}
        client.call.side_effect = [first, {'items': [{'record_id': 'b', 'fields': {}}]}]
        rows = list(rec.read_records(client, 'table', ['唯一键']))
        self.assertEqual([r['record_id'] for r in rows], ['a', 'b'])
        client.call.side_effect = [first, first]
        with self.assertRaisesRegex(ValueError, 'Pagination'):
            list(rec.read_records(client, 'table', ['唯一键']))

    def test_schema_and_protected_table(self):
        self.assertEqual(set(rec.resolve_recommendation_fields(SCHEMA)), {'推荐分', '推荐理由'})
        for schema in (SCHEMA[1:], SCHEMA + SCHEMA[:1], [dict(SCHEMA[0], type=1), *SCHEMA[1:]]):
            with self.assertRaises(ValueError):
                rec.resolve_recommendation_fields(schema)
        with patch.object(rec, 'Feishu') as client:
            for table in [rec.MAIN_TABLE, 'tblCopy/../' + rec.MAIN_TABLE, '']:
                with self.assertRaises(ValueError):
                    rec.backfill(table, [], apply=True)
            client.assert_not_called()

    def test_cli_and_independent_verification(self):
        rows = data()
        db = {'copy' + r['record_id']: {'唯一键': r['唯一键'], '目标日期': DAY, '原主表记录ID': r['record_id']}
              for r in rows if r['目标日期'] == DAY}
        sessions, writes = [], []

        class Client:
            def __init__(self):
                sessions.append(self)

            def listing(self, route):
                return SCHEMA

            def call(self, method, route, **kwargs):
                assert route.startswith(rec.route_for(TABLE) + '/records')
                if method == 'GET':
                    return {'items': [{'record_id': k, 'fields': dict(v)} for k, v in db.items()]}
                assert method == 'POST' and route.endswith('/batch_update')
                for update in kwargs['json']['records']:
                    assert set(update['fields']) == {'推荐分', '推荐理由'}
                    db[update['record_id']].update(update['fields'])
                    writes.append(self)

        with tempfile.TemporaryDirectory() as tmp, patch.object(rec, 'Feishu', Client):
            src, dst = Path(tmp) / 'rows.json', Path(tmp) / 'receipt.json'
            src.write_text(json.dumps(rows))
            args = ['backfill', '--snapshot', str(src), '--dates', DAY, '--table-id', TABLE, '--output', str(dst)]
            rec.main(args)
            self.assertFalse(writes)
            sessions.clear()
            rec.main([*args, '--apply'])
            self.assertEqual(json.loads(dst.read_text())['verified'], 24)
            self.assertEqual(len(sessions), 2)
            self.assertEqual(writes, [sessions[0]] * 24)
            self.assertIsNot(sessions[0], sessions[1])
            items = rec.score(rows, [DAY])['items']
            for field, bad in [('推荐理由', '错误'), ('推荐分', 999)]:
                with patch.object(rec, 'recommendation_fields', side_effect=lambda item: {**{
                        '推荐分': item['推荐分'], '推荐理由': item['推荐理由']}, field: bad}):
                    with self.assertRaisesRegex(ValueError, 'mismatch'):
                        rec.backfill(TABLE, items, apply=True)
            next(iter(db.values()))['原主表记录ID'] = 'different'
            with self.assertRaisesRegex(ValueError, 'identity'):
                rec.backfill(TABLE, items, apply=True)


class MainRecommendationTests(unittest.TestCase):
    def setUp(self):
        self.policy = json.loads(rec.CONFIG.read_text())['recommendation_policy']
        ids = self.policy['field_ids']
        self.schema = [dict(f, field_id=ids.get(f['field_name'], 'other')) for f in SCHEMA[:-1]]
        self.db = {r['record_id']: dict(r) for r in data() if r['目标日期'] == DAY}
        self.items = rec.score(data(), [DAY])['items']

    def test_main_requires_both_flags_and_exact_binding(self):
        db, schema, writes = self.db, self.schema, []
        class Client:
            def listing(self, route):
                return schema

            def call(self, method, route, **kwargs):
                if method == 'GET':
                    return {'items': [{'record_id': k, 'fields': dict(v)} for k, v in db.items()]}
                assert method == 'POST' and route.endswith('/batch_update')
                for row in kwargs['json']['records']:
                    assert set(row['fields']) == {'推荐分', '推荐理由'}
                    db[row['record_id']].update(row['fields'])
                    writes.append(row['record_id'])

        with tempfile.TemporaryDirectory() as temp, patch.object(rec, 'Feishu', Client):
            src, dst = Path(temp)/'in', Path(temp)/'out'
            src.write_text(json.dumps(data()))
            args = ['backfill', '--snapshot', str(src), '--dates', DAY, '--table-id', rec.MAIN_TABLE,
                    '--output', str(dst)]
            with self.assertRaises(ValueError):
                rec.main(args + ['--apply'])
            rec.main(args + ['--allow-main-table'])
            self.assertFalse(writes)
            args += ['--allow-main-table', '--apply']
            rid = next(iter(db))
            db['other'] = db.pop(rid)
            with self.assertRaisesRegex(ValueError, 'identity'):
                rec.main(args)
            db[rid] = db.pop('other')
            schema[0]['field_id'] = 'wrong'
            with self.assertRaisesRegex(ValueError, 'identity'):
                rec.main(args)
            schema[0]['field_id'] = self.policy['field_ids']['推荐分']
            self.assertFalse(writes)
            rec.main(args)
            self.assertEqual(json.loads(dst.read_text())['verified'], len(db))
            self.assertCountEqual(writes, db.keys())
            with self.assertRaisesRegex(ValueError, 'reconciliation'):
                rec.main(args)

    def test_clip_cache_and_daily_index(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            digest = 'a' * 64
            row = dict(sample(DAY, 1), 广告ID='789')
            self.assertEqual(rec.load_clip_vectors(base / 'missing', [row]), {})
            (base / DAY).mkdir()
            (base / DAY / 'normalized-media-index.json').write_text(json.dumps([
                {'day': DAY, 'os': 'iOS', 'ad_id': '789', 'proxy': {'sha256': digest}}]))
            cache = base / (digest + '.json')
            obj = {'image_sha256': digest, 'model_fingerprint': 'model', 'vector': [1.] * 512}
            cache.write_text(json.dumps(obj))
            self.assertEqual(rec.load_clip_vectors(base, [row], daily_dir=base), {row['唯一键']: obj['vector']})
            for invalid in (dict(obj, vector=[1]), dict(obj, image_sha256='bad'), dict(obj, vector=[0]*512)):
                cache.write_text(json.dumps(invalid))
                self.assertEqual(rec.load_clip_vectors(base, [row], daily_dir=base), {})

    def test_plan_and_mixed_fields(self):
        from ua_workflows import social_chat_mixed_delivery as mixed
        selection = {'target_date': DAY, 'recommendation_policy': self.policy}
        with tempfile.TemporaryDirectory() as tmp:
            plan = rec.plan_recommendations(None, '', self.schema, selection, list(self.db.values()),
                                            history=data(), data_dir=tmp)
        self.assertEqual(plan, {i['唯一键']: rec.recommendation_fields(i) for i in self.items})
        key = next(iter(plan))
        card = {'media_type': '视频', 'detail_url': 'https://example.org/', **plan[key]}
        with patch.object(mixed.daily, 'record_fields', side_effect=lambda *args: {'唯一键': key}):
            self.assertNotIn('推荐分', mixed.fields({}, card))
            self.assertNotIn('推荐分', mixed.fields(selection, dict(media_type='视频', detail_url='url')))
            f = mixed.fields(selection, card)
        self.assertEqual(rec.recommendation_fields(f), plan[key])
        desired = [{'唯一键': key, **plan[key]}]
        rows = [{'fields': dict(desired[0])}]
        mixed.verify(rows, desired)
        rec.verify_recommendations(rows, {key: plan[key]})
        for field, bad in [('推荐分', -1), ('推荐理由', '错误')]:
            changed = [{'fields': {**desired[0], field: bad}}]
            with self.assertRaises(ValueError):
                mixed.verify(changed, desired)
            with self.assertRaises(ValueError):
                rec.verify_recommendations(changed, {key: plan[key]})

    def test_baseline_protects_attachments(self):
        attachment = {'file_token': 'fake', 'name': 'a.mp4', 'size': 3}
        fields = {rec.ATTACHMENT: [attachment], '复刻需求类型': ['替换语言']}
        digest = rec.business_digest(fields)
        attachment['tmp_url'] = 'expired'
        self.assertEqual(digest, rec.business_digest(fields))
        attachment['size'] += 1
        self.assertNotEqual(digest, rec.business_digest(fields))
