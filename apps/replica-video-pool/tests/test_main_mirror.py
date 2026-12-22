from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from main_mirror import confirmed, merge_existing, mirror_rows, write_batch


class TestMainMirror(unittest.TestCase):
    def test_legacy_results_without_product_and_completed_voice_languages(self):
        attachment = {'file_token': 'original-token', 'name': 'final_仅换口播_日语.mp4', 'size': 81}
        source = {'record_id': 'recSource', 'fields': {'复刻附件': [attachment]}}
        (patch, media), = mirror_rows(source, [], [])
        self.assertNotIn('产品', patch)
        self.assertEqual(patch['需求状态'], '已完成')
        self.assertEqual(patch['需求键'], 'recSource:pending')
        self.assertEqual(patch['操作'], '换 Logo 并翻译')
        self.assertEqual(patch['已完成语言'], '日语')
        self.assertEqual(media, {'original-token': (attachment['name'], 81)})

    def test_older_delivery_retains_original_product_after_main_edit(self):
        attachment = {'file_token': 'pinned-token', 'name': 'new_translation_ja.mp4', 'size': 71}
        row = {'record_id': 'recSource', 'fields': {
            '复刻附件': [attachment], '产品': 'afmuse', '复刻需求类型': ['替换语言'], '复刻目标语言': ['德语'],
        }}
        receipts = [({'brand': 'Afizzy', 'languages': ['ja']},
                     {'record_id': 'recSource', 'feishu_token': 'pinned-token', 'stage': 'verified'}, 10)]
        old, new = mirror_rows(row, receipts, [])
        self.assertEqual((old[0]['产品'], old[0]['需求状态']), ('afizzy', '已完成'))
        self.assertEqual(new[0]['产品'], 'afmuse')
        self.assertEqual(new[0]['目标语言'], ['德语'])
        self.assertEqual(new[1], {})

    def test_website_append_keeps_previous_outputs_and_waits_for_new_language(self):
        website = {'fields': {'来源': '网页', '需求状态': '待执行', '目标语言': ['德语', '日语'],
                              '复刻结果': [{'file_token': 'old', 'name': 'old.mp4', 'size': 9}]}}
        main = {'需求状态': '已完成', '目标语言': ['日语'], '已完成语言': '日语'}
        patch = merge_existing(main, {'new': ('new.mp4', 10)}, website)
        self.assertNotIn('需求状态', patch)
        self.assertNotIn('目标语言', patch)
        self.assertEqual(patch['复刻结果'], [{'file_token': 'old'}, {'file_token': 'new'}])

    def test_failed_write_preserves_intent_and_rejects_wrong_attachment_identity(self):
        class FailingClient:
            def call(self, method, route, **kwargs):
                raise TimeoutError

        entry = {'key': 'recSource:afizzy', 'fields': {'需求键': 'recSource:afizzy',
                 '复刻结果': [{'file_token': 'f'}]}, 'media': {'f': ('done.mp4', 120)}}
        with TemporaryDirectory() as folder:
            journal = Path(folder)
            with self.assertRaises(TimeoutError):
                write_batch(FailingClient(), journal, [entry], 'create')
            self.assertEqual(len(list((journal/'pending').glob('*.json'))), 1)
            self.assertEqual(len(list((journal/'confirmed').glob('*.json'))), 0)
        row = {'record_id': 'recMirror', 'fields': {'需求键': entry['key'],
               '复刻结果': [{'file_token': 'f', 'name': 'done.mp4', 'size': 121}]}}
        self.assertFalse(confirmed(entry, row))
