import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock

from logo_requests import Requests, POOL
from logo_worker import Worker, quality_fields


class QualityTests(unittest.TestCase):
    def test_risk_choices_and_unassessed(self):
        for platform, expected in (('高风险', '高'), ('待复查', '中'), ('未发现风险', '低')):
            self.assertEqual(quality_fields('afmuse', {'logo_usage_risk': platform}, [])['使用风险'], expected)
        unknown = quality_fields('afizzy', {'logo_usage_risk': '未评估'}, [])
        self.assertNotIn('使用风险', unknown)
        self.assertIn('未给出可核验', unknown['复刻说明'])

    def test_result_quality_written_together_and_recovers_response_without_reupload(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            file = root/'logo.mp4'
            file.write_bytes(b'sample')
            original = {'file_token': 'old', 'name': 'older.mp4', 'size': 11}
            fields = {'目标语言': [], '复刻结果': [original], '需求状态': '执行中'}
            q = Mock(spec=Requests)
            q.record.side_effect = lambda table, rid: {'fields': fields}
            self.assertEqual(POOL, 'tbl8BXEId5O16zue')
            def apply(rid, patch):
                self.assertIn('使用风险', patch)
                self.assertIn('复刻说明', patch)
                fields.update(patch)
                fields['复刻结果'] = [original, {'file_token': 'new', 'name': 'afizzy_logo.mp4', 'size': 6}]
                raise TimeoutError('response lost after write')
            q.put.side_effect = apply
            engine=Mock(product='afizzy')
            engine.attach.return_value=[{'file_token':'new'}]
            worker=Worker(q, root, root, None)
            review={'logo_usage_risk':'高风险','visual_review_flagged':True,
                    'visual_review_message':'第 38、40、41 张截图仍能看到 TipsyChat。'}
            for _ in range(2):
                worker.deliver('recDemo',lambda:fields,root,engine,'logo',file,[],review=review,final=True)
            self.assertEqual(fields['使用风险'],'高')
            self.assertIn('TipsyChat', fields['复刻说明'])
            self.assertEqual(fields['复刻结果'][0], original)
            self.assertEqual(fields['需求状态'],'已完成')
            self.assertEqual(json.loads((root/'delivery/logo.json').read_text())['stage'], 'complete')
            engine.attach.assert_called_once()
            q.put.assert_called_once()
