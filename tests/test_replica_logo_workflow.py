import copy
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from ua_workflows.replica_cli import Checkpoint, execute, parser
from ua_workflows.replica_logo_workflow import PARTIAL_NAME, SECTION, _compose, run_fixed_logos
from ua_workflows.replica_studio_api import FIXED_LOGO_ID, FIXED_LOGO_OPTIONS, ReplicaError, digest, validate_workflow_body
from ua_workflows.replica_translation import video_duration


class FakeAPI:
    device_auth = True

    def __init__(self):
        self.current = {'id': 'job1', 'status': 'analysis_review', 'revision': 5, 'source_file': 'source.mp4',
                        'step_states': {'analysis': 'done'}, 'translation': {'source_language': 'ja'}}
        self.assets = [{'id': f'{lang}-cta', 'category': 'cta', 'scope': 'default', 'available': True,
                        'language': lang, 'size_bytes': 20} for lang in ('ja', 'de')]
        self.posts = []
        self.downloads = 0
        self.fail = False
        self.trim_applied = True

    def authenticate(self):
        return {'account_id': 'account', 'auth_mode': 'device'}

    def job(self, jid):
        return {**copy.deepcopy(self.current), 'id': jid}

    def request(self, method, route):
        assert method == 'GET'
        if route == '/api/assembly-assets':
            return self.assets
        assert route == '/api/brand-assets'
        return [{'id': FIXED_LOGO_ID, 'kind': 'logo', 'available': True}]

    def logo_replace(self, job, options):
        body = {**options, 'revision': job['revision']}
        validate_workflow_body('POST', '/api/jobs/job1/actions/logo_replace', body)
        self.posts.append(body)
        if self.fail:
            raise ReplicaError('result_unknown', 'Connection lost')
        self.current.update(revision=8, last_action='logo_replace', logo_replace_view={
            'state': 'replaced', 'result_file': 'logo/result.mp4', 'settings': dict(options),
            'report': {'trim': {'applied': self.trim_applied, 'removed_kinds': ['cta'], 'duration_s': 4, 'source_duration_s': 6},
                       'logo_applied': True}})
        return {'id': job['id'], 'status': 'queued', 'revision': 6}

    def download_plan(self, ids, **kwargs):
        self.downloads += 1
        return {'projects': [{'files': [{'url': '/api/jobs/job1/files/logo/result.mp4'}]}]}

    def download(self, jid, entry, path):
        path.write_bytes(b'story')
        return {'sha256': digest(path)}


class FixedLogoWorkflowTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.checkpoint = Checkpoint(self.root / 'state.json', 'account')
        self.api = FakeAPI()

    def test_cli_preflight_is_read_only_and_chooses_original_language(self):
        args = parser().parse_args(['--checkpoint', str(self.checkpoint.path), 'logo', 'job1', '--mode', 'replace', '--check-only'])
        result = execute(args, factory=lambda: self.api)['results'][0]
        self.assertEqual((result['language'], result['cta_id']), ('ja', 'ja-cta'))
        self.assertEqual(result['options'], FIXED_LOGO_OPTIONS)
        self.assertFalse(self.checkpoint.path.exists())
        self.assertEqual(self.api.posts, [])

    def test_fixed_mode_selects_device_transport_for_default_cli_invocation(self):
        args = parser().parse_args(['logo', 'job1', '--mode', 'replace', '--check-only'])
        with patch('ua_workflows.replica_cli.ReplicaAPI.configured', return_value=self.api) as configured:
            self.assertTrue(execute(args)['results'][0]['ok'])
        self.assertEqual(configured.call_args.kwargs['auth_mode'], 'device')

    def test_different_language_does_not_fall_back_to_a_generic_cta(self):
        self.api.current['translation']['source_language'] = 'ko'
        self.api.assets += [{'id': 'builtin_cta_cta', 'category': 'cta', 'scope': 'default', 'available': True,
                             'language': None, 'builtin': True, 'size_bytes': 5}]
        result = run_fixed_logos(self.api, ['job1'], output=self.root, checkpoint=self.checkpoint)['results'][0]
        self.assertEqual(result['code'], 'missing_cta')
        self.assertEqual(self.api.posts, [])

    def receive(self, api, collection, asset_id, path, **kwargs):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(asset_id.encode())
        return digest(path)

    def compose(self, story, cta, logo, path, *, add_corner):
        path.parent.mkdir(parents=True, exist_ok=True)
        part = path.with_name(PARTIAL_NAME)
        part.write_bytes(b'assembled')
        return {'sha256': digest(part), 'path': str(path), 'corner_logo_added': add_corner}

    def run_workflow(self, ids=('job1',)):
        with patch('ua_workflows.replica_logo_workflow._fetch_asset', side_effect=self.receive), \
             patch('ua_workflows.replica_logo_workflow._probe'), patch('ua_workflows.replica_logo_workflow._decode'), \
             patch('ua_workflows.replica_logo_workflow.video_duration', return_value=4), \
             patch('ua_workflows.replica_logo_workflow._compose', side_effect=self.compose), \
             patch('ua_workflows.replica_logo_workflow.time.sleep'):
            return run_fixed_logos(self.api, list(ids), output=self.root, checkpoint=self.checkpoint)

    def test_fixed_request_appends_one_cta_and_resumes_verified_output(self):
        first = self.run_workflow()['results'][0]
        self.assertTrue(first['ok'])
        self.assertFalse(first['corner_logo_added'])
        self.assertEqual(Path(first['path']).read_bytes(), b'assembled')
        self.assertEqual(self.api.posts, [{**FIXED_LOGO_OPTIONS, 'revision': 5}])
        self.assertTrue(self.run_workflow()['results'][0]['reused'])
        self.assertEqual((len(self.api.posts), self.api.downloads), (1, 1))

    def test_old_cta_must_be_confirmed_removed(self):
        self.api.trim_applied = False
        result = self.run_workflow()['results'][0]
        self.assertEqual(result['code'], 'needs_review')
        self.assertEqual(self.api.downloads, 0)
        self.assertIsNone(self.checkpoint.get(SECTION, 'job1').get('output'))

    def test_existing_unfinished_logo_run_is_left_to_its_original_workflow(self):
        self.api.current['logo_replace_view'] = {'state': 'kept_original', 'runs': 1}
        available = run_fixed_logos(self.api, ['job1'], output=self.root)['results'][0]
        self.assertEqual(available['code'], 'needs_review')
        self.assertEqual(self.api.posts, [])

    def test_unknown_neither_repeats_same_request_nor_submits_later_batch_items(self):
        self.api.fail = True
        first = self.run_workflow(('job1', 'job2'))['results']
        self.assertEqual([x['code'] for x in first], ['result_unknown', 'not_submitted'])
        self.assertEqual(self.run_workflow()['results'][0]['code'], 'result_unknown')
        self.assertEqual(len(self.api.posts), 1)

    @unittest.skipUnless(shutil.which('ffmpeg') and shutil.which('ffprobe'), 'requires FFmpeg')
    def test_local_composition_adds_logo_only_to_story_and_keeps_one_cta(self):
        story, cta, logo = (self.root / name for name in ('story.mp4', 'cta.mp4', 'mark.png'))
        subprocess.run(['ffmpeg', '-v', 'error', '-f', 'lavfi', '-i', 'color=black:s=96x160:r=24:d=0.5',
                        '-c:v', 'libx264', '-pix_fmt', 'yuv420p', str(story)], check=True)
        subprocess.run(['ffmpeg', '-v', 'error', '-f', 'lavfi', '-i', 'color=blue:s=160x96:r=25:d=0.4',
                        '-f', 'lavfi', '-i', 'sine=frequency=440:duration=0.4', '-shortest',
                        '-c:v', 'libx264', '-pix_fmt', 'yuv420p', str(cta)], check=True)
        from PIL import Image
        Image.new('RGBA', (32, 32), (255, 0, 255, 255)).save(logo)
        receipt = _compose(story, cta, logo, self.root / 'final.mp4', add_corner=True)
        self.assertTrue(receipt['full_decode_passed'])
        movie = self.root / PARTIAL_NAME
        self.assertAlmostEqual(video_duration(movie), .9, delta=.09)

        def pixel(t):
            return subprocess.check_output(['ffmpeg', '-v', 'error', '-ss', t, '-i', str(movie), '-frames:v', '1',
                                            '-vf', 'crop=2:2:6:8', '-pix_fmt', 'rgb24', '-f', 'rawvideo', '-'])[:3]

        self.assertGreater(pixel('0.2')[0], 160)
        self.assertLess(pixel('0.7')[0], 90)
