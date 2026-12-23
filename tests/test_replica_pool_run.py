"""Pool ordering regressions: synthetic files and mocked business APIs only."""
import hashlib
import json
import os
import shutil
import subprocess
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import pytest
from PIL import Image

from scripts import replica_pool_run as pool
from ua_workflows import replica_pool_selective as selective
from ua_workflows.replica_pool_state import sha256_file


def members(*genders):
    return [dict(source_id=f'C{i}', source_name=f'Person {i}', source_gender=g)
            for i, g in enumerate(genders, 1)]


@pytest.fixture
def runner(tmp_path):
    obj = pool.Runner(tmp_path, Mock(), Mock(), {'account_id': 'offline'}, dry=False)
    obj.cli = Mock()
    obj.notify = Mock()
    return obj


@pytest.mark.parametrize('mode', ['all', 'selected', 'missing', 'mismatch'])
def test_reference_alert_follows_successful_write_to_latest_assignees(tmp_path, mode):
    runner = pool.Runner(tmp_path, Mock(), Mock(), {'account_id': 'offline'}, dry=False, selective=True)
    video = tmp_path / 'source.mp4'
    video.write_bytes(b'source')
    fields = {'需求名称': [{'text': '换脸 7<at user_id="all"></at>'}], '需求类型': '替换人物',
              '需求状态': '已验收', '复刻状态': '未启动', '执行人': [{'id': 'ou_old'}],
              '原视频': [{'file_token': 'video', 'name': 'source.mp4'}]}
    if mode in ('selected', 'missing'):
        fields[pool.ROLE_SELECTION_FIELD] = ['C10', 'C2']
    if mode == 'selected':
        fields['人物参考图'] = [{'file_token': key, 'name': key + '.png'} for key in ('a', 'b')]
    row = {'record_id': 'recAlert7', 'fields': fields}
    runner.expected_signature = pool.input_signature(row)
    latest = {**fields, '执行人': [{'id': 'ou_a'}, {'id': 'ou_a'}, {'id': 'all'}, {'id': 'ou_b'}]}
    runner.download = Mock(return_value=video)
    runner.duplicate = Mock(return_value=None)
    request = pool.CastInputNeeded('C2、C10', '需要确认参考图对应关系')
    runner.swap = Mock(side_effect=request)
    if mode == 'mismatch':
        runner.swap.side_effect = lambda *a, **k: runner.map_portraits(members('male'), [video], detected=['female'])
    submitted = []
    def fe(method, path, **kwargs):
        if method == 'PUT':
            assert not submitted
            latest.update(kwargs['json']['fields'])
            return {}
        assert method == 'POST' and path == 'im/v1/messages'
        assert kwargs['params'] == {'receive_id_type': 'open_id'}
        assert latest['复刻状态'] in (pool.WAITING_FOR_CAST_INPUT, '待补充信息')
        submitted.append(kwargs['json'])
        if len(submitted) == 1:
            raise TimeoutError('unknown')
        return {'message_id': 'om_mock'}
    runner.fe = fe
    browser = Mock()
    browser.authenticate.return_value = {'account_id': 'offline'}
    with patch.object(pool, 'pool_rows', return_value=[{**row, 'fields': latest}]), \
         patch.object(pool.ReplicaAPI, 'configured', return_value=browser), \
         patch.object(pool, 'run_selective_swap', side_effect=request):
        outcome = pool.execute_row(runner, row)
    if mode in ('missing', 'mismatch'):
        assert outcome == 'blocked' and latest['复刻状态'] == '待补充信息'
        assert '执行说明' in json.loads(submitted[0]['content'])['text']
    else:
        assert outcome == 'finished' and latest['复刻状态'] == pool.WAITING_FOR_CAST_INPUT
        assert latest[pool.CAST_FIELD] == request.listing
        assert ('C2、C10' if mode == 'selected' else '每个角色') in json.loads(submitted[0]['content'])['text']
    assert not pool.eligible({**row, 'fields': latest}, selective=True)
    assert [item['receive_id'] for item in submitted] == ['ou_a', 'ou_b']
    for item in submitted:
        message = json.loads(item['content'])['text']
        assert message.count('<at ') == 1 and f'<at user_id="{item["receive_id"]}">' in message
        assert '换脸 7' in message and '人物参考图' in message and '继续执行' in message
        assert f'/base/{pool.APP}?table={pool.POOL}&' in message and message.endswith('&record=recAlert7')


@pytest.mark.parametrize('case', ['unassigned', 'test', 'dry', 'delivery', 'stale', 'write_failed'])
def test_reference_alert_skips_non_production_and_unsuccessful_writes(runner, case):
    row = {'record_id': 'recWait', 'fields': {'执行人': [] if case == 'unassigned' else [{'id': 'ou_a'}]}}
    runner.dry = case == 'dry'
    runner.delivery_only = case == 'delivery'
    if case == 'test':
        runner.test_record, runner.pool_table = row['record_id'], pool.TEST_POOL
    runner.put = Mock(return_value=None)
    request = pool.CastInputNeeded('C1', '请确认')
    if case in ('stale', 'write_failed'):
        runner.put.side_effect = pool.ClaimChanged() if case == 'stale' else TimeoutError()
        with pytest.raises(type(runner.put.side_effect)):
            runner.wait_for_cast_input(row, request, '请确认')
    else:
        runner.wait_for_cast_input(row, request, '请确认')
    runner.notify.assert_not_called()


def test_server_cast_order_does_not_shift_uploaded_images(runner):
    cast = members('female', 'male', 'male', 'male', 'male')
    paths = [Path(f'{i}.png') for i in range(5)]
    with patch.object(pool, 'detect_gender', side_effect=['female'] + ['male'] * 4):
        result = runner.map_portraits([cast[4], *cast[:4]], paths)
    assert result == dict(zip([f'C{i}' for i in range(1, 6)], paths))


def test_product_is_bound_to_pool_claim_and_afmuse_cta_cannot_fall_back_to_afizzy(runner):
    from copy import deepcopy

    row = {'record_id': 'recProduct', 'fields': {'需求类型': '替换人物', '需求状态': '已验收'}}
    default = pool.input_signature(row)
    row['fields']['产品'] = 'afizzy'
    assert pool.input_signature(row) == default
    row['fields']['产品'] = 'afmuse'
    assert pool.input_signature(row) != default
    assert pool.claimed_row(row, default, []) is None
    runner.bind_translation_row(deepcopy(row))
    runner.api.settings.return_value = {'product_settings': {'afmuse': {'assembly_defaults':
        {'cta_clips': ['afizzy-japanese', 'afmuse-english']}}}}
    runner.api.request.return_value = [
        {'id': 'afizzy-japanese', 'product': 'afizzy', 'language': 'ja', 'available': True,
         'category': 'cta', 'size_bytes': 4},
        {'id': 'afmuse-english', 'product': 'afmuse', 'language': None, 'available': True,
         'category': 'cta', 'size_bytes': 4},
    ]
    with patch('ua_workflows.replica_logo_workflow._fetch_asset') as fetch:
        path, lang = runner.cta_for('ja')
    assert lang == 'en' and path.name == 'afmuse-english.mp4'
    assert fetch.call_args.args[2] == 'afmuse-english'


@pytest.mark.parametrize('product', ['afizzy', 'afmuse'])
@pytest.mark.parametrize('direct', [True, False])
@pytest.mark.parametrize('selected', [True, False])
def test_new_swap_uses_original_video_and_replica_product_cta(runner, product, direct, selected):
    source, portrait, story, cta, final = (runner.dir / name for name in
        ('source.mp4', 'portrait.png', 'story.mp4', f'{product}-cta.mp4', 'final.mp4'))
    for path in (source, portrait, story, cta, final):
        path.write_bytes(path.name.encode())
    original = {'name': source.name, 'file_token': 'original'}
    fields = {'需求类型': '替换人物', '产品': product, '原视频': [original] if direct else [],
              '关联原素材': [] if direct else [{'record_id': 'recSource'}],
              '人物参考图': [{'name': portrait.name, 'file_token': 'portrait'}]}
    if selected:
        fields[pool.ROLE_SELECTION_FIELD] = ['C1']
    runner.selective = selected
    runner.expected_source_sha = sha256_file(source)
    runner.record = Mock(return_value={'竞品素材（图片/视频/Playable）去除男频': [original],
                                       '复刻母版': [{'file_token': 'old-master'}]})
    runner.download = Mock(side_effect=lambda attachment, path: {'original': source, 'portrait': portrait}[attachment['file_token']])
    runner.ensure_master = Mock(side_effect=AssertionError('master is not a swap input'))
    runner.ensure_afmuse_master = Mock(side_effect=AssertionError('logo is not part of a new swap'))
    runner.duplicate = Mock(return_value=None)
    runner.put = Mock()
    runner.deliver_swap = Mock()
    runner.cta_for = Mock(side_effect=lambda lang: (runner.dir / f'{runner.product}-cta.mp4', lang))
    runner.assemble = Mock(return_value=final)

    def all_roles(master, tag, references, *, post, **kwargs):
        assert master['path'] == source and references == [portrait]
        assert runner.product == product
        return 'original-job', story, 3, 'en', post('original-job', story, 3, 'en')

    def selected_roles(api, auth, checkpoint, source_checkpoint, **kwargs):
        assert kwargs['source'] == source and kwargs['references'] == [portrait]
        assert kwargs['product'] == product and kwargs['recovery_job'] is None
        stitched, restored = kwargs['deliver_media']([story], [(0, 3000)], 'en',
            {'master_sha256': sha256_file(source), 'sha256': sha256_file(source)}, runner.dir)
        return {'path': str(stitched), 'job_id': 'original-job', 'ticket': 'ticket',
                'segments': [], 'bgm_restored': restored}

    def stitch(segments, windows, tail, output, **kwargs):
        assert tail == cta and kwargs['tail_start_ms'] == 0
        output.write_bytes(final.read_bytes())
        return output

    runner.swap = Mock(side_effect=all_roles)
    browser = Mock()
    browser.authenticate.return_value = runner.auth
    with patch.object(pool.ReplicaAPI, 'configured', return_value=browser), \
         patch.object(pool, 'run_selective_swap', side_effect=selected_roles), \
         patch.object(pool, 'assemble_delivery', side_effect=stitch) as assembler, \
         patch.object(pool.subprocess, 'run'):
        runner.run_row({'record_id': 'recNewSwap', 'fields': fields})
    runner.cta_for.assert_called_once_with('en')
    if selected:
        assembler.assert_called_once()
    else:
        assert runner.assemble.call_args.args[:2] == (story, cta)
        assert 'second_start' not in runner.assemble.call_args.kwargs
    runner.cli.assert_not_called()
    runner.deliver_swap.assert_called_once()


def test_recovered_afmuse_swap_requires_the_previous_master_and_ticket(runner):
    row = {'record_id': 'recOldSwap', 'fields': {'需求类型': '替换人物', '产品': 'afmuse',
        '原视频': [{'name': 'source.mp4', 'file_token': 'source'}],
        '人物参考图': [{'name': 'portrait.png', 'file_token': 'portrait'}]}}
    source, master = runner.dir / 'source.mp4', runner.dir / 'old-story.mp4'
    source.write_bytes(b'unmodified source')
    master.write_bytes(b'old master')
    tag = row['record_id'][-8:] + '-afmuse'
    pool.Checkpoint(runner.dir / 'ck' / f'{tag}.json', 'offline').put('video_swaps', 'old-job', {'stage': 'confirmed'})
    runner.recover_confirmed = True
    runner.duplicate = Mock(return_value=None)
    runner.download = Mock(return_value=source)
    runner.ensure_afmuse_master = Mock(return_value={'path': master})
    runner.afmuse_story = Mock(return_value=master)
    runner.media_tag = Mock(return_value=tag)
    with pytest.raises(pool.MultiPersonUnsupported, match='旧版换人票据不一致'):
        runner.run_row(row)
    runner.ensure_afmuse_master.assert_called_once_with(source, existing_only=True)
    runner.cli.assert_not_called()


def test_pool_never_batches_same_video_across_products(runner, tmp_path):
    source = tmp_path / 'source.mp4'
    source.write_bytes(b'same source video')
    runner.download = Mock(return_value=source)
    runner.submit_translation_group = Mock(return_value={'rec1', 'rec2'})
    rows = [{'record_id': f'rec{i}', 'fields': {'需求类型': '替换语言', '需求状态': '已验收',
             '复刻状态': '未启动', '目标语言（单选）': lang, '产品': product,
             '原视频': [{'file_token': f'source-{i}', 'name': 'source.mp4'}]}}
            for i, (lang, product) in enumerate([('日语', 'afmuse'), ('德语', ''), ('法语', 'afizzy')])]
    assert pool.submit_translation_groups(runner, rows) == {'rec1', 'rec2'}
    members = runner.submit_translation_group.call_args.args[0]
    assert [row['record_id'] for row, _ in members] == ['rec1', 'rec2']


def test_selective_c3_generation_resumes_from_the_same_receipt(runner, tmp_path):
    source = tmp_path / 'source.mp4'
    source.write_bytes(b'source')
    portrait = tmp_path / 'C3.png'
    portrait.write_bytes(b'portrait')
    output = tmp_path / 'ready.mp4'
    output.write_bytes(b'result')
    checkpoint = pool.Checkpoint(tmp_path / 'selected.json', 'offline')
    upload_checkpoint = pool.Checkpoint(tmp_path / 'source.json', 'offline')
    job = {'id': 'task', 'status': 'analysis_review', 'step_states': {'analysis': 'done'},
           'cast_members': members('female', 'male', 'male'),
           'segments': [{'index': 1, 'start_s': 0, 'end_s': 10, 'character_ids': ['C3']}]}
    runner.api.job.return_value = job
    def portrait_upload(api, job_id, path, ck, *, source_id, replace):
        assert job_id == 'task' and source_id == 'C3' and path == portrait and replace
        job['cast_members'][2]['portrait_file'] = 'characters/c3.png'
        ck.put('portraits', 'task:C3', {'stage': 'portrait_uploaded', 'portrait_file': 'characters/c3.png',
                                       'identity': {'sha256': sha256_file(path)}})
    def submit(api, job_id, auth, ck, *, replace_source_ids):
        assert replace_source_ids == ['C3']
        receipt = {'id': 'task', 'queue_ticket': 'same-ticket'}
        ck.put('video_swaps', 'task', {'stage': 'confirmed', 'receipt': receipt, 'replace_source_ids': ['C3'],
                                      'keep_source_ids': ['C1', 'C2'], 'portraits': {'C3': 'characters/c3.png'}})
        job.update(status='completed', queue_ticket='same-ticket')
        job['segments'][0]['video_file'] = 'story.mp4'
        return {'ok': True}
    def selection(api, job_id, selected, ck):
        assert selected == ['C3']
        for role in job['cast_members']:
            role['keep_original'] = role['source_id'] != 'C3'
    arguments = dict(selected=['C3'], source=source, references=[portrait],
                     prepare_audio=lambda source, digest: source,
                     review=lambda job, roles, refs: {'C3': refs[0]},
                     prepare_references=lambda job, mapping: mapping,
                     deliver_media=Mock(return_value=(output, False)), check_claim=Mock(), languages=[])
    with patch.object(selective, 'upload_many', return_value={'results': [{'ok': True, 'ids': ['task']}]}), \
         patch.object(selective, 'select_swap_roles', side_effect=selection) as select, \
         patch.object(selective, 'replace_portrait', side_effect=portrait_upload) as upload_ref, \
         patch.object(selective, 'swap_video', side_effect=submit) as generate, \
         patch.object(selective, 'download_segments', return_value=[output]):
        first = selective.run_selective_swap(runner.api, runner.auth, checkpoint, upload_checkpoint, **arguments)
        replay = selective.run_selective_swap(runner.api, runner.auth, checkpoint, upload_checkpoint, **arguments)
        assert first == replay and replay['ticket'] == 'same-ticket'
        select.assert_called_once()
        upload_ref.assert_called_once()
        generate.assert_called_once()
        arguments['deliver_media'].assert_called_once()
        job['segments'][0]['character_ids'] = ['C2', 'C3']
        with pytest.raises(ValueError, match='生成回执'):
            selective.run_selective_swap(runner.api, runner.auth, checkpoint, upload_checkpoint, **arguments)
        generate.assert_called_once()


def test_adopt_selective_completed_rejects_changed_source_ref_or_ticket(runner, tmp_path):
    original = pool.Checkpoint(tmp_path / 'state.json', 'offline')
    original.put('uploads', 'source', {'stage': 'uploaded', 'ids': ['task'], 'identity': {'sha256': 'source-sha'}})
    original.put('portraits', 'task:C3', {'stage': 'portrait_uploaded', 'portrait_file': 'reference.png',
                                         'identity': {'sha256': 'reference-sha'}})
    original.put('video_swaps', 'task', {'stage': 'confirmed', 'receipt': {'id': 'task', 'queue_ticket': 'ticket'},
                                        'replace_source_ids': ['C3'], 'keep_source_ids': ['C1', 'C2'],
                                        'portraits': {'C3': 'reference.png'}})
    segments = [{'index': 1, 'start_s': 0, 'end_s': 5, 'video_file': 'story.mp4'}]
    job = {'id': 'task', 'status': 'completed', 'queue_ticket': 'ticket',
           'cast_members': [{'source_id': 'C1', 'keep_original': True},
                            {'source_id': 'C2', 'keep_original': True},
                            {'source_id': 'C3', 'portrait_file': 'reference.png'}],
           'segments': [{**segments[0], 'character_ids': ['C3']}]}
    runner.api.job.return_value = job
    final = tmp_path / 'delivered.mp4'
    final.write_bytes(b'finished-video')
    pool.save_private(tmp_path / 'delivered.json', {'job_id': 'task', 'path': str(final), 'ticket': 'ticket',
                                                    'sha256': sha256_file(final), 'transport': 'workspace_http'})
    pool.save_private(tmp_path / 'terminal.json', {'job_id': 'task', 'segments': segments,
                                                  'ticket': 'ticket', 'selected': ['C3']})
    def adopt(source='source-sha', reference='reference-sha'):
        return selective.import_completed(tmp_path, runner.ck, runner.api, source, ['C3'], {'C3': reference})
    assert adopt()['path'] == str(final)
    with pytest.raises(ValueError, match='原视频'):
        adopt(source='new-source')
    with pytest.raises(ValueError, match='参考图'):
        adopt(reference='new-reference')
    job['queue_ticket'] = 'new-ticket'
    with pytest.raises(ValueError, match='生成回执'):
        adopt()
    assert [call[0] for call in runner.api.method_calls] == ['job', 'job', 'job']


def test_original_twenty_wrong_order_reports_first_and_fifth(runner):
    cast = members('female', 'male', 'male', 'male', 'male')
    with patch.object(pool, 'detect_gender', side_effect=['male'] * 4 + ['female']):
        with pytest.raises(pool.MultiPersonUnsupported) as error:
            runner.map_portraits([cast[4], *cast[:4]], [Path(f'{i}.png') for i in range(5)])
    assert '第1张 0.png（男）≠ C1 Person 1（女）' in str(error.value)
    assert '第5张 4.png（女）≠ C5 Person 5（男）' in str(error.value)


def test_filenames_never_override_upload_order_even_same_gender(runner):
    paths = [Path('C2_b.png'), Path('C1_a.png')]
    with patch.object(pool, 'detect_gender', return_value='male'):
        result = runner.map_portraits(members('male', 'male')[::-1], paths)
    assert result == {'C1': paths[0], 'C2': paths[1]}


@pytest.mark.parametrize('name', [
    'n3_6b827ab7-c9d7-4228-8119-e3fbde5e4ecf_0_1789700989044.png',
    'C8-亚洲-夜半顶层办公室.png', 'C99_reference.png',
])
def test_asset_ids_and_uuid_never_reject_valid_reference(runner, name):
    with patch.object(pool, 'detect_gender', return_value='male'):
        assert runner.map_portraits(members('male'), [Path(name)]) == {'C1': Path(name)}


def test_ignoring_filename_does_not_bypass_gender_check(runner):
    with patch.object(pool, 'detect_gender', return_value='female'):
        with pytest.raises(pool.MultiPersonUnsupported, match='第1张 C8-reference.png（女）≠ C1'):
            runner.map_portraits(members('male'), [Path('C8-reference.png')])


@pytest.mark.parametrize('name', ['female.png', 'male.png', '男.png', '女.png', 'C1_test.png'])
def test_unknown_image_gender_never_guessed_from_filename(runner, name):
    with patch.object(pool, 'detect_gender', return_value=''):
        with pytest.raises(pool.MultiPersonUnsupported, match='识别不出性别，应为女'):
            runner.map_portraits(members('female'), [Path(name)])


@pytest.mark.parametrize('gender', ['', 'unknown', 'mixed'])
def test_unknown_source_gender_rejected(runner, gender):
    with patch.object(pool, 'detect_gender', return_value='male'):
        with pytest.raises(pool.MultiPersonUnsupported, match='第1个角色 C1 性别未知'):
            runner.map_portraits(members(gender), [Path('a.png')])


def test_single_person_mismatch_is_checked(runner):
    with patch.object(pool, 'detect_gender', return_value='male'):
        with pytest.raises(pool.MultiPersonUnsupported, match='第1张 a.png（男）≠ C1'):
            runner.map_portraits(members('female'), [Path('a.png')])


@pytest.mark.parametrize('cast,paths', [([], []), (members('male'), []),
                                        (members('male'), [Path('a'), Path('b')])])
def test_missing_and_extra_inputs_rejected(runner, cast, paths):
    with pytest.raises(pool.MultiPersonUnsupported):
        runner.map_portraits(cast, paths)


@pytest.mark.parametrize('ids', [['C1', 'C1'], ['C1', 'C3'], ['bad', 'C2']])
def test_invalid_role_ids_block(runner, ids):
    cast = [dict(source_id=i, source_gender='male') for i in ids]
    with pytest.raises(pool.MultiPersonUnsupported):
        runner.map_portraits(cast, [Path('a'), Path('b')])


def test_gender_map_fallback_and_numeric_role_order(runner):
    cast = members(*(['male'] * 12))
    for c in cast:
        c.pop('source_gender')
    with patch.object(pool, 'detect_gender', return_value='male'):
        result = runner.map_portraits(cast[::-1], [Path(f'{i}.png') for i in range(12)],
                                     {c['source_id']: 'male' for c in cast})
    assert result['C2'] == Path('1.png')
    assert result['C10'] == Path('9.png')


def media_response(content):
    response = MagicMock(status_code=200, headers={'Content-Length': str(len(content))})
    response.__enter__.return_value = response
    response.iter_content.return_value = [content]
    return response


def setup_swap(runner):
    video = runner.dir / 'input.mp4'; video.write_bytes(b'offline-video')
    paths = [runner.dir / 'a.png', runner.dir / 'b.png']
    for i, p in enumerate(paths):
        Image.new("RGB", (320, 400), (i, 80, 100)).save(p)
    key = hashlib.sha256(video.read_bytes()).hexdigest()[:16]
    state = {'status': 'analysis_review', 'cast_members': members('female', 'male'),
             'segments': [{'video_file': 'videos/old.mp4', 'end_s': 5}],
             'translation': {'source_language': 'en'}}
    runner.api.job.return_value = state
    def cli(*args, checkpoint=None, **kwargs):
        if args[0] == 'swap':
            state['queue_ticket'] = 'ticket'
            for c in state['cast_members']:
                c['portrait_file'] = 'references/' + c['source_id'] + '.png'
            pool.Checkpoint(checkpoint, 'offline').put('video_swaps', args[1], {
                'stage': 'confirmed', 'receipt': {'id': args[1], 'queue_ticket': 'ticket'},
                'portraits': {c['source_id']: c['portrait_file'] for c in state['cast_members']}})
        return {'characters': state['cast_members'][::-1]}
    runner.cli.side_effect = cli
    runner.save_job(key, {'job_id': 'offline-job'})
    return video, paths, key


def test_new_pool_portraits_pair_by_gender_in_either_attachment_order(runner):
    video, paths, _ = setup_swap(runner)
    row = {'record_id': 'rec-pair', 'fields': {}}
    state = runner.api.job.return_value
    with patch.object(pool, 'detect_gender', side_effect=['male', 'female']):
        assert runner.reviewed_portraits(row, 'offline-job', state, paths, approved=False) == {
            'C2': paths[0], 'C1': paths[1],
        }
    assert not (runner.dir / 'cast-reviews' / 'rec-pair.json').exists()


def test_analyzed_single_role_can_continue_after_a_prior_review(runner):
    row = {'record_id': 'rec-single', 'fields': {}}
    state = {'cast_members': members('male')}
    with pytest.raises(pool.CastInputNeeded):
        runner.reviewed_portraits(row, 'offline-job', state, [], approved=False)
    path = runner.dir / 'portrait.png'
    with patch.object(pool, 'detect_gender', return_value='male'):
        assert runner.reviewed_portraits(row, 'offline-job', state, [path], approved=False) == {'C1': path}
    with patch.object(pool, 'detect_gender', return_value='female'):
        with pytest.raises(pool.MultiPersonUnsupported, match='角色性别对不上'):
            runner.reviewed_portraits(row, 'offline-job', state, [path], approved=False)


def test_adopted_single_role_uses_verified_table_job_before_an_unknown_upload(runner, monkeypatch):
    monkeypatch.setitem(pool.ENV, 'REPLICA_POOL_DISABLE_BGM', '1')
    video, paths, key = setup_swap(runner)
    (runner.dir / 'jobs' / f'{key}.json').unlink()
    old_path = runner.dir / 'ck' / f'{key}.json'
    pool.Checkpoint(old_path, 'offline').put('uploads', 'old-request', {
        'stage': 'upload_unknown', 'identity': {'path': str(runner.dir / 'audio-cache' / 'old.mp4')}})
    before = old_path.read_bytes()
    state = {'status': 'analysis_review', 'last_action': 'analyze', 'revision': 22,
             'step_states': {'analysis': 'done'}, 'source_file': 'source.mp4',
             'cast_members': members('male'),
             'segments': [{'index': 1, 'start_s': 0, 'end_s': 5, 'video_file': None}]}
    runner.api.job.return_value = state
    runner.api.source_matches.return_value = True
    runner.cli.side_effect = None
    runner.wait_swap = Mock()
    runner.collect_swap = Mock(return_value='finished')
    row = {'record_id': 'rec-single', 'fields': {
        'Replica任务ID': 'analyzed-job', '原视频': [{'name': video.name}],
    }}
    with patch.object(pool, 'detect_gender', return_value='male'):
        assert runner.swap({'path': video}, 'rec-single', paths[:1], cast_row=row) == 'finished'
    assert [call.args[:2] for call in runner.cli.call_args_list] == [
        ('portrait', 'analyzed-job'), ('swap', 'analyzed-job')]
    runner.api.source_matches.assert_called_once_with('analyzed-job', 'source.mp4', video.stat().st_size,
                                                      sha256_file(video))
    assert runner.job_state(key)['job_id'] == 'analyzed-job'
    assert old_path.read_bytes() == before


def test_row_analysis_with_different_source_is_held_without_dispatch(runner):
    video, paths, key = setup_swap(runner)
    (runner.dir / 'jobs' / f'{key}.json').unlink()
    runner.api.job.return_value = {'status': 'analysis_review', 'last_action': 'analyze', 'revision': 22,
             'step_states': {'analysis': 'done'}, 'source_file': 'source.mp4',
             'cast_members': members('male'),
             'segments': [{'index': 1, 'start_s': 0, 'end_s': 5, 'video_file': None}]}
    runner.api.source_matches.return_value = False
    row = {'record_id': 'rec-single', 'fields': {'Replica任务ID': 'another-job', '原视频': [{}]}}
    with pytest.raises(pool.MultiPersonUnsupported, match='原视频与飞书附件不一致'):
        runner.swap({'path': video}, 'rec-single', paths[:1], cast_row=row)
    runner.cli.assert_not_called()
    assert runner.job_state(key) == {}


def test_analysis_read_failure_rechecks_original_task_before_advancing(runner):
    video, portraits, key = setup_swap(runner)
    waiting = {'status': 'analyzing', 'step_states': {'analysis': 'running'}}
    ready = {'status': 'analysis_review', 'step_states': {'analysis': 'done'},
             'cast_members': members('male'),
             'segments': [{'index': 1, 'start_s': 0, 'end_s': 5, 'video_file': None}]}
    runner.save_job(key, {'job_id': 'offline-job', 'analysis_pending': True})
    runner.api.job.side_effect = [waiting, ready]
    runner.cli.side_effect = [
        pool.CommandFailure(('status', 'offline-job', '--wait-for', 'analysis'), {'code': 'step_failed'}, ''),
        {}, {},
    ]
    runner.wait_swap = Mock()
    runner.collect_swap = Mock(return_value='finished')
    with patch.object(pool, 'detect_gender', return_value='male'):
        assert runner.swap({'path': video}, 'row', portraits[:1], cast_row={'record_id': 'row', 'fields': {}}) == 'finished'
    assert [call.args[0] for call in runner.cli.call_args_list] == ['status', 'portrait', 'swap']
    assert not runner.job_state(key).get('analysis_pending')


def test_three_roles_pause_then_bind_reviewed_order_and_refresh_changed_analysis(runner):
    _, paths, _ = setup_swap(runner)
    state = {'cast_members': [members('female', 'male', 'male')[i] for i in (0, 2, 1)],
             'analysis': {'gemini': {'on_screen_characters': [
                 {'id': 'C2', 'appearance': 'White beard and red coat',
                  'face_intervals': [{'start_s': 2.4}]},
                 {'id': 'C3', 'appearance': 'Dark hair'},
             ]}}}
    row = {'record_id': 'rec-review', 'fields': {}}
    with pytest.raises(pool.CastInputNeeded) as wait:
        runner.reviewed_portraits(row, 'offline-job', state, [], approved=True)
    listing = wait.value.listing
    assert listing.index('第 2 张') < listing.index('White beard and red coat') < listing.index('第 3 张')
    assert '首次露脸 2.4 秒' in listing
    row['fields'][pool.CAST_FIELD] = [{'text': listing, 'type': 'text'}]
    portraits = [*paths, runner.dir / 'c.png']
    with pytest.raises(pool.CastInputNeeded):
        runner.reviewed_portraits(row, 'offline-job', state, portraits, approved=False)
    with patch.object(pool, 'detect_gender', side_effect=['female', '', 'male']):
        assert runner.reviewed_portraits(row, 'offline-job', state, portraits, approved=True) == {
            'C1': portraits[0], 'C2': portraits[1], 'C3': portraits[2],
        }
    with pytest.raises(pool.CastInputNeeded) as reanalyzed:
        runner.reviewed_portraits(row, 'different-job', state, portraits, approved=True)
    assert reanalyzed.value.listing == listing


@pytest.mark.parametrize('translation_available', [True, False])
def test_cast_text_localization_keeps_binding_and_reuses_the_published_list(runner, monkeypatch, translation_available):
    monkeypatch.setenv('REPLICA_CAST_TEXT_ZH', '1')
    cast = members('female', 'male', 'male')
    state = {'cast_members': [cast[i] for i in (0, 2, 1)],
             'analysis': {'gemini': {'on_screen_characters': [
                 {'id': 'C2', 'appearance': 'White beard and red coat'},
             ]}}}
    localized = {
        'C3': {'name': '男主', 'appearance': '深色卷发'},
        'C1': {'name': '女主', 'appearance': '长卷棕发'},
        'C2': {'name': '圣诞老人', 'appearance': '白胡须、红外套'},
    }
    service = Mock(return_value=localized, side_effect=None if translation_available else TimeoutError())
    monkeypatch.setattr(pool, 'localize_cast_text', service)
    row = {'record_id': 'rec-zh-cast', 'fields': {}}
    with pytest.raises(pool.CastInputNeeded) as wait:
        runner.reviewed_portraits(row, 'offline-job', state, [], approved=False)
    listing = wait.value.listing
    assert list(service.call_args.args[0]) == ['C1', 'C2', 'C3']
    assert service.call_args.args[0]['C2']['appearance'] == 'White beard and red coat'
    if translation_available:
        assert listing.index('C1 女主（女）') < listing.index('C2 圣诞老人（男）') < listing.index('C3 男主（男）')
        assert '白胡须、红外套' in listing
    else:
        assert listing.index('第 2 张') < listing.index('White beard and red coat') < listing.index('第 3 张')
    row['fields'][pool.CAST_FIELD] = listing
    portraits = [runner.dir / f'{i}.png' for i in (1, 2, 3)]
    with patch.object(pool, 'detect_gender', side_effect=['female', 'male', 'male']):
        assert runner.reviewed_portraits(row, 'offline-job', state, portraits, approved=True) == {
            'C1': portraits[0], 'C2': portraits[1], 'C3': portraits[2],
        }
    assert service.call_count == 1


def test_new_pool_waits_before_uploading_or_reuploading_a_terminal_source(runner):
    video, paths, _ = setup_swap(runner)
    state = runner.api.job.return_value
    state.update(status='error', cast_members=members('female', 'male', 'male'))
    row = {'record_id': 'rec-wait', 'fields': {}}
    runner.upload_swap_source = Mock()
    with pytest.raises(pool.CastInputNeeded):
        runner.swap({'path': video}, 'row', paths, cast_row=row)
    runner.upload_swap_source.assert_not_called()
    runner.cli.assert_not_called()


@pytest.mark.parametrize('allow_unknown_gender', [False, True])
@pytest.mark.parametrize('cached', [False, True])
def test_wrong_order_blocks_before_upload_generation_download_or_post(runner, cached, allow_unknown_gender):
    video, paths, key = setup_swap(runner)
    if cached:
        ports = hashlib.sha256('|'.join(hashlib.sha256(p.read_bytes()).hexdigest() for p in paths).encode()).hexdigest()[:16]
        runner.save_job(key, {'job_id': 'offline-job', 'last_tag': 'row', 'last_ports': ports,
                              'portrait_policy': pool.PORTRAIT_POLICY})
    post = Mock()
    with patch.object(pool, 'detect_gender', side_effect=['male', 'female']):
        with pytest.raises(pool.MultiPersonUnsupported):
            runner.swap({'path': video}, 'row', paths, post=post, allow_unknown_gender=allow_unknown_gender)
    assert [c.args[0] for c in runner.cli.call_args_list] == ['characters']
    runner.api.session.get.assert_not_called()
    post.assert_not_called()


@pytest.mark.parametrize('gender,approved', [('female', False), ('', True)])
def test_fixed_order_uploads_exact_role_mapping_then_submits_once(runner, gender, approved):
    video, paths, key = setup_swap(runner)
    runner.api.session.get.return_value = media_response(b'offline-result')
    with patch.object(pool, 'detect_gender', side_effect=[gender, 'male']):
        runner.swap({'path': video}, 'row', paths, allow_unknown_gender=approved)
    uploads = [c for c in runner.cli.call_args_list if c.args[0] == 'portrait']
    assert {c.args[4]: c.args[2] for c in uploads} == {'C1': str(paths[0]), 'C2': str(paths[1])}
    assert sum(c.args[0] == 'swap' for c in runner.cli.call_args_list) == 1
    assert runner.job_state(key)['portrait_policy'] == pool.PORTRAIT_POLICY


def test_legacy_segment_never_reused_or_regenerated(runner):
    video, paths, key = setup_swap(runner)
    ports = hashlib.sha256('|'.join(hashlib.sha256(p.read_bytes()).hexdigest() for p in paths).encode()).hexdigest()[:16]
    runner.save_job(key, {'job_id': 'offline-job', 'last_tag': 'row', 'last_ports': ports})
    with patch.object(pool, 'detect_gender', side_effect=['female', 'male']):
        with pytest.raises(pool.MultiPersonUnsupported, match='历史换人片段'):
            runner.swap({'path': video}, 'row', paths)
    assert [c.args[0] for c in runner.cli.call_args_list] == ['characters']


def test_current_final_roundtrip_and_legacy_final_block(runner):
    result = runner.dir / 'out.mp4'; result.write_bytes(b'offline')
    runner.save_result('row', 'video', 'ports', 'job', [result])
    assert runner.load_result('row', 'video', 'ports')['files'] == [str(result)]
    path = runner.dir / 'finals/row.json'
    data = json.loads(path.read_text()); data.pop('portrait_policy')
    path.write_text(json.dumps(data))
    with pytest.raises(pool.MultiPersonUnsupported, match='历史成品'):
        runner.load_result('row', 'video', 'ports')


def test_final_cache_checks_actual_order_before_reuse_or_legacy_block(runner):
    result = runner.dir / 'out.mp4'; result.write_bytes(b'offline')
    runner.save_result('row', 'video', 'ports', 'job', [result])
    cast = members('female', 'male')
    runner.cli.return_value = {'characters': cast[::-1]}
    runner.api.job.return_value = {'cast_members': cast}
    with patch.object(pool, 'detect_gender', side_effect=['male', 'female']):
        with pytest.raises(pool.MultiPersonUnsupported, match='第1张'):
            runner.load_result('row', 'video', 'ports', portraits=[Path('a'), Path('b')])
    runner.api.session.get.assert_not_called()


def test_explicit_redo_does_not_trust_or_delete_legacy_final(runner):
    result = runner.dir / 'out.mp4'; result.write_bytes(b'offline')
    runner.save_result('row', 'video', 'ports', 'job', [result])
    path = runner.dir / 'finals/row.json'
    data = json.loads(path.read_text()); data.pop('portrait_policy')
    path.write_text(json.dumps(data))
    before = path.read_bytes()
    runner.redo_unverified = True
    assert runner.load_result('row', 'video', 'ports') is None
    assert path.read_bytes() == before and result.read_bytes() == b'offline'


@pytest.mark.parametrize('unknown', [None, 'intent', 'unknown'])
def test_explicit_redo_validates_and_never_replays_unknown(runner, unknown):
    video, paths, key = setup_swap(runner)
    ports = hashlib.sha256('|'.join(hashlib.sha256(p.read_bytes()).hexdigest() for p in paths).encode()).hexdigest()[:16]
    runner.save_job(key, {'job_id': 'offline-job', 'last_tag': 'row', 'last_ports': ports})
    runner.redo_unverified = True
    if unknown:
        pool.Checkpoint(runner.dir / 'ck/row.json', 'offline').put('video_swaps', 'offline-job', {'stage': unknown})
    runner.api.session.get.return_value = media_response(b'result')
    with patch.object(pool, 'detect_gender', side_effect=['female', 'male']):
        if unknown:
            with pytest.raises(pool.MultiPersonUnsupported, match='回执未知'):
                runner.swap({'path': video}, 'row', paths)
        else:
            runner.swap({'path': video}, 'row', paths)
    assert sum(c.args[0] == 'swap' for c in runner.cli.call_args_list) == (0 if unknown else 1)
    if unknown:
        assert [c.args[0] for c in runner.cli.call_args_list] == ['characters']


def test_explicit_redo_still_rejects_wrong_order(runner):
    video, paths, key = setup_swap(runner)
    runner.redo_unverified = True
    with patch.object(pool, 'detect_gender', side_effect=['male', 'female']):
        with pytest.raises(pool.MultiPersonUnsupported, match='第1张'):
            runner.swap({'path': video}, 'row', paths)
    assert [c.args[0] for c in runner.cli.call_args_list] == ['characters']


def test_explicit_redo_cannot_run_whole_pool():
    with patch.object(pool, 'Feishu') as feishu, patch('sys.argv', ['pool', '--redo-unverified']):
        with pytest.raises(SystemExit) as error:
            pool.main()
    assert error.value.code == 2
    feishu.assert_not_called()


def test_complete_partial_swap_is_not_a_candidate_for_full_swap_reuse(runner):
    fields = {'需求类型': '替换人物', '原视频': [{'name': 'video.mp4', 'size': 10}],
              '人物参考图': [{'name': 'reference.png', 'size': 2}]}
    partial = {'record_id': 'partial', 'fields': {
        **fields, '复刻状态': '已完成', '复刻结果': [{'file_token': 'partial-file'}], '要替换的人物': ['C3'],
    }}
    runner.fe = Mock(return_value={'items': [partial]})
    assert runner.duplicate(fields) is None


def test_legacy_duplicate_cannot_bypass_validation(runner):
    runner.duplicate = Mock(return_value=('other-record', [{'file_token': 'old'}]))
    row = {'record_id': 'record', 'fields': {'需求类型': '替换人物',
           '原视频': [{'name': 'video.mp4'}], '人物参考图': [{'name': 'a.png'}]}}
    with pytest.raises(pool.MultiPersonUnsupported, match='相同需求的历史成品'):
        runner.run_row(row)
    runner.feishu.call.assert_not_called()
    runner.cli.assert_not_called()


@pytest.mark.parametrize('status', ['', '继续执行'])
def test_same_name_reference_files_keep_separate_bytes(runner, status):
    runner.duplicate = Mock(return_value=None)
    seen = []
    def download(att, dest):
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(att['file_token'].encode()); seen.append(dest)
        return dest
    runner.download = Mock(side_effect=download)
    runner.swap = Mock(side_effect=pool.MultiPersonUnsupported('stop before generation'))
    row = {'record_id': 'record', 'fields': {'需求类型': '替换人物',
           '复刻状态': status,
           '原视频': [{'name': 'video.mp4', 'file_token': 'source'}],
           '人物参考图': [{'name': 'same.png', 'file_token': 'one'},
                        {'name': 'same.png', 'file_token': 'two'}]}}
    with pytest.raises(pool.MultiPersonUnsupported): runner.run_row(row)
    assert runner.swap.call_args.kwargs['allow_unknown_gender'] is (status == '继续执行')
    assert seen[1] != seen[2]
    assert [p.read_bytes() for p in seen[1:]] == [b'one', b'two']


def test_confirmed_review_survives_restart_only_for_same_inputs(runner):
    from ua_workflows.replica_pool_scheduler import input_signature
    row = {'record_id': 'record', 'fields': {'复刻状态': '继续执行',
           '人物参考图': [{'file_token': 'original'}]}}
    runner.expected_signature = input_signature(row)
    assert runner.portrait_gender_override(row)

    restarted = pool.Runner(runner.dir, Mock(), Mock(), {'account_id': 'offline'},
                            dry=False, recover_confirmed=True)
    restarted.expected_signature = input_signature(row)
    row['fields']['复刻状态'] = '换人中'
    assert restarted.portrait_gender_override(row)
    row['fields']['人物参考图'][0]['file_token'] = 'changed'
    restarted.expected_signature = input_signature(row)
    assert not restarted.portrait_gender_override(row)


def test_main_writes_rejection_without_notification_or_completion(runner):
    row = {'record_id': 'record', 'fields': {'需求名称': 'offline', '需求类型': '替换人物',
                                         '需求状态': '已验收', '复刻状态': '继续执行', '产品': 'afizzy'}}
    runner.fe = Mock(return_value={'items': [row]})
    runner.run_row = Mock(side_effect=pool.MultiPersonUnsupported('第1张应该是女'))
    runner.put = Mock()
    with patch.object(pool, 'Feishu'), patch.object(pool.ReplicaAPI, 'configured'), \
         patch.object(pool, 'Runner', return_value=runner), patch('sys.argv', ['pool']):
        pool.main()
    payload = runner.put.call_args.args[2]
    assert payload['复刻状态'] == '待补充信息'
    assert '第1张应该是女' in payload['执行说明']
    assert '复刻结果' not in payload
    runner.notify.assert_not_called()


def test_pool_translation_mandatory_product_skips_blank_before_download_or_dispatch(runner):
    runner.require_product = True
    rows = [{'record_id': f'recGate{i}', 'fields': {'需求类型': '替换语言', '需求状态': '已验收',
             '复刻状态': '未启动', '目标语言（单选）': lang, '原视频': [{'file_token': 'same'}]}}
            for i, lang in enumerate(('德语', '日语'))]
    runner.fe = Mock(return_value={'items': rows})
    runner.download = Mock()
    runner.run_row = Mock()
    with (patch.object(pool, 'Feishu'), patch.object(pool.ReplicaAPI, 'configured'),
          patch.object(pool, 'Runner', return_value=runner), patch('sys.argv', ['pool', '--types', '替换语言'])):
        pool.main()
        runner.download.assert_not_called()
        runner.run_row.assert_not_called()
        rows[0]['fields']['产品'] = 'afmuse'
        pool.main()
    runner.run_row.assert_called_once_with(rows[0])


def test_actual_assembly_works_without_tools_on_callers_path(runner):
    ffmpeg = shutil.which('ffmpeg')
    if not ffmpeg:
        pytest.skip('ffmpeg required for real assembly regression')
    clip = runner.dir / 'synthetic.mp4'
    subprocess.run([ffmpeg, '-v', 'error', '-f', 'lavfi', '-i', 'color=c=blue:s=32x32:r=30',
                    '-f', 'lavfi', '-i', 'sine=frequency=220:sample_rate=48000', '-t', '0.2',
                    '-c:v', 'libx264', '-pix_fmt', 'yuv420p', '-c:a', 'aac', str(clip)], check=True)
    with patch.dict(os.environ, {'PATH': '/no-tools-on-this-path'}):
        final = runner.assemble(clip, clip, 'synthetic-out')
    assert final.stat().st_size > 0


def confirmed_recovery(runner):
    video, paths, key = setup_swap(runner)
    state = runner.api.job.return_value
    state['queue_ticket'] = 'ticket'
    for c in state['cast_members']: c['portrait_file'] = 'references/' + c['source_id'] + '.png'
    cp = pool.Checkpoint(runner.dir / 'ck/row.json', 'offline')
    cp.put('video_swaps', 'offline-job', {'stage': 'confirmed',
           'receipt': {'id': 'offline-job', 'queue_ticket': 'ticket'},
           'portraits': {c['source_id']: c['portrait_file'] for c in state['cast_members']}})
    for c, p in zip(state['cast_members'], paths):
        cp.put('portraits', 'offline-job:' + c['source_id'], {'stage': 'portrait_uploaded',
               'portrait_file': c['portrait_file'], 'identity': {'bytes': p.stat().st_size,
               'sha256': hashlib.sha256(p.read_bytes()).hexdigest()}})
    runner.api.session.get.return_value = media_response(b'new-result')
    runner.recover_confirmed = True
    return video, paths, key, cp, state


def test_confirmed_restart_only_polls_original_generation(runner):
    video, paths, key, cp, state = confirmed_recovery(runner)
    post = Mock(return_value='assembled')
    with patch.object(pool, 'detect_gender', side_effect=['female', 'male']):
        result = runner.swap({'path': video}, 'row', paths, post=post)
    assert [c.args[0] for c in runner.cli.call_args_list] == ['characters', 'status']
    assert result[-1] == 'assembled'
    post.assert_called_once()
    assert runner.job_state(key)['portrait_policy'] == pool.PORTRAIT_POLICY


@pytest.mark.parametrize('change', ['ticket', 'portrait_file', 'reference_sha', 'unknown'])
def test_recovery_mismatch_never_uploads_or_submits(runner, change):
    video, paths, key, cp, state = confirmed_recovery(runner)
    if change == 'ticket': state['queue_ticket'] = 'another-task'
    if change == 'portrait_file': state['cast_members'][0]['portrait_file'] = 'another.png'
    if change == 'reference_sha': Image.new('RGB', (320, 400), 'green').save(paths[0])
    if change == 'unknown':
        record = cp.get('video_swaps', 'offline-job'); record['stage'] = 'unknown'
        cp.put('video_swaps', 'offline-job', record)
    with patch.object(pool, 'detect_gender', side_effect=['female', 'male']):
        with pytest.raises(pool.MultiPersonUnsupported):
            runner.swap({'path': video}, 'row', paths)
    assert [c.args[0] for c in runner.cli.call_args_list] == ['characters']
    runner.api.session.get.assert_not_called()


def test_recovery_before_first_generation_can_submit_once(runner):
    video, paths, key = setup_swap(runner)
    runner.recover_confirmed = True
    runner.api.session.get.return_value = media_response(b'result')
    with patch.object(pool, 'detect_gender', side_effect=['female', 'male']):
        runner.swap({'path': video}, 'row', paths)
    assert sum(c.args[0] == 'swap' for c in runner.cli.call_args_list) == 1


def test_changed_generation_ticket_at_completion_is_not_delivered(runner):
    video, paths, key, cp, state = confirmed_recovery(runner)
    state['queue_ticket'] = 'externally-submitted'
    with pytest.raises(pool.MultiPersonUnsupported, match='生成完成时'):
        runner.collect_swap('offline-job', 'row', None, {}, key, 'ports')
    runner.api.session.get.assert_not_called()


@pytest.mark.parametrize('status', ['generating', 'queued', 'error', 'interrupted'])
def test_collection_does_not_deliver_old_segment_when_job_is_not_ready(runner, status):
    video, paths, key = setup_swap(runner)
    runner.api.job.return_value['status'] = status
    post = Mock()
    with pytest.raises((RuntimeError, pool.PlatformRejected)):
        runner.collect_swap('offline-job', 'row', post, {}, key, 'ports')
    post.assert_not_called(); runner.api.session.get.assert_not_called()


def test_second_process_cannot_run_an_already_claimed_record(runner):
    from ua_workflows.replica_pool_scheduler import acquire, record_lock_path
    fd = acquire(record_lock_path(runner.dir, 'row'))
    runner._run_row = Mock()
    try:
        runner.run_row({'record_id': 'row', 'fields': {}})
        runner._run_row.assert_not_called()
    finally:
        __import__('os').close(fd)
    runner.run_row({'record_id': 'row', 'fields': {}})
    runner._run_row.assert_called_once()


def delivery(runner):
    file = runner.dir / 'final.mp4'; file.write_bytes(b'validated video')
    remote = {}; metadata = {}
    def attach(path, name):
        metadata.update(name=name, size=path.stat().st_size)
        return [{'file_token': 'uploaded'}]
    def put(table, rid, fields):
        remote.update(fields)
        remote['复刻结果'] = [{**a, **metadata} for a in remote['复刻结果']]
    runner.attach = Mock(side_effect=attach)
    runner.put = Mock(side_effect=put)
    runner.fe = Mock(return_value={'items': [{'record_id': 'row', 'fields': remote}]})
    return file


def test_delivery_reuses_confirmed_upload_and_write(runner):
    file = delivery(runner)
    runner.deliver_swap('row', [file], ['final.mp4'], 'done')
    with patch.object(pool, 'pool_rows', return_value=[{'record_id': 'row', 'fields':
         {'复刻状态': '已完成', '复刻结果': [{'file_token': 'uploaded', 'name': 'final.mp4', 'size': file.stat().st_size}]}}]):
        runner.deliver_swap('row', [file], ['final.mp4'], 'done')
    runner.attach.assert_called_once(); runner.put.assert_called_once()


def test_rebound_delivery_writes_only_new_binding_and_final_result(runner):
    file = delivery(runner)
    with pytest.raises(pool.MultiPersonUnsupported, match='新任务与成品'):
        runner.deliver_swap('row', [file], ['final.mp4'], 'done',
                            saved_generation={'job_id': 'different'}, binding_job_id='new-job')
    runner.attach.assert_not_called()
    runner.deliver_swap('row', [file], ['final.mp4'], 'done',
                        saved_generation={'job_id': 'new-job'}, binding_job_id='new-job')
    args = runner.put.call_args.args
    assert args[1] == 'row'
    assert args[2]['Replica任务ID'] == 'new-job'
    assert args[2]['复刻状态'] == '已完成'
    assert '原视频' not in args[2]
    runner.attach.assert_called_once_with(file, 'final.mp4')


def test_upload_404_recovers_only_a_verified_source_without_resubmitting(runner):
    path = runner.dir / 'source.mp4'
    path.write_bytes(b'video')
    checkpoint = runner.dir / 'ck' / 'source.json'
    fingerprint = hashlib.sha256(str(path).encode()).hexdigest()
    pool.Checkpoint(checkpoint, 'offline').put('uploads', fingerprint, {
        'stage': 'upload_unknown', 'request_id': 'a' * 32, 'dispatch_started_at': 100,
        'identity': {'path': str(path), 'name': path.name, 'sha256': sha256_file(path), 'bytes': 5},
    })
    runner.cli.side_effect = pool.CommandFailure(('upload',), {'results': [{
        'ok': False, 'code': 'result_unknown', 'http_status': 404,
    }]}, runner.dir / 'diagnostic.json')
    state = {'id': 'found', 'source_name': path.name, 'source_file': 'upload.mp4',
             'created_at': 101, 'variant': 1}
    runner.api.list_jobs.return_value = [state]
    runner.api.job.return_value = state
    runner.api.source_matches.return_value = True
    assert runner.upload_swap_source(path, checkpoint) == 'found'
    receipt = pool.Checkpoint(checkpoint, 'offline').get('uploads', fingerprint)
    assert (receipt['ids'], receipt['receipt_confirmed']) == (['found'], False)
    runner.cli.assert_called_once()
    runner.api.source_matches.assert_called_once_with('found', 'upload.mp4', 5, sha256_file(path))


def test_bgm_replacement_rechecks_original_analysis_after_service_interruption(runner):
    from scripts import replica_pool_bgm_retry as recovery

    ready = {'step_states': {'analysis': 'done'}}
    unavailable = pool.ReplicaError('http_error', 'temporarily unavailable', 503)
    with patch.object(recovery, 'wait_for_job', side_effect=[unavailable, ready]) as wait:
        with patch.object(recovery.time, 'sleep'):
            assert recovery.wait_for_analysis(runner, 'replacement') == ready
    assert [attempt.args[1] for attempt in wait.call_args_list] == ['replacement', 'replacement']
    runner.api.upload.assert_not_called()


def test_bgm_replacement_aligns_small_platform_frame_drift(runner):
    from scripts import replica_pool_bgm_retry as recovery

    source = runner.dir / 'short-picture.mp4'
    subprocess.run(['ffmpeg', '-nostdin', '-v', 'error', '-f', 'lavfi', '-i',
                    'testsrc2=size=160x96:rate=24:duration=0.9', '-f', 'lavfi', '-i',
                    'sine=frequency=440:duration=1', '-c:v', 'libx264', '-c:a', 'aac', str(source)],
                   check=True, env=pool.ENV)
    corrected = recovery.align_story_for_music(source, 1.0, runner.dir / 'aligned.mp4')
    streams = recovery._streams(corrected)
    assert corrected != source
    assert all(recovery._timing(recovery._one(streams, kind))[0] == pytest.approx(1, abs=0.025)
               for kind in ('video', 'audio'))
    audio_hashes = [subprocess.check_output(['ffmpeg', '-nostdin', '-v', 'error', '-i', str(path),
                                            '-map', '0:a:0', '-c:a', 'copy', '-f', 'hash', '-'],
                                           env=pool.ENV)
                    for path in (source, corrected)]
    assert audio_hashes[0] == audio_hashes[1]
    with pytest.raises(ValueError, match='超过四帧'):
        recovery.align_story_for_music(source, 1.25, runner.dir / 'reject.mp4')


def test_unknown_attachment_is_never_reuploaded(runner):
    file = delivery(runner); runner.attach.side_effect = TimeoutError('unconfirmed')
    with pytest.raises(TimeoutError): runner.deliver_swap('row', [file], ['out.mp4'], 'done')
    with pytest.raises(pool.MultiPersonUnsupported, match='上传回执'):
        runner.deliver_swap('row', [file], ['out.mp4'], 'done')
    runner.attach.assert_called_once(); runner.put.assert_not_called()


@pytest.mark.parametrize('applied', [False, True])
def test_unknown_record_write_is_read_back_not_replayed(runner, applied):
    file = delivery(runner); runner.put.side_effect = TimeoutError('unknown write')
    fields = {'复刻状态': '已完成', '复刻结果': [{'file_token': 'uploaded', 'name': 'out.mp4',
              'size': file.stat().st_size}]} if applied else {}
    with patch.object(pool, 'pool_rows', return_value=[{'record_id': 'row', 'fields': fields}]):
        if applied:
            runner.deliver_swap('row', [file], ['out.mp4'], 'done')
            runner.deliver_swap('row', [file], ['out.mp4'], 'done')
        else:
            with pytest.raises(TimeoutError): runner.deliver_swap('row', [file], ['out.mp4'], 'done')
            with pytest.raises(pool.MultiPersonUnsupported, match='写表回执'):
                runner.deliver_swap('row', [file], ['out.mp4'], 'done')
    runner.attach.assert_called_once(); runner.put.assert_called_once()


def test_changed_live_inputs_prevent_result_overwrite(runner):
    from ua_workflows.replica_pool_scheduler import input_signature
    file = delivery(runner)
    old = {'record_id': 'row', 'fields': {'需求状态': '已验收', '人物参考图': [{'file_token': 'old'}]}}
    runner.expected_signature = input_signature(old)
    new = {'record_id': 'row', 'fields': {'需求状态': '已验收', '人物参考图': [{'file_token': 'new'}]}}
    with patch.object(pool, 'pool_rows', return_value=[new]):
        with pytest.raises(pool.MultiPersonUnsupported, match='生成期间'):
            runner.deliver_swap('row', [file], ['out.mp4'], 'done')
    runner.attach.assert_not_called(); runner.put.assert_not_called()


def test_changed_portrait_preserves_old_final_and_reuses_its_own_receipts(runner):
    old_file = runner.dir / 'old.mp4'
    old_file.write_bytes(b'old')
    runner.save_result('row', 'video', 'oldports', 'job', [old_file])
    tag = runner.media_tag('row', 'video', 'newports', [])
    assert tag != 'row' and tag == runner.media_tag('row', 'video', 'newports', [])
    assert runner.media_tag('row', 'video', 'oldports', []) == 'row'
    assert runner.load_result('row', 'video', 'oldports')['files'] == [str(old_file)]


def test_confirmed_receipt_on_explicit_continue_is_read_only(runner):
    video, paths, _, _, _ = confirmed_recovery(runner)
    runner.recover_confirmed = False
    with patch.object(pool, 'detect_gender', side_effect=['female', 'male']):
        runner.swap({'path': video}, 'row', paths)
    assert [c.args[0] for c in runner.cli.call_args_list] == ['characters', 'status']


def editing_row(runner):
    row = {'record_id': 'row', 'fields': {'需求状态': '已验收', '复刻状态': '换人中',
           '人物参考图': [{'file_token': 'old'}]}}
    runner.active_record, runner.expected_status = 'row', '换人中'
    runner.expected_signature = pool.input_signature(row)
    return row


@pytest.mark.parametrize('operation', ['portrait', 'swap', 'upload', 'logo'])
def test_fresh_claim_required_before_external_submission(runner, operation):
    row = editing_row(runner)
    runner.claim_portraits = row['fields']['人物参考图']
    row['fields']['原视频'] = [{'file_token': 'different-video'}]
    with patch.object(pool, 'pool_rows', return_value=[row]), patch.object(pool.subprocess, 'run') as submit:
        with pytest.raises(pool.ClaimChanged):
            pool.Runner.cli(runner, operation, 'job')
    submit.assert_not_called()


@pytest.mark.parametrize('field,value', [('复刻状态', '继续执行'), ('需求状态', '修改中')])
def test_stale_worker_cannot_write_even_its_error(runner, field, value):
    row = editing_row(runner)
    row['fields'][field] = value
    runner.run_row = Mock(side_effect=pool.PlatformRejected('copyright restrictions'))
    runner.fe = Mock()
    with patch.object(pool, 'pool_rows', return_value=[row]):
        assert pool.execute_row(runner, row) == 'superseded'
    runner.fe.assert_not_called()
    runner.notify.assert_not_called()


def test_existing_attachment_reuse_detects_new_selection_at_final_write(runner):
    from copy import deepcopy
    row = editing_row(runner)
    changed = deepcopy(row)
    changed['fields']['复刻状态'] = '继续执行'
    runner.fe = Mock()
    result = [{'file_token': 'done', 'name': 'film.mp4', 'size': 22}]
    with patch.object(pool, 'pool_rows', side_effect=[[row], [row], [changed]]):
        with pytest.raises(pool.ClaimChanged):
            runner.deliver_swap('row', [], ['film.mp4'], '复用', existing=result)
    runner.fe.assert_not_called()
    journals = list((runner.dir / 'deliveries/row').glob('*.json'))
    assert json.loads(journals[0].read_text())['phase'] == 'uploaded'


@pytest.mark.parametrize('ticket,actual', [(None, False), ('other', False), ('current', True)])
def test_only_own_failed_ticket_reports_provider_rejection(runner, ticket, actual):
    if ticket:
        pool.Checkpoint(runner.dir / 'ck/row.json', 'offline').put('video_swaps', 'job',
            {'stage': 'confirmed', 'receipt': {'id': 'job', 'queue_ticket': ticket}})
    error = runner.failed_swap('job', 'row', {'queue_ticket': 'current', 'error': 'copyright restrictions'})
    outcome, fields = pool.pool_failure(error, rejected=isinstance(error, pool.PlatformRejected))
    assert outcome == ('failed' if actual else 'manual')
    assert ('版权' in fields['执行说明']) == actual


@pytest.mark.parametrize('existing', [True, False])
def test_delivers_claimed_portrait_after_reference_edit_and_preserves_live_inputs(runner, existing):
    row = editing_row(runner)
    runner.claim_portraits = [{'file_token': 'old', 'name': '原图.png'}]
    row['fields']['人物参考图'] = runner.claim_portraits
    runner.expected_signature = pool.input_signature(row)
    row['fields']['人物参考图'] = [{'file_token': 'new', 'name': '新图.png'}]
    file = runner.dir / 'old.mp4'
    file.write_bytes(b'previously generated')
    attachment = {'name': 'film.mp4', 'size': file.stat().st_size, 'file_token': 'delivered'}
    runner.attach = Mock(return_value=[attachment])
    def api(method, route, **kwargs):
        assert method == 'PUT'
        fields = kwargs['json']['fields']
        assert '人物参考图' not in fields
        assert '原图.png' in fields['执行说明']
        row['fields'].update(fields)
        row['fields']['复刻结果'] = [attachment]
    runner.fe = Mock(side_effect=api)
    with patch.object(pool, 'pool_rows', return_value=[row]):
        runner.check_claim()
        runner.deliver_swap('row', [] if existing else [file], ['film.mp4'], '成品',
                            existing=[attachment] if existing else None)
    assert runner.fe.call_count == 1
    assert row['fields']['复刻状态'] == '已完成'
    assert row['fields']['人物参考图'][0]['file_token'] == 'new'
    assert runner.attach.call_count == (0 if existing else 1)
    runner.cli.assert_not_called()


def test_partial_segment_read_timeout_retries_original_ticket_and_keeps_source_locked(runner):
    video, paths, key, cp, state = confirmed_recovery(runner)
    checkpoint = cp.path.read_bytes()
    interrupted = media_response(b'partial')
    def interrupted_read(size):
        yield b'partial'
        raise pool.requests.ConnectionError('Read timed out')
    interrupted.iter_content.side_effect = interrupted_read
    runner.api.session.get.side_effect = [interrupted, media_response(b'complete')]
    runner.active_record = 'row'
    runner.check_claim = Mock()
    runner.put = Mock()
    def during_backoff(seconds):
        assert seconds == 15
        fd = pool.acquire(runner.dir / 'locks' / (key + '.lock'))
        assert fd is None
        assert not (runner.dir / 'swaps/row-raw.mp4').exists()
    with patch.object(pool, 'detect_gender', side_effect=['female', 'male']), patch.object(pool, 'time', Mock(sleep=during_backoff)):
        _, out, *_ = runner.swap({'path': video}, 'row', paths)
    assert out.read_bytes() == b'complete'
    assert runner.api.session.get.call_args_list[0] == runner.api.session.get.call_args_list[1]
    assert [c.args[0] for c in runner.cli.call_args_list] == ['characters', 'status']
    runner.put.assert_called_once()
    assert cp.path.read_bytes() == checkpoint
    assert not list(out.parent.glob('*.part'))


@pytest.mark.parametrize('changed', ['before_retry', 'during_download', 'before_write'])
def test_changed_ticket_at_each_delivery_boundary_stops_result(runner, changed):
    _, _, key, cp, state = confirmed_recovery(runner)
    def change(*args):
        state['queue_ticket'] = 'someone-else'
    if changed == 'before_retry':
        runner.api.session.get.side_effect = pool.requests.Timeout()
        with patch.object(pool.time, 'sleep', side_effect=change), pytest.raises(pool.MultiPersonUnsupported):
            runner.collect_swap('offline-job', 'row', None, {}, key, 'ports')
        assert runner.api.session.get.call_count == 1
    elif changed == 'during_download':
        def stream(size):
            yield b'new-result'
            change()
        runner.api.session.get.return_value.iter_content.side_effect = stream
        with pytest.raises(pool.MultiPersonUnsupported):
            runner.collect_swap('offline-job', 'row', None, {}, key, 'ports')
        assert not (runner.dir / 'swaps/row-raw.mp4').exists()
    else:
        _, out, *_ = runner.collect_swap('offline-job', 'row', None, {}, key, 'ports')
        runner.attach = Mock(return_value=[{'file_token': 'uploaded'}])
        runner.put = Mock()
        change()
        with pytest.raises(pool.MultiPersonUnsupported):
            runner.deliver_swap('row', [out], ['result.mp4'], '已完成')
        runner.put.assert_not_called()
    assert runner.swap_audit['queue_ticket'] == 'ticket' and runner.swap_audit['observed_ticket'] == 'someone-else'


def test_download_outage_exhausts_only_gets_and_preserves_old_file(runner):
    _, _, key, cp, _ = confirmed_recovery(runner)
    out = runner.dir / 'swaps/row-raw.mp4'
    out.parent.mkdir(); out.write_bytes(b'old')
    runner.api.session.get.side_effect = pool.requests.Timeout()
    with patch.object(pool.time, 'sleep') as sleep, pytest.raises(RuntimeError) as exc:
        runner.collect_swap('offline-job', 'row', None, {}, key, 'ports')
    assert [c.args[0] for c in sleep.call_args_list] == [15, 30, 60]
    assert runner.api.session.get.call_count == 4 and out.read_bytes() == b'old'
    assert pool.pool_failure(exc.value)[1]['复刻状态'] == '需人工处理'
    assert '平台已生成' in pool.pool_failure(exc.value)[1]['执行说明']
    runner.cli.assert_not_called()


def test_multi_segment_delivery_fetches_only_the_verified_combined_story(runner):
    _, _, key, _, state = confirmed_recovery(runner)
    state.update(segments=[{'video_file': 'videos/first.mp4', 'end_s': 20.0},
                           {'video_file': 'videos/second.mp4', 'end_s': 35.2}],
                 final_file='combined/latest/final.mp4', completed_videos=[{'file': 'combined/older/final.mp4'}])
    with pytest.raises(RuntimeError, match='多段结果'):
        runner.collect_swap('offline-job', 'row', None, {}, key, 'ports')
    runner.api.session.get.assert_not_called()
    state['completed_videos'].append({'file': state['final_file']})
    runner.api.session.get.return_value = media_response(b'combined-story')
    _, out, story_end, *_ = runner.collect_swap('offline-job', 'row', None, {}, key, 'ports')
    assert '/files/combined/latest/final.mp4?download=1' in runner.api.session.get.call_args.args[0]
    assert out.read_bytes() == b'combined-story' and story_end == 35.2


def test_missing_ticket_cannot_fetch_shared_segment_or_reupload_after_cache_loss(runner):
    video, paths, key, cp, _ = confirmed_recovery(runner)
    runner.save_job(key, {})
    with pytest.raises(pool.MultiPersonUnsupported):
        runner.swap({'path': video}, 'row', paths)
    runner.cli.assert_not_called()
    with pytest.raises(pool.MultiPersonUnsupported):
        runner.collect_swap('offline-job', 'different-row', None, {}, key, 'ports')
    runner.api.session.get.assert_not_called()


def test_cached_generation_uses_local_receipt_even_when_shared_job_has_advanced(runner):
    _, _, key, cp, state = confirmed_recovery(runner)
    _, out, *_ = runner.collect_swap('offline-job', 'row', None, {}, key, 'ports')
    runner.save_result('row', key, 'ports', 'offline-job', [out])
    state['queue_ticket'] = 'next-run'
    assert runner.load_result('row', key, 'ports')['generation']['queue_ticket'] == 'ticket'
    cp.put('video_swaps', 'offline-job', {'stage': 'confirmed', 'receipt': {'id': 'offline-job', 'queue_ticket': 'wrong'}})
    with pytest.raises(pool.MultiPersonUnsupported):
        runner.load_result('row', key, 'ports')


def test_generation_for_another_record_cannot_upload_or_write(runner):
    _, _, key, _, _ = confirmed_recovery(runner)
    _, out, *_ = runner.collect_swap('offline-job', 'row', None, {}, key, 'ports')
    runner.attach, runner.put = Mock(), Mock()
    with pytest.raises(pool.MultiPersonUnsupported):
        runner.deliver_swap('another-record', [out], ['wrong.mp4'], '完成')
    runner.attach.assert_not_called()
    runner.put.assert_not_called()


def test_turkish_uses_default_cta_via_same_account_read_only_fallback(runner):
    runner.auth_mode = 'browser'
    runner.api.request.return_value = [{'id': 'builtin_cta_cta', 'size_bytes': 4, 'language': None}]
    device = Mock()
    def fetch(api, collection, asset_id, path, *, size):
        assert (collection, asset_id, size) == ('assembly-assets', 'builtin_cta_cta', 4)
        if api is runner.api:
            raise pool.ReplicaError('read_failed', 'browser transport cannot download asset')
        path.parent.mkdir()
        path.write_bytes(b'cta!')
    with patch.object(pool, '_fetch_asset', side_effect=fetch) as download, \
         patch.object(pool.ReplicaAPI, 'configured', return_value=device) as configured:
        path, language = runner.cta_for(pool.LANG['土耳其语'])
    configured.assert_called_once_with(auth_mode='device', expected_account='offline')
    device.authenticate.assert_called_once_with()
    assert download.call_count == 2 and path.read_bytes() == b'cta!' and language == 'en'


def test_translation_resume_after_cta_failure_reuses_one_generation(runner):
    row = {'record_id': 'row', 'fields': {'需求名称': '翻译测试'}}
    path = runner.dir / 'translation-resume/row.json'
    progress = {'job_id': 'original-job', 'language': 'de'}
    story = runner.dir / 'story.mp4'
    story.write_bytes(b'existing translation')
    final = runner.dir / 'final.mp4'
    final.write_bytes(b'story plus CTA')
    runner.translate = Mock(return_value=story)
    runner.put = Mock()
    runner.cta_for = Mock(side_effect=pool.ReplicaError('read_failed', 'temporary outage'))
    runner.assemble = Mock(return_value=final)
    runner.deliver_swap = Mock()
    with patch.object(pool.time, 'sleep') as pause:
        with pytest.raises(pool.ReplicaError, match='片尾下载失败'):
            runner.finish_pool_translation(row, 'de', path, progress)
        assert [call.args[0] for call in pause.call_args_list] == [5, 15, 30]
    assert runner.cta_for.call_count == 4
    runner.assemble.assert_not_called()
    runner.deliver_swap.assert_not_called()
    runner.cta_for.side_effect = None
    runner.cta_for.return_value = (runner.dir / 'cta.mp4', 'de')
    runner.finish_pool_translation(row, 'de', path, json.loads(path.read_text()))
    runner.finish_pool_translation(row, 'de', path, json.loads(path.read_text()))
    runner.translate.assert_called_once_with('original-job', 'de')
    runner.assemble.assert_called_once_with(story, runner.dir / 'cta.mp4', 'row')
    assert runner.deliver_swap.call_count == 2


def test_ordinary_translation_reentry_checks_current_language_first(runner):
    f = {'需求名称': '翻译', '需求类型': '替换语言', '需求状态': '已验收',
         '复刻状态': '继续执行', '目标语言': ['德语'],
         '原视频': [{'name': 'source.mp4', 'size': 4, 'file_token': 'source'}]}
    row = {'record_id': 'row', 'fields': f}
    path = runner.dir / 'translation-resume/row.json'
    pool.save_private(path, {'record_id': 'row', 'account_id': 'offline', 'job_id': 'original-job',
                             'signature': pool.input_signature(row), 'language': 'de'})
    runner.finish_pool_translation = Mock()
    runner.duplicate = Mock()
    runner._run_row(row)
    runner.finish_pool_translation.assert_called_once()
    f['目标语言'] = ['法语']
    with pytest.raises(pool.MultiPersonUnsupported, match='与原翻译任务回执不匹配'):
        runner._run_row(row)
    runner.duplicate.assert_not_called()
    runner.cli.assert_not_called()


def test_pool_scan_batches_same_video_languages_then_resumes_each_row(runner, tmp_path):
    from copy import deepcopy

    rows = []
    sources = {}
    for index, (language, content) in enumerate((('日语', b'same video'),
                                                ('德语', b'same video'),
                                                ('法语', b'different video'))):
        rid = f'recBatch{index}'
        path = tmp_path / f'{rid}.mp4'
        path.write_bytes(content)
        sources[rid] = path
        rows.append({'record_id': rid, 'fields': {
            '需求名称': rid, '需求类型': '替换语言', '需求状态': '已验收', '复刻状态': '未启动',
            '目标语言（单选）': language,
            '原视频': [{'file_token': rid, 'name': 'same-name.mp4', 'size': len(content)}],
        }})
    remote = deepcopy(rows)
    download = Mock(side_effect=lambda att, path: sources[att['file_token']])
    runner.download = download
    runner.ensure_job = Mock(return_value='shared-job')
    runner.translation_job = Mock(return_value={'translation': {'source_language': 'en'}})
    runner.notify = Mock()

    def fe(method, route, **kwargs):
        if method == 'PUT':
            rid = route.rsplit('/', 1)[1]
            next(item for item in remote if item['record_id'] == rid)['fields'].update(kwargs['json']['fields'])
        else:
            assert method == 'POST' and route.endswith('/records/search')
            return {'items': deepcopy(remote)}
    runner.fe = fe
    with patch.object(pool, 'translate_many', return_value={'results': [{'ok': True, 'code': 'accepted'}]}) as submit:
        handled = pool.submit_translation_groups(runner, rows)
    assert handled == {'recBatch0', 'recBatch1'}
    assert [row['fields']['复刻状态'] for row in remote] == ['翻译中', '翻译中', '未启动']
    runner.ensure_job.assert_called_once()
    submit.assert_called_once()
    assert submit.call_args.args[1:4] == (['shared-job'], runner.ck, ['ja', 'de'])
    assert submit.call_args.kwargs['trim'] == {'remove_cta': True, 'remove_gameplay': False}

    for row, language in zip(remote[:2], ['ja', 'de']):
        assert row['record_id'] in handled
        runner.finish_pool_translation = Mock()
        runner._run_row(row)
        args = runner.finish_pool_translation.call_args
        assert args.args[:2] == (row, language)
        assert args.args[3]['job_id'] == 'shared-job'
        assert args.kwargs == {'resume_only': True}
    with patch.object(pool, 'translate_many') as replay:
        assert pool.submit_translation_groups(runner, remote) == set()
        sources['recBatch2'].write_bytes(b'same video')
        assert pool.submit_translation_groups(runner, remote) == {'recBatch2'}
    replay.assert_not_called()


@pytest.mark.parametrize('previously_delivered', [True, False])
def test_editing_original_translation_row_keeps_assets_and_only_pays_for_new_language(runner, tmp_path,
                                                                                   previously_delivered):
    from copy import deepcopy

    rid, job = 'recAddLanguage', 'old-job'
    source = tmp_path / 'source.mp4'
    source.write_bytes(b'original video')
    old = {'file_token': 'tok-ja', 'name': 'original-ja.mp4', 'size': 12}
    fields = {'需求名称': '换语言验收', '需求类型': '替换语言', '需求状态': '已验收',
              '复刻状态': '已完成' if previously_delivered else '翻译中',
              '目标语言（单选）': '日语',
              '原视频': [{'file_token': 'source', 'name': source.name, 'size': source.stat().st_size}],
              '复刻结果': [old] if previously_delivered else []}
    row = {'record_id': rid, 'fields': fields}
    legacy_path = runner.dir / 'translation-resume' / (rid + '.json')
    progress = {'account_id': 'offline', 'record_id': rid, 'job_id': job, 'language': 'ja',
                'signature': pool.input_signature(row)}
    if previously_delivered:
        progress['final'] = {'sha256': 'old-final-hash'}
        pool.save_private(runner.dir / 'deliveries' / rid / 'historic.json', {
            'phase': 'complete', 'identity': [{**old, 'sha256': 'old-final-hash'}],
            'attachments': [{'file_token': old['file_token']}]})
    pool.save_private(legacy_path, progress)
    runner.ck.put('uploads', 'source', {'ids': [job], 'stage': 'uploaded',
                                       'identity': {'sha256': sha256_file(source)}})
    trim = {'remove_cta': True, 'remove_gameplay': False}
    options = {'languages': ['ja'], 'parts': ['text', 'voice'], 'input': 'original', 'trim': trim,
               'source_language': 'en'}
    runner.ck.put('translations', job, {'attempts': [{'stage': 'accepted', 'revision': 8, 'options': options,
        'receipt': {'id': job, 'revision': 9, 'last_action': 'translate'}}]})
    language_state = {'ja': 'running'}
    def job_state(_):
        return {'id': job, 'source_file': source.name, 'revision': 11,
                'status': 'translating' if 'running' in language_state.values() else 'completed',
                'translation': {'source_language': 'en', 'languages': {
                    lang: {'status': status, 'input': 'original', 'parts': ['text', 'voice'], 'trim_removed': [],
                           'video_file': f'{lang}/video.mp4'} for lang, status in language_state.items()}}}
    runner.api.job.side_effect = job_state
    runner.api.translation_settings.return_value = {'available': True, 'text_available': True}
    def submit(current, options):
        assert current['id'] == job and options['languages'] == ['de']
        language_state['de'] = 'running'
        return {'id': job, 'revision': 11, 'last_action': 'translate'}
    runner.api.translate.side_effect = submit
    runner.download = Mock(return_value=source)
    uploads = {old['file_token']: old}
    writebacks, unconfirmed_writes = [], []
    def fe(method, route, **kwargs):
        if method == 'POST' and route.endswith('/records/search'):
            return {'items': [deepcopy(row)]}
        assert method == 'PUT'
        patch_fields = deepcopy(kwargs['json']['fields'])
        if '复刻结果' in patch_fields:
            patch_fields['复刻结果'] = [uploads[a['file_token']] for a in patch_fields['复刻结果']]
            if previously_delivered and not unconfirmed_writes:
                unconfirmed_writes.append(patch_fields)
                raise TimeoutError('simulated missing write receipt')
            writebacks.append(deepcopy(patch_fields['复刻结果']))
        fields.update(patch_fields)
    runner.fe = fe
    def assemble(story, cta, tag):
        out = tmp_path / (tag + '.mp4')
        out.write_bytes(story.read_bytes() + b'-cta')
        return out
    def attach(file, name):
        lang = file.read_bytes().decode().split('-')[0]
        token = f'new-{lang}'
        uploads[token] = {'file_token': token, 'name': name, 'size': file.stat().st_size}
        return [{'file_token': token}]
    for lang in ('ja', 'de'):
        (tmp_path / (lang + '.mp4')).write_text(lang)
    runner.download_pool_translation = Mock(side_effect=lambda _, lang: tmp_path / (lang + '.mp4'))
    runner.cta_for = Mock(side_effect=lambda lang: (source, lang))
    runner.assemble = Mock(side_effect=assemble)
    runner.attach = Mock(side_effect=attach)
    fields['目标语言'] = ['日语', '德语']
    scan = lambda: pool.run_language_append(runner, deepcopy(row), legacy_path, lambda _: None)
    assert scan()
    runner.api.translate.assert_not_called()
    assert not writebacks
    language_state['ja'] = 'completed'
    if not previously_delivered:
        assert scan() and len(writebacks) == 1
        runner.api.translate.assert_not_called()
        old = writebacks[0][0]
    assert scan()
    runner.api.translate.assert_called_once()
    assert scan() and fields['复刻结果'] == [old]
    runner.ck = pool.Checkpoint(runner.ck.path, 'offline')
    language_state['de'] = 'completed'
    assert scan()
    if previously_delivered:
        assert fields['复刻结果'] == [old]
        assert scan()
        assert runner.attach.call_count == 1 and len(unconfirmed_writes) == 1
        fields.update(unconfirmed_writes[0])
    assert scan() and scan()
    assert fields['复刻状态'] == '已完成'
    assert fields['复刻结果'][0] == old
    assert fields['复刻结果'][1]['file_token'] == 'new-de'
    assert len(writebacks) == (0 if previously_delivered else 2)
    assert [call.args[1] for call in runner.download_pool_translation.call_args_list] == (
        ['de'] if previously_delivered else ['ja', 'de'])
    fields['目标语言'].append('法语')
    fields['原视频'][0]['file_token'] = 'changed-source'
    assert scan()
    runner.api.translate.assert_called_once()


@pytest.mark.parametrize('cached', [True, False])
@pytest.mark.parametrize('unsafe', [None, 'unknown', 'ticket-mismatch'])
def test_failed_shared_swap_replaces_upload_once_without_overwriting_receipts(runner, cached, unsafe):
    video, portraits, key = setup_swap(runner)
    failed = {'status': 'error', 'queue_ticket': 'previous-ticket', 'last_action': 'videos',
              'step_states': {'analysis': 'done'}, 'dashboard': {'running': False}}
    ready = runner.api.job.return_value
    ready['step_states'] = {'analysis': 'done'}
    runner.api.job.side_effect = lambda job: failed if job == 'offline-job' else ready
    if not cached:
        (runner.dir / 'jobs' / f'{key}.json').unlink()
    old_upload = pool.Checkpoint(runner.dir / 'ck' / f'{key}.json', 'offline')
    original_path = str(video.resolve())
    old_upload.put('uploads', hashlib.sha256(original_path.encode()).hexdigest(), {
        'stage': 'uploaded', 'ids': ['offline-job'], 'request_id': 'old-upload',
        'identity': {'path': original_path, 'name': video.name, 'bytes': video.stat().st_size,
                     'sha256': pool.sha256_file(video), 'variants': 1, 'character': '', 'auto_analyze': True}
    })
    old_bytes = old_upload.path.read_bytes()
    old_row = pool.Checkpoint(runner.dir / 'ck/previous-row.json', 'offline')
    old_row.put('video_swaps', 'offline-job', {
        'stage': 'unknown' if unsafe == 'unknown' else 'confirmed',
        'receipt': {'id': 'offline-job', 'queue_ticket': 'different' if unsafe == 'ticket-mismatch' else 'previous-ticket'}})
    previous_bytes = old_row.path.read_bytes()

    def cli(*args, checkpoint=None, **kwargs):
        if args[0] == 'upload':
            job = 'offline-job' if checkpoint == old_upload.path else 'replacement-job'
            return {'results': [{'ids': [job]}]}
        return {'characters': ready['cast_members']}

    runner.cli.side_effect = cli
    runner.collect_swap = Mock(return_value='new-result')
    with patch.object(pool, 'detect_gender', side_effect=['female', 'male']):
        if unsafe:
            with pytest.raises(RuntimeError, match='shared_swap_failure'):
                runner.swap({'path': video}, 'new-row', portraits)
        else:
            assert runner.swap({'path': video}, 'new-row', portraits) == 'new-result'
    upload_paths = [c.kwargs['checkpoint'].name for c in runner.cli.call_args_list if c.args[0] == 'upload']
    expected = [] if cached else [f'{key}.json']
    if not unsafe:
        expected.append(f'{key}-after-offline-job.json')
    assert upload_paths == expected
    assert len([c for c in runner.cli.call_args_list if c.args[0] == 'swap']) == int(not unsafe)
    if not unsafe:
        assert runner.job_state(key)['job_id'] == 'replacement-job'
    assert old_row.path.read_bytes() == previous_bytes
    assert old_upload.path.read_bytes() == old_bytes


def test_preflight_upscales_local_copy_and_keeps_dispatch_order(runner):
    video, paths, _ = setup_swap(runner)
    Image.new('RGBA', (170, 530), (150, 20, 30, 80)).save(paths[0])
    original = [p.read_bytes() for p in paths]
    runner.collect_swap = Mock(return_value='done')
    runner.put = Mock()
    runner.active_record = 'row'
    runner.check_claim = Mock()
    with patch.object(pool, 'detect_gender', side_effect=['female', 'male']):
        runner.swap({'path': video}, 'row', paths)
    calls = [call.args for call in runner.cli.call_args_list if call.args[0] == 'portrait']
    assert [call[4] for call in calls] == ['C1', 'C2']
    first = Path(calls[0][2])
    with Image.open(first) as image:
        assert image.size == (320, 998)
        assert image.getpixel((100, 100))[3] == 80
    assert first != paths[0] and Path(calls[1][2]) == paths[1]
    assert original == [p.read_bytes() for p in paths]
    assert runner.preflight_portraits(paths)[0] == [first, paths[1]]
    note = runner.put.call_args.args[2]['执行说明']
    assert '第1张参考图「a.png」' in note and '170 × 530 → 320 × 998' in note


@pytest.mark.parametrize('invalid', ['broken', 'wrong_extension'])
def test_later_invalid_reference_prevents_earlier_portrait_upload(runner, invalid):
    video, paths, _ = setup_swap(runner)
    Image.new('RGB', (170, 530)).save(paths[0])
    if invalid == 'broken':
        paths[1].write_bytes(b'bad image')
    else:
        Image.new('RGB', (400, 600)).save(paths[1], format='JPEG')
    with pytest.raises(pool.MultiPersonUnsupported, match='第2张参考图'):
        runner.swap({'path': video}, 'row', paths)
    assert not any(call.args[0] in {'portrait', 'swap'} for call in runner.cli.call_args_list)


def test_resume_uses_the_same_resized_upload_bytes(runner):
    video, paths, _, checkpoint, state = confirmed_recovery(runner)
    Image.new('RGB', (170, 530)).save(paths[0])
    scaled = runner.preflight_portraits(paths)[0][0]
    first = checkpoint.get('portraits', 'offline-job:C1')
    first['identity'].update(bytes=scaled.stat().st_size, sha256=hashlib.sha256(scaled.read_bytes()).hexdigest())
    checkpoint.put('portraits', 'offline-job:C1', first)
    with patch.object(pool, 'detect_gender', side_effect=['female', 'male']):
        runner.swap({'path': video}, 'row', paths)
    assert [call.args[0] for call in runner.cli.call_args_list] == ['characters', 'status']
    assert '320 × 998' in runner.swap_audit['portrait_resizes'][0]


def test_preflight_supports_small_landscape_jpeg(runner):
    path = runner.dir / 'small.jpg'
    Image.new('RGB', (530, 170), 'blue').save(path)
    prepared, notes = runner.preflight_portraits([path])
    with Image.open(prepared[0]) as image:
        assert image.format == 'PNG' and image.size == (998, 320)
    assert '530 × 170 → 998 × 320' in notes[0]


@pytest.mark.parametrize('mode', ['original', 'dialogue_only', 'needs_audio_review'])
def test_new_swap_upload_automatically_checks_audio(runner, monkeypatch, mode):
    source = runner.dir / 'source.mp4'
    source.write_bytes(b'original video')
    source_sha = pool.sha256_file(source)
    entry = runner.dir / 'audio-cache' / source_sha / 'verified-policy'
    entry.mkdir(parents=True)
    prepared = entry / 'swap_input.mp4'
    prepared.write_bytes(source.read_bytes() if mode == 'original' else b'verified speech track video')
    monkeypatch.setitem(pool.ENV, 'REPLICA_POOL_AUDIO_PYTHON', '/isolated/bin/python')
    monkeypatch.setitem(pool.ENV, 'REPLICA_POOL_AUDIO_WHISPER', '/weights/whisper')
    monkeypatch.setitem(pool.ENV, 'REPLICA_POOL_AUDIO_DEMUCS', '/weights/demucs')
    receipt = {'status': 'ready', 'directory': str(entry), 'source_sha256': source_sha,
               'prepared_sha256': pool.sha256_file(prepared), 'validation': {'audio_preflight': mode}}
    returncode = 0
    if mode == 'needs_audio_review':
        returncode = 2
        receipt = {'status': mode, 'code': 'unexpected_vocals', 'message': '疑似歌词', 'windows_seconds': [[3, 4]]}
    work = Mock(return_value=subprocess.CompletedProcess([], returncode, json.dumps(receipt), ''))
    monkeypatch.setattr(pool.subprocess, 'run', work)
    checkpoint = runner.dir / 'source-upload.json'
    runner.cli.return_value = {'results': [{'ids': ['job-1']}]}
    if mode == 'needs_audio_review':
        runner.run_row = lambda row: runner.upload_swap_source(source, checkpoint)
        runner.put = Mock()
        assert pool.execute_row(runner, {'record_id': 'rec-audio', 'fields': {}}) == 'manual'
        assert runner.put.call_args.args[-1]['复刻状态'] == '需人工处理'
        assert '3–4 秒' in runner.put.call_args.args[-1]['执行说明']
        runner.cli.assert_not_called()
    else:
        assert runner.upload_swap_source(source, checkpoint) == 'job-1'
        want = prepared if mode == 'dialogue_only' else source
        runner.cli.assert_called_once_with('upload', str(want), '--yes', checkpoint=checkpoint)
    assert '--auto' in work.call_args.args[0]
    assert source.read_bytes() == b'original video'


def test_existing_upload_intent_reuses_exact_audio_input_after_policy_change(runner, monkeypatch):
    source = runner.dir / 'source.mp4'
    source.write_bytes(b'original video')
    prepared = runner.dir / 'audio-cache' / pool.sha256_file(source) / 'earlier-policy' / 'swap_input.mp4'
    prepared.parent.mkdir(parents=True)
    prepared.write_bytes(b'previously uploaded processed video')
    checkpoint = runner.dir / 'source-upload.json'
    pool.Checkpoint(checkpoint, 'offline').put('uploads', 'existing', {
        'stage': 'upload_unknown', 'identity': {'path': str(prepared), 'sha256': pool.sha256_file(prepared)}
    })
    runner.prepare_swap_audio = Mock()
    runner.cli.return_value = {'results': [{'ids': ['job-1']}]}
    monkeypatch.setitem(pool.ENV, 'REPLICA_POOL_AUDIO_PYTHON', '/new/audio/python')
    assert runner.upload_swap_source(source, checkpoint) == 'job-1'
    runner.prepare_swap_audio.assert_not_called()
    runner.cli.assert_called_once_with('upload', str(prepared), '--yes', checkpoint=checkpoint)


def test_bgm_off_uses_a_separate_original_upload_after_prior_audio_preparation(runner, monkeypatch):
    monkeypatch.setitem(pool.ENV, 'REPLICA_POOL_DISABLE_BGM', '1')
    monkeypatch.setitem(pool.ENV, 'REPLICA_POOL_AUDIO_PYTHON', 'configured')
    video, portraits, key = setup_swap(runner)
    legacy = pool.Checkpoint(runner.dir / 'ck' / f'{key}.json', runner.auth['account_id'])
    legacy.put('uploads', 'legacy', {'stage': 'uploaded',
               'identity': {'path': str(runner.dir / 'audio-cache' / 'old-input.mp4')}})
    runner.upload_swap_source = Mock(side_effect=RuntimeError('stop before upload'))
    with pytest.raises(RuntimeError, match='stop before upload'):
        runner.swap({'path': video}, 'new-row', portraits)
    runner.upload_swap_source.assert_called_once_with(video, runner.dir / 'ck' / f'{key}-original-audio.json')
    legacy.put('uploads', 'legacy', {'stage': 'upload_unknown',
               'identity': {'path': str(runner.dir / 'audio-cache' / 'old-input.mp4')}})
    runner.upload_swap_source.reset_mock()
    with pytest.raises(pool.MultiPersonUnsupported, match='历史去配乐上传回执未知'):
        runner.swap({'path': video}, 'new-row', portraits)
    runner.upload_swap_source.assert_not_called()


def test_swap_status_stays_running_during_retrying_and_detects_happywan_fallback():
    from ua_workflows.replica_swap import swap_fallback_info, swap_model_note, swap_status

    retrying = {
        'status': 'error', 'retrying': True,
        'dashboard': {'running': False, 'has_error': True},
        'segments': [{'index': 1, 'start_s': 0, 'end_s': 10, 'video_file': None}],
    }
    assert swap_status(retrying)[0] == 'running'
    switching = {
        'status': 'generating', 'retrying': False,
        'dashboard': {'running': True, 'has_error': True},
        'segments': [{'index': 1, 'start_s': 0, 'end_s': 10, 'video_file': None}],
    }
    assert swap_status(switching)[0] == 'running'
    terminal = {
        'status': 'error', 'retrying': False,
        'dashboard': {'running': False, 'has_error': True},
        'segments': [{'index': 1, 'start_s': 0, 'end_s': 10, 'video_file': None}],
    }
    assert swap_status(terminal)[0] == 'error'

    completed_happywan = {
        'status': 'prompts_review', 'retrying': False,
        'video_model': 'seedance25_apiverse',
        'dashboard': {'running': False, 'has_error': False},
        'segments': [{'index': 1, 'start_s': 0, 'end_s': 10, 'video_file': 'swap/hw.mp4',
                      'video_model': 'happywan_apiverse',
                      'task': {'model': 'happywan_apiverse', 'provider': 'apiverse_happywan'}}],
    }
    assert swap_status(completed_happywan)[0] == 'ready'
    info = swap_fallback_info(completed_happywan)
    assert info['happywan'] is True
    assert info['happywan_segments'] == [1]
    assert 'happywan' in swap_model_note(completed_happywan)

    shared_newer_sd = {
        'status': 'completed', 'video_model': 'seedance25_apiverse',
        'final_file': 'swap/new-sd.mp4',
        'completed_videos': [
            {'file': 'swap/old-hw.mp4', 'model': 'happywan_apiverse'},
            {'file': 'swap/new-sd.mp4', 'model': 'seedance25_apiverse'},
        ],
        'segments': [{'index': 1, 'start_s': 0, 'end_s': 10, 'video_file': 'swap/new-sd.mp4',
                      'video_model': 'seedance25_apiverse',
                      'task': {'model': 'seedance25_apiverse', 'provider': 'apiverse_direct'}}],
    }
    assert swap_fallback_info(shared_newer_sd)['happywan'] is False
    assert swap_model_note(shared_newer_sd) == ''


def test_wait_swap_and_verified_segment_handle_happywan_fallback_and_retrying(runner):
    video, paths, key, checkpoint, state = confirmed_recovery(runner)
    retrying_state = {**state, 'status': 'generating', 'retrying': True,
                      'dashboard': {'running': True, 'has_error': True}}
    runner.api.job.return_value = retrying_state
    runner.cli.side_effect = pool.CommandFailure(
        ('status', 'offline-job', '--wait-for', 'swap'), {'state': 'waiting'}, 'diag.json')
    with pytest.raises(pool.ReplicaError) as exc:
        runner.wait_swap('offline-job', 'row')
    assert exc.value.code == 'read_failed'
    with pytest.raises(RuntimeError, match='原生成尚未完成'):
        runner.verified_segment('offline-job', 'row', '核对', state=retrying_state)

    ready_happywan = {
        **state, 'status': 'prompts_review', 'retrying': False,
        'dashboard': {'running': False, 'has_error': False},
        'segments': [{'index': 1, 'start_s': 0, 'end_s': 5, 'video_file': 'swap/hw.mp4',
                      'video_model': 'happywan_apiverse',
                      'task': {'model': 'happywan_apiverse', 'provider': 'apiverse_happywan'}}],
    }
    runner.api.job.return_value = ready_happywan
    runner.wait_swap('offline-job', 'row')
    assert runner.swap_audit['happywan_fallback'] is True
    assert 'happywan_apiverse' in runner.swap_audit['swap_models']


def test_selective_swap_waits_through_retrying_and_records_happywan_fallback(runner, tmp_path):
    source = tmp_path / 'source.mp4'
    source.write_bytes(b'source')
    portrait = tmp_path / 'C3.png'
    portrait.write_bytes(b'portrait')
    output = tmp_path / 'ready.mp4'
    output.write_bytes(b'result')
    checkpoint = pool.Checkpoint(tmp_path / 'selected.json', 'offline')
    upload_checkpoint = pool.Checkpoint(tmp_path / 'source.json', 'offline')
    analyzed = {'id': 'task', 'status': 'analysis_review', 'step_states': {'analysis': 'done'},
                'cast_members': members('female', 'male', 'male'),
                'segments': [{'index': 1, 'start_s': 0, 'end_s': 10, 'character_ids': ['C3']}]}
    retrying = {'id': 'task', 'status': 'error', 'retrying': True, 'queue_ticket': 'same-ticket',
                'dashboard': {'running': False, 'has_error': True},
                'step_states': {'analysis': 'done'},
                'cast_members': [
                    {'source_id': 'C1', 'keep_original': True},
                    {'source_id': 'C2', 'keep_original': True},
                    {'source_id': 'C3', 'keep_original': False, 'portrait_file': 'characters/c3.png'},
                ],
                'segments': [{'index': 1, 'start_s': 0, 'end_s': 10, 'character_ids': ['C3'], 'video_file': None}]}
    done_hw = {**retrying, 'status': 'completed', 'retrying': False,
               'dashboard': {'running': False, 'has_error': False},
               'segments': [{'index': 1, 'start_s': 0, 'end_s': 10, 'character_ids': ['C3'],
                             'video_file': 'swap/hw.mp4', 'video_model': 'happywan_apiverse',
                             'task': {'model': 'happywan_apiverse', 'provider': 'apiverse_happywan'}}]}
    runner.api.job.side_effect = [analyzed, retrying, done_hw, done_hw]

    def portrait_upload(api, job_id, path, ck, *, source_id, replace):
        ck.put('portraits', 'task:C3', {'stage': 'portrait_uploaded', 'portrait_file': 'characters/c3.png',
                                        'identity': {'sha256': sha256_file(path)}})

    def submit(api, job_id, auth, ck, *, replace_source_ids):
        ck.put('video_swaps', 'task', {'stage': 'confirmed', 'receipt': {'id': 'task', 'queue_ticket': 'same-ticket'},
                                       'replace_source_ids': ['C3'], 'keep_source_ids': ['C1', 'C2'],
                                       'portraits': {'C3': 'characters/c3.png'}})
        return {'ok': True}

    with patch.object(selective, 'upload_many', return_value={'results': [{'ok': True, 'ids': ['task']}]}), \
         patch.object(selective, 'select_swap_roles'), \
         patch.object(selective, 'replace_portrait', side_effect=portrait_upload), \
         patch.object(selective, 'swap_video', side_effect=submit), \
         patch.object(selective, 'download_segments', return_value=[output]), \
         patch.object(selective.time, 'sleep'):
        result = selective.run_selective_swap(
            runner.api, runner.auth, checkpoint, upload_checkpoint,
            selected=['C3'], source=source, references=[portrait],
            prepare_audio=lambda src, digest: src,
            review=lambda job, roles, refs: {'C3': refs[0]},
            prepare_references=lambda job, mapping: mapping,
            deliver_media=Mock(return_value=(output, False)),
            check_claim=Mock(), languages=[],
        )
    assert result['happywan_fallback'] is True
    assert result['swap_models'] == ['happywan_apiverse']


def test_manual_bgm_retry_is_paused_by_default(runner, tmp_path):
    from scripts import replica_pool_bgm_retry as recovery

    assert recovery.PAUSED is True
    with pytest.raises(RuntimeError, match='已暂停'):
        recovery.run(runner, 'recRow1234', tmp_path / 'audio')
    runner.api.job.assert_not_called()
    with patch.object(recovery.sys, 'argv', ['replica_pool_bgm_retry.py', 'recRow1234', str(tmp_path / 'audio')]):
        with pytest.raises(SystemExit) as exited:
            recovery.main()
    assert '已暂停' in str(exited.value)


def test_happywan_fallback_delivers_completed_with_note_in_ordinary_and_selective_swap(runner, tmp_path):
    source = tmp_path / 'src.mp4'
    source.write_bytes(b'source-video')
    portrait = tmp_path / 'p.png'
    Image.new('RGB', (400, 400), 'red').save(portrait)
    out = tmp_path / 'final.mp4'
    out.write_bytes(b'finished-video')

    # Ordinary swap: _run_row marks 完成 + happywan note
    row = {'record_id': 'recOrdinary1', 'fields': {
        '需求名称': '普通换人测试', '需求类型': '替换人物', '需求状态': '已验收', '复刻状态': '未启动',
        '原视频': [{'file_token': 'tok-v', 'name': 'src.mp4', 'size': source.stat().st_size}],
        '人物参考图': [{'file_token': 'tok-p', 'name': 'p.png', 'size': portrait.stat().st_size}],
    }}
    runner.download = Mock(side_effect=lambda att, dest: source if att['file_token'] == 'tok-v' else portrait)
    runner.duplicate = Mock(return_value=None)
    runner.put = Mock()
    runner.deliver_swap = Mock()
    def fake_swap(*args, **kwargs):
        runner.swap_audit['happywan_fallback'] = True
        return 'job-hw-1234', out, 8.0, 'en', ([('en', out)], ['en（片段+原视频片尾）'])
    runner.swap = Mock(side_effect=fake_swap)
    runner.run_row(row)
    assert '已自动切换 happywan 生成' in runner.deliver_swap.call_args.args[3]

    # Selective swap: run_selected_row marks 完成 + happywan note + saved_generation
    runner.selective = True
    runner.deliver_swap.reset_mock()
    sel_row = {'record_id': 'recSelect01', 'fields': {
        '需求名称': '指定换人测试', '需求类型': '替换人物', '需求状态': '已验收', '复刻状态': '继续执行',
        '原视频': [{'file_token': 'tok-v', 'name': 'src.mp4', 'size': source.stat().st_size}],
        '人物参考图': [{'file_token': 'tok-p', 'name': 'p.png', 'size': portrait.stat().st_size}],
        pool.ROLE_SELECTION_FIELD: ['C1'],
    }}
    browser = Mock()
    browser.authenticate.return_value = {'account_id': 'offline'}
    final_receipt = {
        'job_id': 'job-sel-hw', 'ticket': 'tk-hw', 'segments': [{'index': 1, 'start_s': 0, 'end_s': 8, 'video_file': 'hw.mp4'}],
        'path': str(out), 'sha256': sha256_file(out), 'bgm_restored': False,
        'happywan_fallback': True, 'swap_models': ['happywan_apiverse'],
    }
    with patch.object(pool.ReplicaAPI, 'configured', return_value=browser), \
         patch.object(pool, 'run_selective_swap', return_value=final_receipt), \
         patch.object(pool.subprocess, 'run'):
        runner.run_selected_row(sel_row, sel_row['fields']['原视频'], [], sel_row['fields']['人物参考图'], [])
    assert '已自动切换 happywan 生成' in runner.deliver_swap.call_args.args[3]
    saved_gen = runner.deliver_swap.call_args.kwargs['saved_generation']
    assert saved_gen['happywan_fallback'] is True
    assert saved_gen['swap_models'] == ['happywan_apiverse']


def test_continue_retires_terminal_failed_swap_when_shared_job_replaced(runner):
    video, paths, key = setup_swap(runner)
    runner.save_job(key, {'job_id': 'new-healthy-job', 'swaps': 1, 'retired_job': 'old-failed-job'})
    own = pool.Checkpoint(runner.dir / 'ck' / 'row167.json', 'offline')
    own.put('video_swaps', 'old-failed-job', {
        'stage': 'confirmed', 'portraits': {'C1': 'characters/old.png'},
        'receipt': {'id': 'old-failed-job', 'queue_ticket': 'tk-old'},
    })
    own.put('portrait_roles', 'old-failed-job', ['C1'])
    own.put('portraits', 'old-failed-job:C1', {'stage': 'portrait_uploaded', 'portrait_file': 'characters/old.png'})
    old_failed_state = {
        'id': 'old-failed-job', 'status': 'error', 'last_action': 'videos',
        'queue_ticket': 'tk-old', 'error': 'fal.ai 深度视频接口连接失败：[Errno 110] Connection timed out',
        'segments': [{'index': 1, 'start_s': 0, 'end_s': 8, 'video_file': None}],
    }
    new_healthy_state = {
        'id': 'new-healthy-job', 'status': 'completed', 'last_action': 'videos',
        'step_states': {'analysis': 'done'}, 'cast_members': members('male'),
        'segments': [{'index': 1, 'start_s': 0, 'end_s': 8, 'video_file': 'other-row.mp4'}],
    }

    # Without explicit user Continue, mismatch must still be blocked.
    runner.expected_status = '换人中'
    runner.api.job.side_effect = lambda jid: old_failed_state if jid == 'old-failed-job' else new_healthy_state
    with pytest.raises(pool.MultiPersonUnsupported, match='原生成回执与当前任务不一致'):
        runner.swap({'path': video}, 'row167', paths[:1])
    assert 'old-failed-job' in pool.Checkpoint(own.path, 'offline').data['video_swaps']

    # If old job is still running or already has a video file, Continue must NOT retire it.
    runner.expected_status = '继续执行'
    old_with_video = {**old_failed_state, 'segments': [{'index': 1, 'start_s': 0, 'end_s': 8, 'video_file': 'produced.mp4'}]}
    runner.api.job.side_effect = lambda jid: old_with_video if jid == 'old-failed-job' else new_healthy_state
    with pytest.raises(pool.MultiPersonUnsupported, match='原生成回执与当前任务不一致'):
        runner.swap({'path': video}, 'row167', paths[:1])

    # With explicit Continue and verified terminal error (no video), archive old receipt and run on healthy job.
    runner.api.job.side_effect = lambda jid: old_failed_state if jid == 'old-failed-job' else new_healthy_state
    runner.wait_swap = Mock()
    runner.collect_swap = Mock(return_value='retried-ok')
    cast_row = {'record_id': 'row167', 'fields': {'复刻状态': '继续执行'}}
    with patch.object(pool, 'detect_gender', return_value='male'):
        assert runner.swap({'path': video}, 'row167', paths[:1], cast_row=cast_row) == 'retried-ok'
    saved = pool.Checkpoint(own.path, 'offline').data
    assert 'old-failed-job' not in saved.get('video_swaps', {})
    assert len(saved.get('retired_video_swaps', [])) == 1
    assert saved['retired_video_swaps'][0]['job_id'] == 'old-failed-job'
    assert ('swap', 'new-healthy-job', '--yes', '--force-new') in [c.args for c in runner.cli.call_args_list]


def test_continue_retires_own_terminal_failed_job_and_uploads_replacement(runner):
    video, paths, key = setup_swap(runner)
    runner.save_job(key, {'job_id': 'failed-job-174', 'swaps': 0})
    own = pool.Checkpoint(runner.dir / 'ck' / 'row174.json', 'offline')
    own.put('video_swaps', 'failed-job-174', {
        'stage': 'confirmed', 'portraits': {'C1': 'characters/old.png'},
        'receipt': {'id': 'failed-job-174', 'queue_ticket': 'tk-174'},
    })
    failed_state = {
        'id': 'failed-job-174', 'status': 'error', 'last_action': 'videos',
        'step_states': {'analysis': 'done'}, 'queue_ticket': 'tk-174',
        'error': 'fal.ai 深度视频接口连接失败：[Errno 110] Connection timed out',
        'segments': [{'index': 1, 'start_s': 0, 'end_s': 8, 'video_file': None}],
    }
    fresh_state = {
        'id': 'fresh-job-174', 'status': 'analysis_review', 'last_action': 'analyze',
        'step_states': {'analysis': 'done'}, 'cast_members': members('male'),
        'segments': [{'index': 1, 'start_s': 0, 'end_s': 8, 'video_file': None}],
    }
    runner.expected_status = '继续执行'
    runner.api.job.side_effect = lambda jid: failed_state if jid == 'failed-job-174' else fresh_state
    runner.upload_swap_source = Mock(return_value='fresh-job-174')
    runner.wait_swap = Mock()
    runner.collect_swap = Mock(return_value='fresh-ok')
    cast_row = {'record_id': 'row174', 'fields': {'复刻状态': '继续执行'}}
    with patch.object(pool, 'detect_gender', return_value='male'):
        assert runner.swap({'path': video}, 'row174', paths[:1], cast_row=cast_row) == 'fresh-ok'
    runner.upload_swap_source.assert_called_once()
    assert runner.job_state(key)['job_id'] == 'fresh-job-174'
    assert runner.job_state(key)['retired_job'] == 'failed-job-174'
    assert ('swap', 'fresh-job-174', '--yes') in [c.args for c in runner.cli.call_args_list]


def test_browser_auth_failure_trips_circuit_breaker_without_marking_feishu_manual(runner, tmp_path):
    runner.selective = True
    runner.put = Mock()
    row = {'record_id': 'recSelAuth1', 'fields': {
        '需求名称': '测试｜换脸180', '需求类型': '替换人物', '需求状态': '已验收', '复刻状态': '未启动',
        '原视频': [{'file_token': 'tok-v', 'name': 'v.mp4', 'size': 10}],
        '人物参考图': [{'file_token': 'tok-p', 'name': 'p.png', 'size': 10}],
        pool.ROLE_SELECTION_FIELD: ['C1'],
    }}
    auth_err = pool.ReplicaError('authentication_required', 'Run replica-studio login or configure an authorized HTTP session')
    with patch.object(pool.ReplicaAPI, 'configured', side_effect=auth_err):
        assert pool.execute_row(runner, row) == 'browser_auth_wait'
        assert pool.execute_row(runner, row) == 'browser_auth_wait'
    runner.put.assert_not_called()
    assert runner.notify.call_count == 1  # Throttled: only one owner alert during cooldown
    breaker = json.loads(pool.browser_auth_breaker_path(runner.dir).read_text())
    assert breaker['code'] == 'authentication_required'
    assert breaker['until'] > breaker['at']
