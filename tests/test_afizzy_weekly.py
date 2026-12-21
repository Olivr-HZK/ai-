from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
import zipfile

from PIL import Image
import pytest

from ua_workflows import afizzy_weekly as weekly
from ua_workflows import afizzy_weekly_delivery as delivery
from ua_workflows import afizzy_weekly_review as review
from ua_workflows import social_chat_browser_daily as daily
from ua_workflows.afizzy_table_context import TableContext, schema_digest, select_option_baseline
from ua_workflows.guangdada_direct import ResourceBusy, profile_lock, sha, write
from ua_workflows.guangdada_headless_ui import DAILY_PRESETS, WEEKLY_PRESET, selected_presets
from ua_workflows.social_chat_content_policy import safety_checks_for
from ua_workflows.replica_weekly_table import delivered_source
from ua_workflows.replica_main_table import SOURCE

SCHEDULE = '2026-12-07'
FEISHU = 'oc_test'
WECOM = 'https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=fixture'


def settings(schema=()):
    value = weekly.load_settings(weekly.EXAMPLE)
    return {**value, 'window_policy': 'previous_complete_calendar_week', 'sort_mode': 'newest', 'enabled': True, 'first_execution_date': '2026-11-16', 'preset_filter_sha256': 'f' * 64,
            'approved_baseline_batch': '2026-11-30_2026-12-06',
            'feishu': {'app_token': 'WeeklyFixtureBase', 'table_id': 'tblIsolatedWeekly',
                       'base_url': 'https://test.feishu.cn/base/WeeklyFixtureBase',
                       'schema_sha256': schema_digest(schema)},
            'report_channels': ['feishu', 'wecom'],
            'report_destination_sha256': {channel: sha256(value.encode()).hexdigest()
                                          for channel, value in [('feishu', FEISHU), ('wecom', WECOM)]}}


def fields():
    mandatory = daily.FIELDS + delivery.mixed.EXTRA_FIELDS + [('使用风险', 3)]
    return [{'field_id': f'fldWeekly{index}', 'field_name': name, 'type': kind,
             **({'property': {'options': [{'id': 'opt' + value, 'name': value} for value in ('高', '中', '低')]}}
                if name == '使用风险' else {})} for index, (name, kind) in enumerate(mandatory)]


def collector_fixture(root, scope, target, rows):
    checkpoint, output = weekly.collector_paths(root, target)
    prepared = output / 'weekly_tool' / 'prepared.png'
    prepared.parent.mkdir(parents=True)
    Image.new('RGB', (30, 60), color='orange').save(prepared)
    report = prepared.with_name('下载报告.md')
    report.write_text('固定离线夹具', encoding='utf-8')
    records = []
    for index, (ad_id, estimate, rgb) in enumerate(rows, 1):
        media = checkpoint.parent / 'weekly_tool_files' / (ad_id + '.png')
        media.parent.mkdir(parents=True, exist_ok=True)
        Image.new('RGB', (30, 60), color=rgb).save(media)
        records.append({'adId': ad_id, 'pageNumber': 1, 'cardIndex': index, 'kind': 'image', 'state': 'complete',
                        'firstDiscovered': target, 'dateSource': 'visible_card_date_range',
                        'url': 'https://static.example.invalid/' + ad_id + '.png',
                        'filename': media.name, 'sha256': sha(media), 'bytes': media.stat().st_size,
                        'metadata': {'adId': ad_id, 'fields': {
                            'appName': {'value': 'Fixture Chat'}, 'platform': {'value': 'iOS'},
                            'appId': {'value': '10101'}, 'displayEstimate': {'value': estimate, 'raw': str(estimate)}}}})
    archive = None
    if records:
        archive_path = prepared.with_name('weekly_tool.zip')
        with zipfile.ZipFile(archive_path, 'w') as bundle:
            bundle.write(report, report.name)
            for row in records:
                bundle.write(checkpoint.parent / 'weekly_tool_files' / row['filename'], row['filename'])
        archive = {'path': str(archive_path), 'bytes': archive_path.stat().st_size, 'sha256': sha(archive_path)}
    write(checkpoint, {'date': target, 'preset': WEEKLY_PRESET, 'sample_limit': None,
                       'stop_reason': 'last-page', 'rows': records, 'archive': archive,
                       'phase': 'complete' if records else 'no-media',
                       'prepared_image_sha256': sha(prepared),
                       'prepared_proof': {'preset': WEEKLY_PRESET['preset'], 'category': WEEKLY_PRESET['category'],
                                          'date_start': target, 'date_end': target, 'newestFirst': True,
                                          'filter_sha256': scope['preset_filter_sha256'], 'verified_empty': not records}})
    write(output / 'summary.json', {'date': target, 'scope': ['weekly_tool'], 'full_day_complete': True,
                                    'collection_complete': True, 'complete': True})
    return records


def observation(row, scope, template_key, *, same_as=None, compared=()):
    hashes = [src['sha256'] for src in row['sources']]
    safety_policy = scope['policy']['content_safety']
    safety_keys = safety_checks_for(safety_policy)
    return {'id': row['id'], 'decision': 'keep', 'visually_inspected': True, 'reason': '固定离线审核格式夹具',
            'source_sha256s': hashes, 'viewed_original_sha256s': hashes, 'safety_source_sha256s': hashes,
            'style_tagging_version': scope['policy']['style']['version'], 'style_tags': ['日式漫画'], 'style_reason': '固定格式证据',
            'review_policy': scope['policy']['content']['version'], 'content_safety_policy_version': safety_policy['version'],
            'content_safety_evidence': dict.fromkeys(safety_keys, '固定格式证据'),
            'checks': {**dict.fromkeys(safety_keys, 'absent'), 'warm_wholesome': 'yes', 'meme_format': 'no_match',
                       'real_person_presence': 'absent', 'primary_subject': 'male',
                       'male_character_display': 'yes', 'female_oriented_appeal': 'yes'},
            'language_tags': ['日语'], 'language_reason': '固定格式证据',
            'template': {'key': template_key, 'evidence': '固定格式证据',
                         'compared_ids': list(compared), 'same_as': same_as, 'uncertain': False}}


class Remote:
    def __init__(self, table, schema):
        self.table, self.schema = table, schema
        self.rows, self.files, self.posts = {}, {}, []
        self.sessions = 0
        self.unknown_message = False
        self.unknown_record = False
        self.record_created_on_timeout = False

    def connect(self):
        self.sessions += 1
        return self

    def listing(self, route):
        assert route in (self.table.route + '/fields', self.table.route + '/records')
        return deepcopy(self.schema if route.endswith('/fields') else list(self.rows.values()))

    def call(self, method, route, **kwargs):
        assert method == 'POST'
        if route == 'im/v1/messages':
            assert kwargs['json']['receive_id'] == FEISHU
            self.posts.append(route)
            if self.unknown_message:
                raise TimeoutError('mock result unknown')
            return {'message_id': 'om_test'}
        if route == self.table.route + '/records/search':
            conditions = kwargs['json']['filter']['conditions']
            return {'items': [deepcopy(row) for row in self.rows.values()
                             if all(row['fields'].get(c['field_name']) == c['value'][0] for c in conditions)]}
        assert route == self.table.route + '/records'
        self.posts.append(route)
        values = deepcopy(kwargs['json']['fields'])
        rid = 'recWeekly' + str(len(self.rows) + 1)
        values[SOURCE] = [self.files[item['file_token']] for item in values[SOURCE]]
        if not self.unknown_record or self.record_created_on_timeout:
            self.rows[values['唯一键']] = {'record_id': rid, 'fields': values}
        if self.unknown_record:
            raise TimeoutError('mock result unknown')
        return {'record': {'record_id': rid}}

    def upload(self, client, config, path, *, source_sha256, name, unique_key, receipt_path, variants_dir, review):
        assert (config['feishu']['app_token'], config['feishu']['table_id']) == (self.table.app_token, self.table.table_id)
        if receipt_path.exists():
            return daily.load(receipt_path)
        token = 'attachment_' + str(len(self.files) + 1)
        original = {'sha256': source_sha256, 'bytes': Path(path).stat().st_size, 'name': name}
        self.files[token] = {'file_token': token, 'name': name, 'size': original['bytes']}
        receipt = {'status': 'uploaded', 'file_token': token, 'unique_key': unique_key,
                   'target_sha256': sha256(f'{self.table.app_token}\n{self.table.table_id}'.encode()).hexdigest(),
                   'source': original, 'attachment': {**original, 'path': path}}
        write(receipt_path, receipt)
        return receipt


@pytest.fixture
def screened(tmp_path):
    root = tmp_path
    cache = root / 'cache'
    schema = fields()
    config = settings(schema)
    ledger = weekly.open_batch(root, config, SCHEDULE)
    scope = ledger['scope']
    folder = weekly.batch_path(root, scope['batch_id'])
    for index, day in enumerate(scope['days']):
        rows = [(f'ad{index}', index * 10, ('red', 'green', 'blue')[index % 3])] if index in (0, 1, 6) else []
        records = collector_fixture(root, scope, day, rows)
        ledger['collected_days'][day] = review.collected_day(root, day, scope)
        for row in records:
            vector = [0.0] * 512
            vector[1 if index == 1 else 0] = 1.0
            write(cache / (row['sha256'] + '.json'), {'vector': vector,
                                                       'image_sha256': row['sha256'], 'model_fingerprint': 'offline-fixture'})
    ledger['actual_started'] = True
    weekly.publish(folder, ledger)
    summary = review.prepare(root, folder, ledger, cache)
    assert summary['review_count'] == 2
    cover = daily.load(folder / 'weekly-cover-dedup.json')
    assert cover['decisions'][scope['days'][0] + ':iOS:ad0']['representative'].endswith(':ad6')
    observations = [observation(row, scope, 'same-template') for row in cover['queue']]
    for item in observations:
        item['language_tags'] = ['无文案/口播']
    write(folder / 'review_observations.json', {'cover_sha256': ledger['cover_sha256'], 'items': observations})
    selection = review.finalize(folder, ledger)
    assert selection['counts'] == {'clip_intraday_removed': 1, 'template_variant_removed': 1, 'selected': 1}
    assert selection['items'][0]['day'] == scope['days'][-1]
    table = TableContext.weekly(config['feishu'])
    return root, folder, ledger, table, Remote(table, schema), config


def test_read_only_plan_cross_year_and_daily_retry_remain_isolated(tmp_path):
    cfg = settings()
    value = weekly.plan(tmp_path, '2027-01-04', cfg)
    assert value['days'][0] == '2026-12-28'
    assert value['days'][-1] == '2027-01-03'
    assert value['iso_year'] == 2026 and value['iso_week'] == 53 and value['scheduled_at'].endswith('+08:00')
    assert not list(tmp_path.iterdir())
    assert selected_presets(['weekly_tool']) == [WEEKLY_PRESET]
    assert [p['key'] for p in DAILY_PRESETS] == ['game', 'tool', 'tool2', 'tool3', 'tool4']
    with pytest.raises(ValueError, match='唯一'):
        selected_presets(['weekly_tool', 'tool'])
    with pytest.raises(ValueError, match='周一'):
        weekly.plan(tmp_path, '2027-01-05', cfg)


def test_weekly_schema_accepts_new_advertiser_only_with_a_frozen_option_baseline():
    schema = fields()
    advertiser = next(field for field in schema if field['field_name'] == '广告主')
    advertiser['property'] = {'options': [{'id': 'optExisting', 'name': 'Existing'}]}
    target = settings(schema)['feishu']
    baseline = select_option_baseline(schema)
    assert baseline == {'广告主': ['optExisting']}
    original_only = TableContext.weekly(target)
    table = TableContext.weekly({**target, 'select_option_baseline': baseline})
    advertiser['property']['options'].append({'id': 'optNew', 'name': 'New observed title'})
    assert table.validate_schema(schema, {'广告主': 3})['广告主'] == advertiser
    with pytest.raises(ValueError, match='schema'):
        original_only.validate_schema(schema, {})
    risk = next(field for field in schema if field['field_name'] == '使用风险')
    risk['property']['options'].append({'id': 'optNewRisk', 'name': '未识别'})
    with pytest.raises(ValueError, match='schema'):
        table.validate_schema(schema, {})
    risk['property']['options'].pop()
    advertiser['property']['options'][0]['name'] = 'Renamed'
    with pytest.raises(ValueError, match='schema'):
        table.validate_schema(schema, {})


def test_latest_actual_never_skips_an_incomplete_batch(tmp_path):
    cfg = settings()
    for scheduled, actual, phase in [('2026-11-16', True, 'COMPLETED'), ('2026-11-23', True, 'MANUAL_REVIEW'),
                                      ('2026-11-30', False, 'SCHEDULED')]:
        batch = weekly.open_batch(tmp_path, cfg, scheduled)
        batch.update(actual_started=actual, phase=phase)
        weekly.publish(weekly.batch_path(tmp_path, batch['scope']['batch_id']), batch)
    batch = weekly.open_batch(tmp_path, cfg, SCHEDULE)
    assert batch['scope']['previous']['batch_id'] == '2026-11-16_2026-11-22'
    assert batch['scope']['previous']['status'] == 'MANUAL_REVIEW'
    assert review.history(tmp_path, batch) == ([], 'partial')
    cfg['scheduled_time'] = '08:00'
    with pytest.raises(ValueError, match='原定执行'):
        weekly.plan(tmp_path, SCHEDULE, cfg)


def test_lock_and_collector_resource_wait(tmp_path):
    cfg = settings()
    ledger = weekly.open_batch(tmp_path, cfg, SCHEDULE)
    folder = weekly.batch_path(tmp_path, ledger['scope']['batch_id'])
    profile = tmp_path / 'daily-profile'
    (profile / 'profile').mkdir(parents=True)
    (profile / '.gdd-direct-root').touch()
    with profile_lock(profile):
        with pytest.raises(ResourceBusy):
            with profile_lock(profile):
                pass
    with weekly.batch_lock(folder):
        with pytest.raises(ValueError, match='已有执行'):
            with weekly.batch_lock(folder):
                pass

    def collector(command, **kwargs):
        assert command[command.index('--profile-root') + 1] == str(profile)
        assert command[command.index('--only') + 1] == 'weekly_tool'
        assert command[command.index('--date') + 1] == ledger['scope']['days'][0]
        return SimpleNamespace(returncode=3)

    assert weekly.collect_week(tmp_path, folder, ledger, collector=collector, profile_root=profile)['phase'] == 'WAIT_RESOURCE'


def test_full_week_selection_verified_attachment_and_report(screened):
    root, folder, ledger, table, remote, cfg = screened
    synced = delivery.sync(folder, ledger, table, client_factory=remote.connect, upload=remote.upload)
    assert len(synced['days']) == 7 and synced['verified_records'] == 1
    assert remote.sessions >= 2 and remote.posts == [table.route + '/records']
    item = next(iter(remote.rows.values()))
    attachment = item['fields'][SOURCE][0]
    assert attachment['name'] == '2026-12-06-001-Fixture Chat.png'
    assert item['fields']['使用风险'] == '低' and item['fields']['目标日期'] == '2026-12-06'
    assert item['fields']['文案语言'] == ['无文案/口播']
    assert item['fields'].get('复刻需求类型') is None
    assert delivered_source(item, table, SOURCE, root=root)['record_id'] == item['record_id']
    assert delivery.sync(folder, ledger, table, client_factory=remote.connect, upload=remote.upload) == synced
    wecom_calls = []

    def post(endpoint, **kwargs):
        assert endpoint == WECOM
        wecom_calls.append(kwargs['json'])
        return SimpleNamespace(status_code=200, json=lambda: {'errcode': 0})

    endpoints = dict(zip(delivery.CHANNEL_ENVS.values(), [FEISHU, WECOM]))
    for _ in range(2):
        report = delivery.report(folder, ledger, table, cfg, client_factory=remote.connect, post=post, values=endpoints)
        assert report['status'] == 'COMPLETED'
    assert remote.posts.count('im/v1/messages') == len(wecom_calls) == 1
    assert 'Afizzy 周采集 · 11.30–12.06' in wecom_calls[0]['markdown']['content']
    assert table.url in wecom_calls[0]['markdown']['content']
    following = weekly.plan(root, '2026-12-21', cfg)
    previous, status = review.history(root, {'scope': following})
    assert status == 'complete' and len(previous) == 1 and previous[0]['ad_id'] == 'ad6'
    assert following['previous']['batch_id'] == ledger['scope']['batch_id']


def test_unknown_record_never_replayed_and_only_read_back(screened):
    root, folder, ledger, table, remote, _ = screened
    remote.unknown_record = remote.record_created_on_timeout = True
    with pytest.raises(TimeoutError):
        delivery.sync(folder, ledger, table, client_factory=remote.connect, upload=remote.upload)
    assert len(remote.posts) == len(remote.files) == 1
    complete = delivery.sync(folder, ledger, table, client_factory=remote.connect, upload=remote.upload)
    assert complete['verified_records'] == 1 and len(remote.posts) == len(remote.files) == 1


def test_wrong_table_and_schema_stop_before_upload(screened):
    _, folder, ledger, table, remote, cfg = screened
    with pytest.raises(ValueError, match='已有日表'):
        TableContext.weekly({**cfg['feishu'], 'table_id': 'tblwhAqPfQoBXK3Q'})
    remote.schema[0]['type'] = 17
    with pytest.raises(ValueError, match='schema'):
        delivery.sync(folder, ledger, table, client_factory=remote.connect, upload=remote.upload)
    assert not remote.posts and not remote.files
    with pytest.raises(ValueError, match='作用域'):
        delivery.sync(folder, ledger, TableContext.weekly({**cfg['feishu'], 'table_id': 'tblOtherWeekly'}),
                      client_factory=remote.connect, upload=remote.upload)


def test_unknown_message_never_replayed_other_channel_completes(screened):
    _, folder, ledger, table, remote, cfg = screened
    delivery.sync(folder, ledger, table, client_factory=remote.connect, upload=remote.upload)
    calls = []
    remote.unknown_message = True

    def post(endpoint, **kwargs):
        calls.append(endpoint)
        return SimpleNamespace(status_code=200, json=lambda: {'errcode': 0})

    endpoints = dict(zip(delivery.CHANNEL_ENVS.values(), [FEISHU, WECOM]))
    for _ in range(2):
        result = delivery.report(folder, ledger, table, cfg, client_factory=remote.connect, post=post, values=endpoints)
        assert result['status'] == 'REPORT_PENDING'
        assert result['receipts']['wecom']['status'] == 'sent' and result['pending']
    assert remote.posts.count('im/v1/messages') == len(calls) == 1


def test_empty_week_and_missing_browser_evidence(tmp_path):
    cfg = settings(fields())
    ledger = weekly.open_batch(tmp_path, cfg, SCHEDULE)
    scope = ledger['scope']
    folder = weekly.batch_path(tmp_path, scope['batch_id'])
    for day in scope['days']:
        collector_fixture(tmp_path, scope, day, [])
        ledger['collected_days'][day] = review.collected_day(tmp_path, day, scope)
    _, output = weekly.collector_paths(tmp_path, scope['days'][0])
    summary = daily.load(output / 'summary.json')
    write(output / 'summary.json', {**summary, 'full_day_complete': False})
    with pytest.raises(ValueError, match='全量'):
        review.prepare(tmp_path, folder, ledger, tmp_path)
    write(output / 'summary.json', summary)
    review.prepare(tmp_path, folder, ledger, tmp_path)
    assert review.finalize(folder, ledger)['items'] == []
    table = TableContext.weekly(cfg['feishu'])
    remote = Remote(table, fields())
    assert delivery.sync(folder, ledger, table, client_factory=remote.connect, upload=remote.upload)['verified_records'] == 0
    assert not remote.files and not remote.posts


def test_both_history_comparisons_use_exact_previous_week(screened):
    root, folder, ledger, table, remote, cfg = screened
    delivery.sync(folder, ledger, table, client_factory=remote.connect, upload=remote.upload)
    next_ledger = weekly.open_batch(root, cfg, '2026-12-21')
    scope = next_ledger['scope']
    next_folder = weekly.batch_path(root, scope['batch_id'])
    cache = root / 'next-cache'
    for index, target in enumerate(scope['days']):
        rows = [('cover', 71, 'magenta'), ('template', 60, 'white')] if index == 0 else []
        for position, row in enumerate(collector_fixture(root, scope, target, rows)):
            vector = [0.0] * 512
            vector[position] = 1.0
            write(cache / (row['sha256'] + '.json'), {'vector': vector, 'image_sha256': row['sha256'],
                                                       'model_fingerprint': 'offline-fixture'})
        next_ledger['collected_days'][target] = review.collected_day(root, target, scope)
    review.prepare(root, next_folder, next_ledger, cache)
    covers = daily.load(next_folder / 'weekly-cover-dedup.json')
    assert covers['coverage'] == 'complete'
    assert covers['decisions'][scope['days'][0] + ':iOS:cover']['historical_match'].endswith(':ad6')
    assert len(covers['queue']) == 1
    current = covers['queue'][0]
    prior = covers['history_templates'][0]['id']
    write(next_folder / 'review_observations.json', {'cover_sha256': next_ledger['cover_sha256'],
                                                    'items': [observation(current, scope, 'matched',
                                                                          same_as=prior, compared=[prior])]})
    outcome = review.finalize(next_folder, next_ledger)
    assert outcome['counts'] == {'clip_crossday_removed': 1, 'previous_template_removed': 1}
    assert outcome['items'] == []


def test_recent_failed_week_means_pending_history_not_new_baseline(screened):
    root, folder, ledger, table, remote, cfg = screened
    delivery.sync(folder, ledger, table, client_factory=remote.connect, upload=remote.upload)
    failed = weekly.open_batch(root, cfg, '2026-12-14')
    failed.update(actual_started=True, phase='MANUAL_REVIEW')
    weekly.publish(weekly.batch_path(root, failed['scope']['batch_id']), failed)
    upcoming = weekly.open_batch(root, cfg, '2026-12-21')
    scope = upcoming['scope']
    current = weekly.batch_path(root, scope['batch_id'])
    cache = root / 'cache'
    for index, target in enumerate(scope['days']):
        rows = [('novel', 81, 'magenta')] if index == 0 else []
        for row in collector_fixture(root, scope, target, rows):
            write(cache / (row['sha256'] + '.json'), {'vector': [1.0] + [0.0] * 511,
                                                      'image_sha256': row['sha256'], 'model_fingerprint': 'offline-fixture'})
        upcoming['collected_days'][target] = review.collected_day(root, target, scope)
    review.prepare(root, current, upcoming, cache)
    covers = daily.load(current / 'weekly-cover-dedup.json')
    assert scope['previous']['batch_id'] == failed['scope']['batch_id']
    assert covers['coverage'] == 'partial' and not covers['history_templates']
    write(current / 'review_observations.json', {'cover_sha256': upcoming['cover_sha256'],
                                                'items': [observation(covers['queue'][0], scope, 'template')]})
    chosen = review.finalize(current, upcoming)
    assert not chosen['items'] and chosen['counts'] == {'previous_template_pending': 1}


def test_multi_image_download_retains_order_and_partial_receipts(tmp_path, monkeypatch):
    from ua_workflows import guangdada_direct as collector

    def download(row, directory):
        if row['image_part'] == 2:
            return {**row, 'state': 'failed'}
        return {**row, 'state': 'complete', 'filename': 'image.png', 'bytes': 23, 'sha256': 'a' * 64}

    monkeypatch.setattr(collector, 'download', download)
    first, second = 'https://fixture.invalid/one.png', 'https://fixture.invalid/two.png'
    ad = {'kind': 'image', 'url': first, 'originalImageUrls': [first, second]}
    failed = collector.download_creative(ad, tmp_path)
    assert failed['state'] == 'failed' and [part['url'] for part in failed['originals']] == [first]
    calls = []

    def retry(row, directory):
        calls.append((row['state'], row['url']))
        return {**row, 'state': 'complete', 'filename': f'part-{row["image_part"]}.png',
                'bytes': 23, 'sha256': str(row['image_part']) * 64}

    monkeypatch.setattr(collector, 'download', retry)
    complete = collector.download_creative(failed, tmp_path)
    assert complete['state'] == 'complete'
    assert calls == [('complete', first), ('pending', second)]
    assert [part['url'] for part in complete['originals']] == [first, second]


def test_real_portrait_video_has_bound_local_cover(tmp_path):
    import shutil
    import subprocess
    if not shutil.which('ffmpeg') or not shutil.which('ffprobe'):
        pytest.skip('FFmpeg tools required')
    path = tmp_path / 'portrait.mp4'
    subprocess.run(['ffmpeg', '-y', '-v', 'error', '-f', 'lavfi', '-i', 'color=c=blue:s=64x96:r=25',
                    '-t', '0.4', '-pix_fmt', 'yuv420p', str(path)], check=True, capture_output=True)
    row = {'id': 'video', 'sources': [{'path': str(path), 'sha256': sha(path)}]}
    result = review.video_proxy(tmp_path, row, extract=True)
    assert Path(result['path']).is_file() and sha(result['path']) == result['sha256']
    assert review.video_proxy(tmp_path, row, extract=False) == result
    Path(result['path']).write_bytes(b'other image')
    with pytest.raises(ValueError, match='源绑定'):
        review.video_proxy(tmp_path, row, extract=False)


def test_single_day_acceptance_cannot_be_counted_as_full_week(tmp_path):
    cfg = settings(fields())
    span = weekly.window(SCHEDULE, cfg)
    target = span['days'][-1]
    scope = {**weekly.plan(tmp_path, SCHEDULE, cfg), 'days': [target],
             'batch_id': f'{target}_{target}', 'acceptance_sample_limit': 12}
    checkpoint, output = weekly.collector_paths(tmp_path, target)
    collector_fixture(tmp_path, scope, target, [])
    sample_state, sample_output = weekly.collector_paths(tmp_path, target, sample_limit=12)
    checkpoint.parent.rename(sample_state.parent)
    output.rename(sample_output)
    state = daily.load(sample_state)
    write(sample_state, {**state, 'sample_limit': 12})
    proof = daily.load(sample_output / 'summary.json')
    write(sample_output / 'summary.json', {**proof, 'sample_limit': 12, 'full_day_complete': False,
                                          'complete': True, 'all_media_downloaded': True})
    assert review.collected_day(tmp_path, target, scope)['verified_empty']
    with pytest.raises(ValueError, match='单日'):
        review.collected_day(tmp_path, target, {**scope, 'days': span['days']})
    full_scope = {**scope, 'acceptance_sample_limit': None}
    with pytest.raises(ValueError, match='超出周目录'):
        review.collected_day(tmp_path, target, full_scope)


def test_use_preset_range_accepts_all_observed_material_dates(tmp_path):
    cfg = {**settings(fields()), 'window_policy': weekly.PRESET_WINDOW, 'sort_mode': 'estimate-full'}
    ledger = weekly.open_batch(tmp_path, cfg, SCHEDULE)
    scope = ledger['scope']
    folder = weekly.batch_path(tmp_path, scope['batch_id'])
    label = scope['collection_label']
    collector_fixture(tmp_path, scope, label, [('actual', 25, 'blue')])
    old_checkpoint, old_output = weekly.collector_paths(tmp_path, label)
    new_checkpoint, new_output = weekly.collector_paths(tmp_path, label, use_preset_dates=True)
    old_checkpoint.parent.rename(new_checkpoint.parent)
    old_output.rename(new_output)
    state = daily.load(new_checkpoint)
    old_zip = Path(state['archive']['path'])
    state['archive']['path'] = str(new_output / old_zip.relative_to(old_output))
    state['rows'][0]['firstDiscovered'] = '2026-11-16'
    state['prepared_proof'].update(preset_dates={'range_option':'30','custom_dates':['','']},
                                   sort_mode='estimate-full', date_start='', date_end='', newestFirst=False,
                                   sort_state={'status':'other-sort','selectedLabel':'展示估值'})
    state['prepared_proof'].update(pageNumber=1, cardKeys=['actual'])
    state.update(use_preset_dates=True, sort_mode='estimate-full',
                 completed_pages=[{'pageNumber': 1, 'cardKeys': ['actual']}])
    write(new_checkpoint,state)
    ledger['preset_collection'] = review.collected_day(tmp_path,label,scope)
    assert weekly.batch_dates(ledger) == ['2026-11-16'] and scope['days'] == []
    rows, _ = review.index_days(tmp_path,folder,ledger)
    assert rows[0]['day'] == '2026-11-16'
    assert rows[0]['id'] == '2026-11-16:iOS:actual'
    state['completed_pages'].append({'pageNumber': 2, 'cardKeys': ['missing-card']})
    write(new_checkpoint, state)
    with pytest.raises(ValueError, match='逐卡广告身份不一致'):
        review.collected_day(tmp_path, label, scope)


def test_same_weekly_table_with_dynamic_schema_config_reuses_history(screened):
    root, _, ledger, _, _, cfg = screened
    following_cfg = deepcopy(cfg)
    following_cfg['feishu']['select_option_baseline'] = {'广告主': ['optAccepted']}
    following = weekly.plan(root, '2026-12-21', following_cfg)
    assert following['previous']['batch_id'] == ledger['scope']['batch_id']
    following_cfg['feishu']['schema_sha256'] = '2' * 64
    with pytest.raises(ValueError, match='不同的周表身份'):
        weekly.plan(root, '2026-12-21', following_cfg)


def test_download_verification_rejects_corruption_and_resumes_without_replay(screened):
    _, folder, ledger, table, remote, _ = screened
    delivery.sync(folder, ledger, table, client_factory=remote.connect, upload=remote.upload)
    original = Path(daily.load(folder / 'weekly-result.json')['items'][0]['sources'][0]['path']).read_bytes()

    def bad(client, scope, field, record_id, attachment, path):
        assert len(original) == attachment['size']
        path.write_bytes(bytes([original[0] ^ 1]) + original[1:])

    with pytest.raises(ValueError, match='SHA-256'):
        delivery.verify_remote_attachments(folder, ledger, table, client_factory=remote.connect, fetch=bad)
    assert not (folder / 'weekly-attachment-download-readback.json').exists()
    downloads = []

    def good(client, scope, field, record_id, attachment, path):
        downloads.append(record_id)
        path.write_bytes(original)

    for _ in range(2):
        result = delivery.verify_remote_attachments(folder, ledger, table, client_factory=remote.connect, fetch=good)
        assert result['verified_records'] == result['verified_attachments'] == 1
    assert len(downloads) == 1 and remote.posts == [table.route + '/records']


def test_content_hold_prevents_report_send(screened):
    _, folder, ledger, table, remote, cfg = screened
    path = folder / 'weekly-result.json'
    selection = daily.load(path)
    selection['counts']['content_held'] = 1
    write(path, selection)
    ledger['selection_sha256'] = sha(path)
    with pytest.raises(ValueError, match='内容.*待核'):
        delivery.report(folder, ledger, table, cfg, client_factory=remote.connect)
    assert not remote.posts and not (folder / 'report').exists()



def test_complete_preset_with_media_failures_can_enter_review(tmp_path, monkeypatch):
    cfg = {**settings(), 'window_policy': weekly.PRESET_WINDOW, 'sort_mode': 'estimate-full'}
    ledger = weekly.open_batch(tmp_path, cfg, SCHEDULE)
    folder = weekly.batch_path(tmp_path, ledger['scope']['batch_id'])
    profile = tmp_path / 'browser'
    (profile / 'profile').mkdir(parents=True)
    _, output = weekly.collector_paths(tmp_path, SCHEDULE, use_preset_dates=True)
    receipt = {'unavailable': 2, 'counts_by_date': {'2026-12-02': 3}}
    monkeypatch.setattr(review, 'collected_day', lambda root, day, scope: receipt)
    calls = []

    def collect(command, **kwargs):
        calls.append(command)
        write(output / 'summary.json', {'collection_complete': True, 'full_day_complete': False})
        return SimpleNamespace(returncode=2)

    for _ in range(2):
        result = weekly.collect_week(tmp_path, folder, ledger, collector=collect, profile_root=profile)
        assert result['phase'] == 'WEEKLY_REVIEW_PENDING' and result['preset_collection'] == receipt
    assert len(calls) == 1 and '--weekly-use-preset-dates' in calls[0]



def test_explicit_first_baseline_ignores_existing_preset_history(tmp_path):
    cfg = {**settings(), 'window_policy': weekly.PRESET_WINDOW, 'sort_mode': 'estimate-full'}
    prior = weekly.open_batch(tmp_path, cfg, '2026-11-30')
    prior['actual_started'] = True
    weekly.publish(weekly.batch_path(tmp_path, prior['scope']['batch_id']), prior)
    cfg.update(first_execution_date=SCHEDULE, approved_baseline_batch=SCHEDULE + '_' + SCHEDULE)
    assert weekly.plan(tmp_path, SCHEDULE, cfg)['previous'] == {'status': weekly.BASELINE}
    assert weekly.plan(tmp_path, '2026-12-14', cfg)['previous']['batch_id'] == prior['scope']['batch_id']


def test_retain_sealed_originals_without_copying_zip(tmp_path, monkeypatch):
    from ua_workflows import guangdada_direct as collector
    media = tmp_path / 'original'
    media.write_bytes(b'original-bytes')
    row = {'adId': 'asset', 'url': 'https://fixture.invalid/original', 'state': 'complete',
           'pageNumber': 1, 'cardIndex': 1, 'kind': 'image',
           'filename': media.name, 'bytes': media.stat().st_size, 'sha256': sha(media)}
    state = {'date': SCHEDULE, 'preset': WEEKLY_PRESET, 'phase': 'downloading', 'rows': [row]}
    monkeypatch.setattr(collector, 'download_creative', lambda entry, root: entry)
    output = tmp_path / 'raw'
    collector.transfer(state, tmp_path / 'collector.json', tmp_path, output, retain_originals_only=True)
    receipt = daily.load(output / 'verified-originals.json')
    assert state['phase'] == 'complete' and not list(output.glob('*.zip'))
    assert receipt == {'files': [{k: row[k] for k in ('filename', 'bytes', 'sha256')}]}
    assert state['original_files_manifest']['sha256'] == sha(output / 'verified-originals.json')



def test_new_table_can_use_only_hash_verified_predecessor_copy(screened):
    root, folder, ledger, table, remote, cfg = screened
    synced = delivery.sync(folder, ledger, table, client_factory=remote.connect, upload=remote.upload)
    actual = [row for day in synced['days'] for row in daily.load(
        folder / 'days' / day['date'] / 'independent-readback.json')['files']]
    old, = actual
    attached, = old['attachments']
    updated = {**cfg, 'feishu': {**cfg['feishu'], 'table_id': 'tblReplacementWeekly'}}
    with pytest.raises(ValueError, match='不同的周表身份'):
        weekly.plan(root, '2026-12-21', updated)
    path = folder / 'official-table-copy' / 'final-verification.json'
    proof = {'status': 'passed', 'base': table.app_token, 'source_table': table.table_id,
             'scope_sha256': ledger['scope_sha256'], 'table_id': updated['feishu']['table_id'],
             'verified_records': 1, 'verified_attachments': 1,
             'verified_files': [{'key': old['key'], 'record_id': 'recCopied', 'name': attached['name'],
                                 'bytes': attached['size'], 'sha256': attached['local_source_sha256']}]}
    write(path, proof)
    checked = {'batch_id': ledger['scope']['batch_id'], 'scope_sha256': ledger['scope_sha256'],
               'target_table_id': updated['feishu']['table_id'], 'receipt_sha256': sha(path)}
    updated['verified_predecessor_copy'] = checked
    planned = weekly.plan(root, '2026-12-21', updated)
    assert planned['previous']['table_copy_sha256'] == sha(path)
    found, status = review.history(root, {'scope': planned})
    assert status == 'complete' and [(x['id'], x['record_id']) for x in found] == [(old['id'], 'recCopied')]
    proof['verified_files'][0]['bytes'] += 1
    write(path, proof)
    assert review.history(root, {'scope': planned}) == ([], 'unverified')
    checked['receipt_sha256'] = sha(path)
    with pytest.raises(ValueError, match='原附件不一致'):
        weekly.plan(root, '2026-12-21', updated)


def test_weekly_male_display_retains_isolated_style_and_previous_policy(monkeypatch, tmp_path):
    from ua_workflows import social_chat_content_policy as content
    from ua_workflows.social_chat_style_tags import style_policy
    config = weekly.daily.load(weekly.CURRENT_CONFIG)
    config['plugin_handoff']['content_review_policy'] = content.policy_for(content.PLUGIN_FEEDBACK)
    config['style_tagging'] = style_policy()
    path = tmp_path / 'weekly-config.json'
    weekly.write(path, config)
    monkeypatch.setattr(weekly, 'CURRENT_CONFIG', path)
    policy = weekly.current_policy()
    assert policy['content'] == content.policy_for(content.MALE_DISPLAY)
    assert policy['style'] == style_policy()
    assert weekly.daily.load(path) == config
