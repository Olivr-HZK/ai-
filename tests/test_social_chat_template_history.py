import copy
import hashlib
import io
import json
from pathlib import Path
import pytest
from PIL import Image
from ua_workflows import social_chat_template_fallback as fallback
from ua_workflows.social_chat_template_history import confirmed_templates, history_state, identity, policy_for, representatives, load_confirmed_history, template_identity, VERSION, LEGACY_VERSION, BASELINE_VERSION, DELIVERED_VERSION, DELIVERED_CROSS_VERSION, load_delivered_history
from ua_workflows import social_chat_browser_daily as daily


def test_verified_empty_history_becomes_new_baseline_but_errors_do_not():
    assert history_state([],source_state='verified')['status']=='new_baseline'
    assert history_state([],source_state='verified_no_prior_batch')['status']=='new_baseline'
    assert history_state([],source_state='missing_file')['status']=='pending'
    assert history_state([],source_state='verified',identity_verified=False)['status']=='pending'
    assert history_state([],source_state='verified',unreviewed_candidates=True)['status']=='pending'


def test_confirmed_template_does_not_require_previous_dedupe_or_ingestion_success():
    rows=[{'id':'prior','decision':'keep','visually_inspected':True,
           'template_review':{'relation':'distinct'},'previous_day_template_review':{'relation':'pending'}}]
    assert confirmed_templates(rows)==rows
    assert history_state(confirmed_templates(rows),source_state='verified')['status']=='compare_previous'
    assert not confirmed_templates([{'visually_inspected':True,'template_review':{'relation':'uncertain'}}])


def test_product_template_representatives_are_stable_and_keep_oses_separate():
    rows=[{'id':'a','ad_id':'2','product':'Tizz','os':'Android','template_key':'jealous','estimate_number':4400},
          {'id':'b','ad_id':'1','product':'Tizz','os':'Android','template_key':'jealous','estimate_number':4400},
          {'id':'c','ad_id':'3','product':'Tizz','os':'iOS','template_key':'jealous','estimate_number':4300}]
    kept,removed=representatives(rows, scope={'previous_day_template_dedupe':policy_for(BASELINE_VERSION),
                                            'template_identity_mapping':{'products':[]}})
    assert {r['id'] for r in kept}=={'b','c'} and removed=={'a':'b'}


def test_alias_identity_is_explicit_and_conflicting_ids_are_blocked():
    mapping={'products':[{'name':'Tizz','apps':{'Android':{'names':['TizzChat','Tizz','pkg.tizz'],'app_ids':['pkg.tizz']}}}]}
    assert identity('TizzChat','Android',mapping)==identity('pkg.tizz','Android',mapping)==('Tizz','Android')
    assert identity('TizzChat','iOS',mapping)==('TizzChat','iOS')
    with pytest.raises(ValueError):identity('TizzChat','Android',mapping,'different.package')


def test_new_policy_and_identity_map_do_not_migrate_old_scopes(tmp_path):
    config=daily.load(daily.CONFIG);old=copy.deepcopy(config)
    old['plugin_handoff']['previous_day_template_dedupe']=policy_for(LEGACY_VERSION)
    d=tmp_path/'old';daily.prepare('2026-11-03',d,old);before=(d/'scope.json').read_bytes()
    daily.prepare('2026-11-03',d,config);assert (d/'scope.json').read_bytes()==before
    n=tmp_path/'new';daily.prepare('2026-11-04',n,config);scope=daily.load(n/'scope.json')
    assert scope['previous_day_template_dedupe']['version']==DELIVERED_CROSS_VERSION
    assert scope['template_identity_mapping']['products'][0]['name']=='Tizz'
    assert scope['template_history_fallback']==fallback.FEISHU_FALLBACK
    assert 'load_delivered_history' in (n/'handoff-task.md').read_text()


def test_revised_history_is_preferred_and_bad_hash_is_not_zero_history(tmp_path):
    original={'items':[]};(tmp_path/'review_observations.json').write_text(json.dumps(original))
    payload={'original_review_sha256':hashlib.sha256((tmp_path/'review_observations.json').read_bytes()).hexdigest(),
             'records':[{'id':'confirmed','visually_inspected':True,'template_review':{'relation':'distinct'},'previous_day_template_review':{'relation':'pending'}}]}
    revision=tmp_path/'revised.json';revision.write_text(json.dumps(payload))
    pointer={'path':'revised.json','sha256':hashlib.sha256(revision.read_bytes()).hexdigest()}
    (tmp_path/'template-history-latest.json').write_text(json.dumps(pointer))
    assert load_confirmed_history(tmp_path)[0]['id']=='confirmed'
    pointer['sha256']='bad';(tmp_path/'template-history-latest.json').write_text(json.dumps(pointer))
    with pytest.raises(ValueError,match='hash mismatch'):load_confirmed_history(tmp_path)


def png(color):
    stream = io.BytesIO()
    Image.new('RGB', (16, 24), color).save(stream, format='PNG')
    return stream.getvalue()


def feishu_row(ad_id, *, os_name='iOS', day='2026-11-08', **changes):
    fields = {'目标日期': day, '首次发现日期': day, '广告主': 'TizzChat: Craft Your World',
              '平台': '广大大', '来源': '每日最新', '广告ID': ad_id, '素材类型': '图片',
              '唯一键': f'广大大独立|{day}|{"f" * 20}|{os_name}|{ad_id}', '当前入选': True}
    fields.update(changes)
    return {'record_id': 'rec_' + ad_id, 'fields': fields}


class ReadOnlyTable:
    field = {'field_id': 'fldTest', 'field_name': '原素材现用列', 'type': 17}

    def __init__(self, rows, images):
        self.rows = rows
        self.images = images
        self.downloads = []
        self.session = self

    def listing(self, route):
        assert route.endswith('/fields')
        return [self.field, *({'field_name': name} for name in fallback.FIELDS)]

    def call(self, method, route, **options):
        assert method == 'POST' and route.endswith('/records/search')
        assert options['json']['filter']['conditions'][0]['value'] == ['2026-11-08']
        assert self.field['field_name'] in options['json']['field_names']
        if 'page_token' not in options['params'] and len(self.rows) > 1:
            return {'items': self.rows[:1], 'has_more': True, 'page_token': 'next'}
        return {'items': self.rows[1:] if 'page_token' in options['params'] else self.rows}

    def get(self, url, *, params, stream, timeout, allow_redirects):
        token = url.split('/')[-2]
        assert url.startswith('https://open.feishu.cn/open-apis/drive/v1/medias/')
        assert stream and not allow_redirects
        scope = json.loads(params['extra'])['bitablePerm']['attachments'][self.field['field_id']]
        assert list(scope.values()) == [[token]]
        self.downloads.append(token)
        body = self.images[token]

        class Response:
            status_code = 200

            def __enter__(self):
                return self

            def __exit__(self, *_):
                pass

            def iter_content(self, chunk_size):
                yield body

        return Response()

    def attach(self, row, tokens):
        row['fields'][self.field['field_name']] = [
            {'file_token': token, 'name': token + '.png', 'size': len(self.images[token])}
            for token in tokens]


@pytest.fixture
def fallback_run(tmp_path):
    config = daily.load(daily.CONFIG)
    config['feishu']['attachment_field_id'] = ReadOnlyTable.field['field_id']
    # These cases pin the legacy same-OS behaviour; cross-platform has its own test.
    config['plugin_handoff']['cross_platform_merge'] = {'enabled': False}
    daily.prepare('2026-11-09', tmp_path, config)
    return tmp_path


def test_feishu_only_candidates_use_exact_date_product_and_os_and_stay_partial(fallback_run):
    good = feishu_row('good')
    rows = [good, feishu_row('other_os', os_name='Android'), feishu_row('older', day='2026-11-07'),
            feishu_row('unbound', 唯一键='plugin-reviewed|2026-11-08|batch|unbound'),
            feishu_row('manual', 来源='手动添加'), feishu_row('other_app', 广告主='Other App'),
            feishu_row('ambiguous'), feishu_row('ambiguous')]
    table = ReadOnlyTable(rows, {'good_image': png('blue')})
    table.attach(good, ['good_image'])
    path, result = fallback.prepare(fallback_run, 'Tizz: Craft Your World', 'iOS', client=table)
    assert table.downloads == ['good_image']
    assert daily.load(path) == result
    assert result['coverage'] == 'partial' and result['mode'] == 'compare_only'
    assert result['history_state']['no_match_status'] == 'pending'
    assert [row['ad_id'] for row in result['references']] == ['good']
    assert {issue['ad_id'] for issue in result['issues']} == {'other_os', 'ambiguous'}
    source = result['references'][0]['sources'][0]
    assert hashlib.sha256(Path(source['path']).read_bytes()).hexdigest() == source['sha256']
    assert fallback.history_state([], source_state='feishu_partial')['status'] == 'pending'


@pytest.mark.parametrize('hash_mismatch', [False, True])
def test_restore_requires_all_original_image_hashes_before_publishing(fallback_run, hash_mismatch):
    row = feishu_row('original', 当前入选=False)
    table = ReadOnlyTable([row], {'one': png('blue'), 'two': png('red')})
    table.attach(row, ['one', 'two'])
    expected = [hashlib.sha256(table.images[k]).hexdigest() for k in ('two', 'one')]
    if hash_mismatch:
        expected[0] = '0' * 64
    receipt, result = fallback.prepare(fallback_run, 'Tizz: Craft Your World', 'iOS',
                                       ad_id='original', expected=expected, client=table)
    assert result['mode'] == 'restore_original'
    if hash_mismatch:
        assert result['references'] == [] and result['history_state']['status'] == 'pending'
        assert not (receipt.parent / row['record_id']).exists()
    else:
        assert {s['sha256'] for s in result['references'][0]['sources']} == set(expected)


def test_cross_platform_template_representatives_keep_one_highest():
    rows = [{'id':'ios', 'ad_id':'1', 'product':'Tizz', 'os':'iOS', 'template_key':'t', 'estimate_number':120},
            {'id':'android', 'ad_id':'2', 'product':'Tizz', 'os':'Android', 'template_key':'t', 'estimate_number':150},
            {'id':'other', 'ad_id':'3', 'product':'Other', 'os':'iOS', 'template_key':'t', 'estimate_number':100}]
    selected, removed = representatives(rows)
    assert {r['id'] for r in selected} == {'android', 'other'}
    assert removed == {'ios': 'android'}
    assert representatives(rows, cross_platform=True)[1] == removed
    assert len(representatives(rows, cross_platform=False)[0]) == 3


def test_fallback_finds_verified_cross_platform_original(fallback_run):
    ios, android = feishu_row('ios'), feishu_row('android', os_name='Android')
    table = ReadOnlyTable([ios, android], {'one': png('blue'), 'two': png('red')})
    table.attach(ios, ['one']); table.attach(android, ['two'])
    _, result = fallback.prepare(fallback_run, 'Tizz: Craft Your World', 'iOS', client=table)
    assert {r['ad_id'] for r in result['references']} == {'ios', 'android'}
    assert result['history_state']['no_match_status'] == 'pending'


def test_prepared_batch_uses_same_product_for_local_history_and_representatives(tmp_path):
    daily.prepare('2026-11-09', tmp_path / 'run', daily.load(daily.CONFIG))
    scope = daily.load(tmp_path / 'run/scope.json')
    def row(key, app, os_name, app_id, value):
        return {'id':key, 'ad_id':key, 'app':app, 'os':os_name, 'app_id':app_id,
                'template_key':'confirmed-script', 'estimate_number':value,
                'visually_inspected':True, 'template_review':{'relation':'distinct'}}
    ios = row('ios', 'Tizz: Craft Your World', 'iOS', '6768571224', 100)
    android = row('android', 'TizzChat: Craft Your World', 'Android', 'aiapp.tizzchat.chatbot', 200)
    other = row('other', 'Emochi: Chat With Character', 'Android', 'com.flow.mobile', 300)
    kept, removed = representatives([ios, android, other], scope=scope)
    assert {r['id'] for r in kept} == {'android', 'other'}
    assert removed == {'ios':'android'}
    previous = tmp_path / 'prior'; previous.mkdir()
    (previous / 'review_observations.json').write_text(json.dumps({'items':[android, other]}))
    assert load_confirmed_history(previous, current=ios, scope=scope) == [android]
    assert template_identity(ios, scope) == template_identity(android, scope) == ('Tizz', None)
    assert ios['os'] == 'iOS' and android['os'] == 'Android'
    prompt = (tmp_path / 'run/handoff-task.md').read_text()
    assert 'representatives(records, scope=scope)' in prompt
    assert 'current=row, scope=scope' in prompt
    assert '按完整App身份及系统分组' not in prompt
    assert '前日同产品、同系统的原附件' not in prompt


def test_template_identity_uses_frozen_mapping_and_rejects_conflicts(tmp_path):
    daily.prepare('2026-11-09', tmp_path, daily.load(daily.CONFIG))
    scope = daily.load(tmp_path / 'scope.json')
    scope['cross_platform_product_mapping'] = {'version':'report-product-aliases-v1', 'products':[
        {'name':'Test', 'aliases':['ios name', 'android name', '1', 'pkg.test']},
        {'name':'Other', 'aliases':['2']}]}
    a = {'id':'a', 'ad_id':'a', 'app':'ios name', 'app_id':'1', 'os':'iOS', 'template_key':'x', 'estimate_number':1}
    b = dict(a, id='b', ad_id='b', app='android name', app_id='pkg.test', os='Android', estimate_number=2)
    assert representatives([a,b], scope=scope)[1] == {'a':'b'}
    with pytest.raises(ValueError, match='conflict'):
        representatives([dict(a, app_id='2')], scope=scope)
    assert template_identity(dict(a, app='unregistered'), scope) == ('Test', None)
    assert template_identity(dict(a, app_id='unregistered'), scope)[1] == 'iOS'
    with pytest.raises(KeyError, match='cross_platform_product_mapping'):
        representatives([a], scope={k:v for k,v in scope.items() if k != 'cross_platform_product_mapping'})


def test_old_scope_and_unknown_products_remain_separate():
    rows = [{'id':'ios','ad_id':'1','product':'Tizz','os':'iOS','template_key':'t','estimate_number':100},
            {'id':'android','ad_id':'2','product':'Tizz','os':'Android','template_key':'t','estimate_number':200}]
    assert len(representatives(rows, scope={})[0]) == 2
    unknown = [dict(r, product='Unregistered') for r in rows]
    assert len(representatives(unknown)[0]) == 2


def test_restore_does_not_borrow_opposite_os_even_with_same_ad_and_bytes(fallback_run):
    opposite = feishu_row('original', os_name='Android', 当前入选=False)
    table = ReadOnlyTable([opposite], {'one':png('blue')}); table.attach(opposite, ['one'])
    _, result = fallback.prepare(fallback_run, 'Tizz: Craft Your World', 'iOS', ad_id='original',
                                 expected=[hashlib.sha256(table.images['one']).hexdigest()], client=table)
    assert result['references'] == [] and table.downloads == []


@pytest.mark.parametrize('version', [BASELINE_VERSION, VERSION])
def test_fallback_compares_different_store_ids_using_pinned_policy(fallback_run, version):
    scope = daily.load(fallback_run / 'scope.json')
    scope['previous_day_template_dedupe'] = {**policy_for(version), 'reference_date':'2026-11-08'}
    daily.save(fallback_run / 'scope.json', scope)
    ios = feishu_row('ios', **{'App ID':'6768571224'})
    android = feishu_row('android', os_name='Android', **{'App ID':'aiapp.tizzchat.chatbot'})
    table = ReadOnlyTable([ios, android], {'one':png('blue'), 'two':png('red')})
    table.attach(ios, ['one']); table.attach(android, ['two'])
    _, result = fallback.prepare(fallback_run, 'Tizz: Craft Your World', 'iOS',
                                 app_id='6768571224', client=table)
    assert {r['os'] for r in result['references']} == ({'iOS','Android'} if version == VERSION else {'iOS'})
    assert result['history_state']['no_match_status'] == 'pending'


@pytest.mark.parametrize('items', [[], [{'id':'a','ad_id':'ad-a','platform':'Android','source_sha256':'abc'}]])
def test_delivered_history_requires_verified_exact_selection(tmp_path, items):
    selection={'target_date':'2026-11-13','selected_count':len(items),'items':items}
    validation={'status':'passed','remote_records':len(items),
                'files':[{'id':x['id'],'local_source_sha256':x['source_sha256']} for x in items]}
    (tmp_path/'selection.json').write_text(json.dumps(selection))
    evidence=tmp_path/'validation.json'; evidence.write_text(json.dumps(validation))
    receipt={'status':'complete','target_date':'2026-11-13','verified':len(items),
             'validation_path':'validation.json','validation_sha256':hashlib.sha256(evidence.read_bytes()).hexdigest()}
    (tmp_path/'sync-receipt.json').write_text(json.dumps(receipt))
    assert load_delivered_history(tmp_path)==items
    evidence.write_text(json.dumps({**validation,'status':'failed'}))
    with pytest.raises(ValueError,match='hash mismatch'):
        load_delivered_history(tmp_path)


def test_delivered_templates_and_verified_supplements_merge_across_stores(tmp_path):
    daily.prepare('2026-11-09', tmp_path / 'run', daily.load(daily.CONFIG))
    scope = daily.load(tmp_path / 'run/scope.json')
    prior = tmp_path / 'prior'; prior.mkdir()
    android = {'id':'android', 'ad_id':'a', 'app_name':'TizzChat: Craft Your World',
               'platform':'Android', 'app_id':'aiapp.tizzchat.chatbot', 'source_sha256':'a'*64}
    other = dict(android, id='other', ad_id='b', app_name='Emochi: Chat With Character', app_id='com.flow.mobile')
    supplement = dict(android, id='supplement', ad_id='c')
    def evidence(prefix, items):
        selection = {'target_date':'2026-11-08','selected_count':len(items),'items':items}
        validation = {'status':'passed','remote_records':len(items),
                      'files':[{'id':x['id'],'local_source_sha256':x['source_sha256']} for x in items]}
        sp, vp = prior / (prefix+'selection.json'), prior / (prefix+'validation.json')
        daily.save(sp,selection); daily.save(vp,validation)
        return {'selection_path':sp.name,'selection_sha256':hashlib.sha256(sp.read_bytes()).hexdigest(),
                'validation_path':vp.name,'validation_sha256':hashlib.sha256(vp.read_bytes()).hexdigest()}
    original = evidence('', [android, other]); extra = evidence('extra-', [supplement])
    daily.save(prior / 'sync-receipt.json', {'status':'complete','target_date':'2026-11-08','verified':2,
        'validation_path':original['validation_path'],'validation_sha256':original['validation_sha256']})
    daily.save(prior / 'delivered-supplements.json', {'items':[extra]})
    current = {'app':'Tizz: Craft Your World','os':'iOS','app_id':'6768571224'}
    assert load_delivered_history(prior, current=current, scope=scope) == [android, supplement]
    old = dict(scope, previous_day_template_dedupe=policy_for(DELIVERED_VERSION))
    assert load_delivered_history(prior, current=current, scope=old) == []
    reviewed = [dict(r, template_key='confirmed-script',estimate_number=i+1) for i,r in enumerate([android, supplement])]
    kept,removed = representatives([dict(current,id='ios',ad_id='i',template_key='confirmed-script',estimate_number=0), *reviewed], scope=scope)
    assert [r['id'] for r in kept] == ['supplement'] and removed == {'android':'supplement','ios':'supplement'}
    prompt = (tmp_path / 'run/handoff-task.md').read_text()
    assert 'load_delivered_history(前日目录, current=row, scope=scope)' in prompt
    assert '完整已审核模板库' not in prompt
    assert '同产品、同系统' not in prompt
