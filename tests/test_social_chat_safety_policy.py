import copy
import hashlib
import json

import pytest
from PIL import Image

from ua_workflows import social_chat_browser_daily as daily
from ua_workflows import social_chat_content_policy as content


def reviewed(sha='a' * 64, **changes):
    checks = {'real_person_presence':'absent', 'primary_subject':'male',
              'male_character_display':'yes', 'female_oriented_appeal':'yes',
              'nudity':'absent', 'bdsm':'absent', 'minor_related':'absent',
              'sexualized_content':'absent', 'warm_wholesome':'yes'}
    checks.update(changes)
    return {'review_policy':content.PLUGIN_FEEDBACK, 'content_safety_policy_version':content.WARM_WHOLESOME,
            'decision':'keep', 'checks':checks, 'safety_source_sha256s':[sha],
            'content_safety_evidence':{k:'Observed original image/text and adult character context: '+k
                                       for k in content.SAFETY_CHECKS}, 'reason':'Reviewed warm adult companionship'}


def scoped():
    return {'content_review_policy':content.policy_for(content.PLUGIN_FEEDBACK),
            'content_safety_policy':content.safety_policy_for()}


@pytest.mark.parametrize('check', content.SAFETY_CHECKS)
@pytest.mark.parametrize('state', ['exclude', 'review'])
def test_restricted_or_uncertain_material_cannot_keep(check, state):
    value = ('no' if check == 'warm_wholesome' else 'present') if state == 'exclude' else 'uncertain'
    row = reviewed(**{check:value}); row['decision'] = state
    assert content.validate_review(scoped(),row)
    row['decision'] = 'keep'
    with pytest.raises(ValueError,match='disagree'):
        content.validate_review(scoped(),row)
    with pytest.raises(ValueError,match='Only confirmed'):
        content.require_safe_admission(content.safety_policy_for(),row,['a'*64])


@pytest.mark.parametrize('character', ['young Harry', 'young Draco', 'nonsexual school-age character'])
def test_underage_content_is_excluded_even_when_wholesome(character):
    row=reviewed(minor_related='present');row['decision']='exclude'
    row['content_safety_evidence']['minor_related']='Observed underage version: '+character
    assert content.validate_review(scoped(),row)


def test_warm_adult_review_does_not_override_existing_subject_rules():
    assert content.validate_review(scoped(),reviewed())
    for changes in [{'real_person_presence':'present'},{'primary_subject':'female'},
                    {'female_oriented_appeal':'no'}]:
        row=reviewed(**changes)
        with pytest.raises(ValueError,match='disagree'):content.validate_review(scoped(),row)
        with pytest.raises(ValueError,match='disagree'):
            content.require_safe_admission(content.safety_policy_for(),row,['a'*64])
        row['decision']='exclude';assert content.validate_review(scoped(),row)


@pytest.mark.parametrize('missing', ['checks','evidence','source','version'])
def test_unreviewed_missing_or_unbound_evidence_is_rejected(missing):
    row=reviewed()
    if missing=='checks':row['checks'].pop('minor_related')
    elif missing=='evidence':row['content_safety_evidence']['bdsm']=' '
    elif missing=='source':row['safety_source_sha256s']=[]
    else:row.pop('content_safety_policy_version')
    with pytest.raises(ValueError):content.validate_review(scoped(),row)


def test_source_binding_covers_every_original_and_preserves_legacy_review():
    row=reviewed();scope=scoped();legacy=copy.deepcopy(scope);legacy.pop('content_safety_policy')
    old={'review_policy':content.PLUGIN_FEEDBACK,'decision':'keep','checks':{
        'real_person_presence':'absent','primary_subject':'male','male_character_display':'yes','female_oriented_appeal':'yes'}}
    assert content.validate_review(legacy,old)
    with pytest.raises(ValueError):content.validate_review(scope,old)
    row['safety_source_sha256s'].append('b'*64)
    assert content.require_safe_admission(content.safety_policy_for(),row,['a'*64,'b'*64])
    assert content.require_safe_admission(content.safety_policy_for(),row,['a'*64],allow_subset=True)
    for expected in [['a'*64],['c'*64]]:
        with pytest.raises(ValueError,match='SHA256 mismatch'):
            content.require_safe_admission(content.safety_policy_for(),row,expected)


def test_new_scopes_pin_safety_and_historical_scope_bytes_remain_unchanged(tmp_path):
    cfg=daily.load(daily.CONFIG);old=copy.deepcopy(cfg);old.pop('content_safety_policy')
    daily.prepare('2026-12-01',tmp_path/'old',old)
    before=(tmp_path/'old/scope.json').read_bytes()
    daily.prepare('2026-12-01',tmp_path/'old',cfg)
    assert (tmp_path/'old/scope.json').read_bytes()==before
    daily.prepare('2026-12-02',tmp_path/'new',cfg)
    assert daily.load(tmp_path/'new/scope.json')['content_safety_policy']==content.safety_policy_for(content.USAGE_RISK_WITH_WATERMARK)
    prompt=(tmp_path/'new/handoff-task.md').read_text()
    for word in ['BDSM','小哈利','小马尔福','温暖清水','safety_source_sha256s','dynamic_watermark']:
        assert word in prompt


def test_media_preflight_hashes_actual_original_and_never_edits_selection(tmp_path):
    path=tmp_path/'source.png';Image.new('RGB',(12,18),'blue').save(path)
    sha=hashlib.sha256(path.read_bytes()).hexdigest()
    row={'source_sha256':sha,'local_source':str(path),'review':reviewed(sha)}
    row['review']['content_safety_policy_version'] = content.USAGE_RISK_WITH_WATERMARK
    row['review']['checks']['dynamic_watermark'] = 'present'
    row['review']['content_safety_evidence']['dynamic_watermark'] = '合成样例的水印从 0s 左上在 1s 跳到右下'
    selection={'target_date':'2026-12-02','items':[row]}
    daily.save(tmp_path/'selection.json',selection);before=(tmp_path/'selection.json').read_bytes()
    output=tmp_path/'preflight.json'
    args=['--run-dir',str(tmp_path),'--output',str(output)]
    assert content.main(args)==0
    assert daily.load(output)['business_requests_sent'] is False
    assert daily.load(output)['usage_risk_fields'][0]['fields'] == {'使用风险': '高'}
    path.write_bytes(b'changed original')
    assert content.main(args)==1 and daily.load(output)['status']=='failed'
    assert (tmp_path/'selection.json').read_bytes()==before


def test_cached_token_cannot_bypass_current_review(tmp_path,monkeypatch):
    from ua_workflows import social_chat_mixed_delivery as delivery
    path=tmp_path/'source.png';Image.new('RGB',(12,18),'blue').save(path)
    sha=delivery.window.sha(path);cfg={'feishu':{'app_token':'isolated'},'content_safety_policy':content.safety_policy_for()}
    calls=[]
    monkeypatch.setattr(delivery,'upload',lambda *a:calls.append(a) or 'token')
    cache={}
    def upload(review):return delivery.upload_selected(None,cfg,path,target_date='2026-12-02',sequence=1,
        advertiser='Test',source_sha256=sha,cache=cache,review=review)
    with pytest.raises(ValueError):upload(None)
    assert cache=={} and calls==[]
    assert upload(reviewed(sha))['file_token']=='token' and len(calls)==1
    for change in [{'nudity':'present'},{'bdsm':'present'},{'minor_related':'uncertain'}]:
        with pytest.raises(ValueError):upload(reviewed(sha,**change))
    assert len(calls)==1


def test_attachment_upload_gate_runs_before_creating_intent_or_reusing_token(tmp_path,monkeypatch):
    from ua_workflows import afizzy_attachment as attachment
    path=tmp_path/'source.png';Image.new('RGB',(12,18),'blue').save(path)
    sha=attachment.sha(path);cfg={'feishu':{'app_token':'isolated','table_id':'table'},
                                'content_safety_policy':content.safety_policy_for()}
    calls=[];monkeypatch.setattr(attachment,'upload_media',lambda *a,**kw:calls.append(a) or {'file_token':'token','code':0})
    receipt=tmp_path/'journal/upload.json'
    def upload(review):return attachment.upload_for_ingestion(None,cfg,path,source_sha256=sha,name='source.png',
        unique_key='key',receipt_path=receipt,variants_dir=tmp_path/'variants',review=review)
    with pytest.raises(ValueError):upload(None)
    assert not receipt.exists() and not calls
    assert upload(reviewed(sha))['status']=='uploaded'
    with pytest.raises(ValueError):upload(reviewed(sha,minor_related='present'))
    assert len(calls)==1 and daily.load(receipt)['status']=='uploaded'


def test_mixed_sync_rejects_before_any_cloud_or_schema_call(tmp_path,monkeypatch):
    from ua_workflows import social_chat_mixed_delivery as delivery
    monkeypatch.setattr(delivery.window,'select',lambda *a:{'items':[{'source_sha256':'a'*64,'review':reviewed(bdsm='present')}]})
    class ForbiddenClient:
        def listing(self,*a):raise AssertionError('Remote API must not run')
    with pytest.raises(ValueError,match='Only confirmed'):
        delivery.sync(tmp_path,{'content_safety_policy':content.safety_policy_for()},ForbiddenClient(),apply=True)
    assert not (tmp_path/'feishu-payload.json').exists()


def test_packaging_requires_every_original_image_to_be_safety_reviewed(tmp_path):
    from test_social_chat_selected_package import fixture
    from ua_workflows.social_chat_selected_package import package_selection
    selection=fixture(tmp_path)
    daily.save(tmp_path/'scope.json',{'content_safety_policy':content.safety_policy_for()})
    for row in selection['items']:
        hashes=[f['sha256'] for f in row['image_files']] if row.get('image_files') else [row['source_sha256']]
        row['review']=reviewed(hashes[0]);row['review']['safety_source_sha256s']=hashes
    package=package_selection(tmp_path,selection)
    original=hashlib.sha256(open(package['path'],'rb').read()).hexdigest()
    selection['items'][1]['review']['safety_source_sha256s'].pop()
    with pytest.raises(ValueError,match='SHA256 mismatch'):package_selection(tmp_path,selection)
    assert hashlib.sha256(open(package['path'],'rb').read()).hexdigest()==original


@pytest.mark.parametrize(('changes', 'level'), [
    ({'nudity': 'present'}, '高'),
    ({'bdsm': 'present', 'minor_related': 'uncertain'}, '高'),
    ({'minor_related': 'present'}, '高'),
    ({'sexualized_content': 'uncertain'}, '中'),
    ({'warm_wholesome': 'no'}, '中'),
    ({}, '低'),
])
def test_usage_risk_label_does_not_change_admission(changes, level):
    policy = content.safety_policy_for(content.USAGE_RISK_LABEL)
    row = reviewed(**changes)
    row['content_safety_policy_version'] = content.USAGE_RISK_LABEL
    selected = {'review': row, 'source_sha256': 'a' * 64}
    assert content.usage_risk_fields(policy, selected) == {'使用风险': level}
    assert content.validate_selection_safety(policy, {'items': [selected]})
    row['checks']['real_person_presence'] = 'present'
    with pytest.raises(ValueError, match='disagree'):
        content.usage_risk_fields(policy, selected)


def test_usage_risk_option_names_are_verified():
    field = {'field_name': '使用风险', 'type': 3,
             'property': {'options': [{'name': name} for name in ('低', '中', '高')]}}
    assert content.resolve_usage_risk_field([field]) == field
    field['property']['options'].append({'name': '待核'})
    with pytest.raises(ValueError, match='options'):
        content.resolve_usage_risk_field([field])


@pytest.mark.parametrize(('watermark', 'tone', 'level'), [
    ('present', 'yes', '高'),
    ('present', 'uncertain', '高'),
    ('uncertain', 'yes', '中'),
    ('absent', 'yes', '低'),
])
def test_watermark_sets_risk_without_changing_selection(watermark, tone, level):
    policy = content.safety_policy_for(content.USAGE_RISK_WITH_WATERMARK)
    review = reviewed(dynamic_watermark=watermark, warm_wholesome=tone)
    review['content_safety_policy_version'] = policy['version']
    review['content_safety_evidence']['dynamic_watermark'] = '查看原片时间点并记录水印位置'
    item = {'review': review, 'source_sha256': 'a' * 64}
    assert content.usage_risk_fields(policy, item) == {'使用风险': level}
    assert content.validate_selection_safety(policy, {'items': [item]})
    review['checks'].pop('dynamic_watermark')
    with pytest.raises(ValueError, match='dynamic_watermark'):
        content.usage_risk_fields(policy, item)
