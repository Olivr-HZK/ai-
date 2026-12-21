import copy
import pytest
from ua_workflows import social_chat_browser_daily as daily, social_chat_meme_style as meme
from ua_workflows.social_chat_content_policy import PLUGIN_COMPANION, PLUGIN_FEEDBACK, policy_for, validate_review
from ua_workflows.social_chat_style_tags import style_policy, validate_style


def review(presence='absent', subject='male', decision='keep'):
    return {'review_policy':PLUGIN_FEEDBACK,'decision':decision,'checks':{
        'real_person_presence':presence,'primary_subject':subject,
        'male_character_display':'yes','female_oriented_appeal':'yes','real_person_talking_head':'absent'}}


@pytest.mark.parametrize('presence,subject,decision',[
    ('present','male','exclude'),('present','female','exclude'),
    ('absent','female','exclude'),('absent','male','keep'),
    ('uncertain','male','review'),('absent','mixed','review'),
])
def test_new_plugin_feedback_checks_people_and_primary_subject(presence,subject,decision):
    assert validate_review({'content_review_policy':policy_for(PLUGIN_FEEDBACK)},review(presence,subject,decision))


def test_no_speech_does_not_certify_no_real_people():
    r=review();r['checks'].pop('real_person_presence')
    with pytest.raises(ValueError,match='presence'):validate_review({'content_review_policy':policy_for(PLUGIN_FEEDBACK)},r)
    with pytest.raises(ValueError,match='disagree'):validate_review({'content_review_policy':policy_for(PLUGIN_FEEDBACK)},review('present','male','keep'))


def test_new_scopes_pin_feedback_but_existing_scopes_keep_their_policy(tmp_path):
    config=daily.load(daily.CONFIG);old=copy.deepcopy(config)
    old['plugin_handoff']['content_review_policy']=policy_for(PLUGIN_COMPANION)
    old['style_tagging'] = style_policy()
    old_dir=tmp_path/'old';daily.prepare('2026-11-03',old_dir,old)
    before=(old_dir/'scope.json').read_bytes();daily.prepare('2026-11-03',old_dir,config)
    assert (old_dir/'scope.json').read_bytes()==before
    new_dir=tmp_path/'new';daily.prepare('2026-11-04',new_dir,config)
    scope = daily.load(new_dir/'scope.json')
    assert scope['content_review_policy'] == policy_for(meme.CONTENT_VERSION)
    assert scope['style_tagging'] == style_policy(meme.STYLE_VERSION)
    task=(new_dir/'handoff-task.md').read_text()
    assert '不要求恋爱或陪伴剧情' in task
    assert '--meme-cover-review' in task and 'R0617' in task
    assert '非口播真人恋爱剧情可保留' not in task


@pytest.mark.parametrize('subject', ['none', 'female', 'mixed'])
def test_evidence_backed_meme_format_bypasses_subject_only(subject):
    scope = {'content_review_policy': policy_for(meme.CONTENT_VERSION), 'style_tagging': style_policy(meme.STYLE_VERSION)}
    r = review(subject=subject)
    r.update(review_policy=meme.CONTENT_VERSION, meme_reason='2秒多行App名称对应挤压对比',
             style_tags=[meme.LABEL], style_tagging_version=meme.STYLE_VERSION, style_reason='App对比梗')
    r['checks'].update(meme_format='match', male_character_display='no', female_oriented_appeal='no')
    assert validate_review(scope, r)
    assert validate_style(scope, r) == [meme.LABEL]
    no_evidence = copy.deepcopy(r)
    no_evidence.pop('meme_reason')
    with pytest.raises(ValueError, match='visual reason'):
        validate_review(scope, no_evidence)
    with pytest.raises(ValueError, match='standalone'):
        validate_review(scope, {**r, 'style_tags': [meme.LABEL, '混合风格']})
    for presence in ('present', 'uncertain'):
        bad = copy.deepcopy(r)
        bad['checks']['real_person_presence'] = presence
        with pytest.raises(ValueError, match='decision disagree'):
            validate_review(scope, bad)
    r['checks']['meme_format'] = 'no_match'
    with pytest.raises(ValueError, match='decision disagree'):
        validate_review(scope, r)


@pytest.mark.parametrize('appeal', ['yes', 'no', 'uncertain'])
@pytest.mark.parametrize('display,subject,presence,decision', [
    ('yes', 'male', 'absent', 'keep'),
    ('no', 'male', 'absent', 'exclude'),
    ('uncertain', 'male', 'absent', 'review'),
    ('yes', 'female', 'absent', 'exclude'),
    ('yes', 'none', 'absent', 'exclude'),
    ('yes', 'mixed', 'absent', 'review'),
    ('yes', 'male', 'present', 'exclude'),
    ('yes', 'male', 'uncertain', 'review'),
])
def test_appeal_is_evidence_only_in_new_daily_and_weekly_reviews(appeal, display, subject, presence, decision):
    from ua_workflows.social_chat_content_policy import MALE_DISPLAY
    for version in (meme.CONTENT_VERSION, MALE_DISPLAY):
        scope = {'content_review_policy': policy_for(version)}
        assert scope['content_review_policy']['female_oriented_appeal'] == 'record_only'
        r = review(presence, subject, decision)
        r['review_policy'] = version
        r['checks'].update(male_character_display=display, female_oriented_appeal=appeal, meme_format='no_match')
        assert validate_review(scope, r)
        with pytest.raises(ValueError, match='disagree'):
            validate_review(scope, {**r, 'decision': 'exclude' if decision == 'keep' else 'keep'})


def test_no_romance_keeps_male_display_without_rewriting_frozen_v3(tmp_path):
    config = daily.load(daily.CONFIG)
    old = copy.deepcopy(config)
    old['plugin_handoff']['content_review_policy'] = policy_for(meme.LEGACY_CONTENT_VERSION)
    daily.prepare('2026-12-20', tmp_path, old)
    before = (tmp_path / 'scope.json').read_bytes()
    daily.prepare('2026-12-20', tmp_path, config)
    assert (tmp_path / 'scope.json').read_bytes() == before
    r = review(decision='exclude')
    r['checks'].update(female_oriented_appeal='no', meme_format='no_match')
    for version in (PLUGIN_FEEDBACK, meme.LEGACY_CONTENT_VERSION):
        r['review_policy'] = version
        assert policy_for(version)['female_oriented_appeal'] == 'required'
        assert validate_review({'content_review_policy': policy_for(version)}, r)
    r.update(review_policy=meme.CONTENT_VERSION, decision='keep')
    frozen = daily.load(tmp_path / 'scope.json')['content_review_policy']
    with pytest.raises(ValueError, match='explicitly use'):
        validate_review({'content_review_policy': frozen}, r)
    scope = {'content_review_policy': policy_for(meme.CONTENT_VERSION)}
    assert validate_review(scope, r)
    del r['checks']['female_oriented_appeal']
    with pytest.raises(ValueError, match='required'):
        validate_review(scope, r)
