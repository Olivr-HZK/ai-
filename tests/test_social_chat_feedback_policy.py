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
