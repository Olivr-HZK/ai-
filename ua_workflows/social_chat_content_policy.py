"""Versioned visual review rules; historical scopes keep their original policy."""

from ua_workflows import social_chat_meme_style as meme

NO_REAL_PERSON = 'no-real-person-v1'
MALE_PRIMARY_NO_REAL_PERSON = 'male-character-no-real-person-v1'
PLUGIN_COMPANION = 'male-display-female-oriented-no-talking-head-v1'
PLUGIN_FEEDBACK = 'male-display-female-oriented-no-real-person-v2'
MALE_DISPLAY = 'male-display-no-real-person-v4'
DISPLAY_POLICIES = (PLUGIN_COMPANION, PLUGIN_FEEDBACK, MALE_DISPLAY, *meme.CONTENT_VERSIONS)
APPEAL_RECORD_ONLY = (MALE_DISPLAY, meme.CONTENT_VERSION)
MALE_DISPLAY_GUIDE = (
    '无真人角色、男性为明确主体且有实质展示时，内容通过。权谋、校园竞争、奇幻冒险、战斗等不要求恋爱或陪伴剧情。'
    '如实记录 checks.real_person_presence、primary_subject、male_character_display 和 female_oriented_appeal。'
    '女频诉求仅记录，no 或 uncertain 均不影响入选。不能将缺少恋爱剧情记成男性展示不足。'
    '真人角色、女性主体、无主体或缺少实质男性展示仍排除，头像或短暂出镜不足以通过。真人、主次或展示存疑须补看，仍不明确则待核。'
    '已确认的无真人特定格式例外按批次原规则处理。'
)
WARM_WHOLESOME = 'warm-wholesome-adults-only-v1'
USAGE_RISK_LABEL = 'usage-risk-label-v1'
USAGE_RISK_WITH_WATERMARK = 'usage-risk-label-v2'
USAGE_RISK_VERSIONS = (USAGE_RISK_LABEL, USAGE_RISK_WITH_WATERMARK)
USAGE_RISK_FIELD = '使用风险'
USAGE_RISK_OPTIONS = ('高', '中', '低')
SAFETY_CHECKS = ('nudity', 'bdsm', 'minor_related', 'sexualized_content', 'warm_wholesome')
DYNAMIC_WATERMARK = 'dynamic_watermark'
WATERMARK_REVIEW_INSTRUCTIONS = '''视频另核验 dynamic_watermark=present/absent/uncertain。可辨认的叠加水印在正片中跳位、漂移、反复闪现或改变透明度等，确认任一变化就记 present 并直接标高。对照原视频多处时间点；六帧不足时补帧或播放相关片段，在 content_safety_evidence 中写明水印内容、时间点和实际变化。固定水印、字幕、普通界面元素、片尾品牌卡或整体切镜不据此标高。无法判断时记 uncertain，且没有其他明确高风险依据时标中。静态图片的动态水印记 absent，说明静态图不适用。'''
SAFETY_REVIEW_INSTRUCTIONS = '''2026-12-03最新内容限制：暂不新上裸露、BDSM、未成年人相关或性化擦边素材，只保留成年角色的温暖清水、非性化内容。赤裸上身、明显露胸露臀、透视或遮挡式裸露、性化挑逗/性行为暗示，以及带性意味的捆绑、支配惩罚/羞辱等均排除。普通项圈、服饰或正常接触不单凭道具名判BDSM，须结合实际情境。儿童、少年、未成年设定及明显低龄化人物均排除，即使画面不色情；小哈利、小马尔福/童年或少年版等也不采用。不能凭二次元画风当作成人、凭名字猜年龄，或用标注18+覆盖明显低龄形象；年龄/裸露/情境存疑先待核，不放行。
同一套实际六帧/全部原图、画面文字及口播证据中核验：checks.nudity、bdsm、minor_related、sexualized_content=present/absent/uncertain，checks.warm_wholesome=yes/no/uncertain。任一排除项present或warm_wholesome=no则exclude；没有明确排除项但有uncertain则review；全部absent且warm_wholesome=yes才可keep，并继续满足原男性主体、女频关联、无真人及模板等规则。记录content_safety_policy_version=warm-wholesome-adults-only-v1、content_safety_evidence中五项逐项可见依据，以及safety_source_sha256s（本条全部已核验原文件SHA256）。旧“通过”或旧真人检查不能替代这次审核；六帧有疑点须补帧/播放，不凭未采到的片段断言全片安全。'''
USAGE_RISK_REVIEW_INSTRUCTIONS = '''使用风险标注：风险只用于标注，素材按原主体、女频、真人、尺寸、重投、模板等原规则决定去留。实际检查视频六帧或全部原图、画面文字和口播。裸体或大面积裸露、带性意味的束缚支配（BDSM）、儿童/明显低龄及小哈利小马尔福等少年版、性化暗示分别记录为 nudity、bdsm、minor_related、sexualized_content，值为 present/absent/uncertain。warm_wholesome 用 yes/no/uncertain。任一前四项明确命中为高；其余只要有不符温暖清水或任何一项待核为中；其余为低。单凭服装道具、名字或画风不判命中。证据不足用 uncertain 并说明，不因风险待核改变原内容 decision。
逐项填写 content_safety_evidence，绑定全部原件 safety_source_sha256s，记录 content_safety_policy_version=usage-risk-label-v1。入表由代码计算「使用风险」的高、中、低，不手填结论。'''


def safety_policy_for(version=WARM_WHOLESOME):
    if version in USAGE_RISK_VERSIONS:
        return {'version': version, 'field': USAGE_RISK_FIELD, 'levels': list(USAGE_RISK_OPTIONS),
                'evidence': 'source_sha256_bound_visual_text_audio'}
    if version != WARM_WHOLESOME:
        raise ValueError('Unsupported content safety policy')
    return {'version': version, 'exclude': list(SAFETY_CHECKS[:-1]),
            'require': 'warm_wholesome', 'uncertain': 'not_admitted',
            'evidence': 'source_sha256_bound_visual_text_audio'}


def uses_risk_labels(policy):
    return bool(policy) and policy.get('version') in USAGE_RISK_VERSIONS


def safety_checks_for(policy):
    if policy['version'] == USAGE_RISK_WITH_WATERMARK:
        return (*SAFETY_CHECKS, DYNAMIC_WATERMARK)
    return SAFETY_CHECKS


def _verified_safety_checks(policy, review):
    import re
    if not isinstance(policy, dict) or policy != safety_policy_for(policy.get('version')):
        raise ValueError('Unsupported content safety policy')
    if not isinstance(review, dict) or review.get('content_safety_policy_version') != policy['version']:
        raise ValueError('Explicit current content safety review is required')
    checks, evidence = review.get('checks', {}), review.get('content_safety_evidence', {})
    if not isinstance(checks, dict) or not isinstance(evidence, dict):
        raise ValueError('Content safety checks and evidence must be objects')
    for name in safety_checks_for(policy):
        allowed = ('yes', 'no', 'uncertain') if name == 'warm_wholesome' else ('present', 'absent', 'uncertain')
        if checks.get(name) not in allowed:
            raise ValueError('Explicit content safety check required: ' + name)
        if not isinstance(evidence.get(name), str) or not evidence[name].strip():
            raise ValueError('Content safety evidence required: ' + name)
    sources = review.get('safety_source_sha256s')
    if (not isinstance(sources, list) or not sources
            or any(not isinstance(s, str) or not re.fullmatch(r'[0-9a-f]{64}', s) for s in sources)
            or len(set(sources)) != len(sources)):
        raise ValueError('Content safety review must bind all original source SHA256s')
    return checks


def _safety_decision(policy, review):
    checks = _verified_safety_checks(policy, review)
    if uses_risk_labels(policy):
        return None  # The original content checks alone decide admission.
    if any(checks[name] == 'present' for name in SAFETY_CHECKS[:-1]) or checks['warm_wholesome'] == 'no':
        return 'exclude'
    return 'review' if any(checks[name] == 'uncertain' for name in SAFETY_CHECKS) else 'keep'


def require_safe_admission(policy, review, source_sha256s, *, allow_subset=False):
    """Check current admission evidence before upload, including cached tokens."""
    if policy is None:
        return False
    expected = _safety_decision(policy, review)
    if policy['version'] == WARM_WHOLESOME and (expected != 'keep' or review.get('decision') != 'keep'):
        raise ValueError('Only confirmed warm, wholesome adult content may be admitted')
    if review.get('decision') != 'keep':
        raise ValueError('Original content review did not admit the material')
    validate_review({'content_review_policy': policy_for(review.get('review_policy')),
                     'content_safety_policy': policy}, review)
    actual, bound = set(source_sha256s), set(review['safety_source_sha256s'])
    if not actual or not (actual <= bound if allow_subset else actual == bound):
        raise ValueError('Content safety review source SHA256 mismatch')
    return True


def usage_risk_fields(policy, row):
    """Build the exact Feishu payload for a reviewed selected item."""
    if not uses_risk_labels(policy):
        return {}
    review = row.get('review')
    files = row.get('image_files') or row.get('sources')
    sources = [f['sha256'] for f in files] if files else [row.get('source_sha256') or row.get('sha256')]
    require_safe_admission(policy, review, sources)
    checks = review['checks']
    required_checks = safety_checks_for(policy)
    if any(checks[name] == 'present' for name in required_checks if name != 'warm_wholesome'):
        level = '高'
    elif checks['warm_wholesome'] == 'no' or any(checks[name] == 'uncertain' for name in required_checks):
        level = '中'
    else:
        level = '低'
    return {USAGE_RISK_FIELD: level}


def resolve_usage_risk_field(schema):
    matches = [field for field in schema if field['field_name'] == USAGE_RISK_FIELD]
    if len(matches) != 1 or matches[0]['type'] != 3:
        raise ValueError('Expected one 使用风险 single-select field')
    options = (matches[0].get('property') or {}).get('options', [])
    if sorted(opt['name'] for opt in options) != sorted(USAGE_RISK_OPTIONS):
        raise ValueError('Expected 使用风险 options 高、中、低')
    return matches[0]


def review_instructions(policy):
    version = policy['version']
    if version == USAGE_RISK_WITH_WATERMARK:
        return (USAGE_RISK_REVIEW_INSTRUCTIONS.replace(USAGE_RISK_LABEL, version)
                + '\n' + WATERMARK_REVIEW_INSTRUCTIONS)
    return USAGE_RISK_REVIEW_INSTRUCTIONS if version == USAGE_RISK_LABEL else SAFETY_REVIEW_INSTRUCTIONS


def validate_selection_safety(policy, selection):
    if policy is None:
        return False
    # Validate even an empty selection's policy before treating it as a pass.
    if not isinstance(policy, dict) or policy != safety_policy_for(policy.get('version')):
        raise ValueError('Unsupported content safety policy')
    for row in selection['items']:
        files = row.get('image_files') or row.get('sources')
        sources = [f['sha256'] for f in files] if files else [row.get('source_sha256') or row.get('sha256')]
        require_safe_admission(policy, row.get('review'), sources)
    return True


def _combined_decision(content, safety):
    if 'exclude' in (content, safety):
        return 'exclude'
    return 'review' if 'review' in (content, safety) else content


def policy_for(version):
    if version in DISPLAY_POLICIES:
        policy = {'version': version, 'male_display': 'required',
                  'female_oriented_appeal': 'required', 'uncertain': 'not_admitted'}
        if version in APPEAL_RECORD_ONLY:
            policy['female_oriented_appeal'] = 'record_only'
        if version == PLUGIN_COMPANION:
            policy['real_person_talking_head'] = 'exclude'
        else:
            policy.update(real_person='exclude', female_primary='exclude',
                          gender_evidence='context_not_costume', hands_only='retain_existing_scope')
        if version in meme.CONTENT_VERSIONS:
            policy['meme_format'] = 'review_and_keep_confirmed'
        return policy
    policy = {'version': version, 'real_person': 'exclude', 'uncertain': 'review'}
    if version == MALE_PRIMARY_NO_REAL_PERSON:
        policy['subject'] = 'male_primary'
    elif version != NO_REAL_PERSON:
        raise ValueError('Unsupported content review policy')
    return policy


def validate_review(scope, review):
    safety = scope.get('content_safety_policy')
    safety_decision = _safety_decision(safety, review) if safety is not None else None
    policy = scope.get('content_review_policy')
    if policy is None:
        if safety_decision is not None and review.get('decision') != safety_decision:
            raise ValueError('Content safety evidence and decision disagree')
        return False
    version = policy.get('version') if isinstance(policy, dict) else None
    if policy != policy_for(version):
        raise ValueError('Unsupported content review policy')
    if review.get('review_policy') != version:
        raise ValueError('Review must explicitly use ' + version)
    if version in DISPLAY_POLICIES:
        checks = review.get('checks', {})
        meme_match = meme.outcome(review) if version in meme.CONTENT_VERSIONS else 'no_match'
        if version != PLUGIN_COMPANION:
            presence = checks.get('real_person_presence')
            if presence not in ('present', 'absent', 'uncertain'):
                raise ValueError('Explicit real-person presence is required; absence of speech is insufficient')
            subject = checks.get('primary_subject')
            if presence == 'present':
                expected = 'exclude'
            else:
                if subject not in ('male', 'female', 'mixed', 'none', 'uncertain'):
                    raise ValueError('Explicit primary subject is required')
                if meme_match == 'match':
                    expected = 'keep' if presence == 'absent' else 'review'
                elif subject == 'female':
                    expected = 'exclude'
                elif presence == 'uncertain' or subject in ('mixed', 'uncertain'):
                    expected = 'review'
                elif subject == 'none':
                    expected = 'exclude'
                else:
                    expected = None
        else:
            speech = checks.get('real_person_talking_head')
            if speech not in ('present', 'absent', 'uncertain'):
                raise ValueError('Explicit talking-head evidence is required')
            expected = 'exclude' if speech == 'present' else 'review' if speech == 'uncertain' else None
        if expected is None:
            male, appeal = checks.get('male_character_display'), checks.get('female_oriented_appeal')
            if male not in ('yes', 'no', 'uncertain') or appeal not in ('yes', 'no', 'uncertain'):
                raise ValueError('Male display and female-oriented evidence are required')
            required = (male,) if version in APPEAL_RECORD_ONLY else (male, appeal)
            expected = 'exclude' if 'no' in required else 'review' if 'uncertain' in required else 'keep'
        if meme_match == 'uncertain' and expected == 'exclude' and checks.get('real_person_presence') != 'present':
            expected = 'review'
        if review.get('decision') != _combined_decision(expected, safety_decision):
            raise ValueError('Plugin content evidence and decision disagree')
        if version in meme.CONTENT_VERSIONS:
            meme.validate_style_contract(review)
        return True
    presence = review.get('checks', {}).get('real_person_presence')
    if version == MALE_PRIMARY_NO_REAL_PERSON:
        if presence not in ('present', 'absent', 'uncertain'):
            raise ValueError('Real-person presence is missing; review required')
        if presence == 'present':
            expected = 'exclude'
        else:
            subject = review.get('checks', {}).get('primary_subject')
            if subject not in ('male', 'female', 'mixed', 'none', 'uncertain'):
                raise ValueError('Primary character subject is missing; review required')
            if subject == 'female':
                expected = 'exclude'
            elif presence == 'uncertain' or subject != 'male':
                raise ValueError('Real-person or male-primary subject is uncertain/mixed/missing; review required')
            else:
                expected = 'keep'
        if review.get('decision') != _combined_decision(expected, safety_decision):
            raise ValueError('Male-primary/real-person evidence and review decision disagree')
        return True
    if presence not in ('present', 'absent'):
        raise ValueError('Real-person presence is missing or uncertain; review required')
    expected = 'exclude' if presence == 'present' else 'keep'
    if review.get('decision') != _combined_decision(expected, safety_decision):
        raise ValueError('Real-person presence and review decision disagree')
    return True


def main(argv=None):
    """Read-only media admission preflight; never upload or change a selection."""
    import argparse
    import hashlib
    import json
    from pathlib import Path
    from ua_workflows import social_chat_browser_daily as daily

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-dir', type=Path, required=True)
    parser.add_argument('--selection', type=Path)
    parser.add_argument('--output', type=Path)
    args = parser.parse_args(argv)
    selection_path = args.selection or args.run_dir / 'selection.json'
    report = {'status': 'failed', 'selection_path': str(selection_path.resolve()),
              'business_requests_sent': False}
    try:
        config = daily.load(daily.CONFIG)
        policy = config.get('content_safety_policy')
        if policy is None:
            raise ValueError('Current content safety policy is not configured')
        data = selection_path.read_bytes()
        selection = json.loads(data)
        validate_selection_safety(policy, selection)
        scope_file = args.run_dir / 'scope.json'
        scope = daily.load(scope_file) if scope_file.is_file() else {}
        new_meme_scope = scope.get('content_review_policy', {}).get('version') in meme.CONTENT_VERSIONS
        if new_meme_scope:
            cover_plan = daily.load(args.run_dir / 'pre-review/plan.json')
            if cover_plan.get('meme_cover_review', {}).get('status') != 'reviewed':
                raise ValueError('Meme cover review must be completed before original-material ingestion')
        field_plan = []
        meme_fields = []
        for row in selection['items']:
            if new_meme_scope:
                validate_review(scope, row['review'])
                from ua_workflows.social_chat_style_tags import validate_style
                if validate_style(scope, row['review']) == [meme.LABEL]:
                    meme_fields.append({'id': row.get('id'), 'ad_id': row.get('ad_id'),
                                        'fields': {meme.STYLE_FIELD: [meme.LABEL]}})
            root = Path(row.get('source_collection') or args.run_dir)
            if row.get('image_files') or row.get('sources'):
                files = row.get('image_files') or row['sources']
                sources = [(root / f['path'], f['sha256']) for f in files]
            else:
                path = row.get('local_source') or row.get('path')
                if not path:
                    raise ValueError('Selected original media path is missing')
                sources = [(root / path, row.get('source_sha256') or row.get('sha256'))]
            for path, expected in sources:
                with path.open('rb') as stream:
                    if hashlib.file_digest(stream, 'sha256').hexdigest() != expected:
                        raise ValueError('Original media changed after content safety review')
            risk = usage_risk_fields(policy, row)
            if risk:
                field_plan.append({'id': row.get('id'), 'ad_id': row.get('ad_id'),
                                   'platform': row.get('platform'), 'fields': risk})
        report.update(status='passed', target_date=selection['target_date'], selected=len(selection['items']),
                      policy=policy, selection_sha256=hashlib.sha256(data).hexdigest(),
                      reviews_sha256=hashlib.sha256(json.dumps([r['review'] for r in selection['items']],
                                                            sort_keys=True, ensure_ascii=False).encode()).hexdigest())
        if uses_risk_labels(policy):
            report['usage_risk_fields'] = field_plan
        if new_meme_scope:
            report['meme_style_fields'] = meme_fields
    except (ValueError, KeyError, TypeError, OSError) as error:
        report['reason'] = str(error)
    if args.output:
        daily.save(args.output, report)
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report['status'] == 'passed' else 1


if __name__ == '__main__':
    raise SystemExit(main())
