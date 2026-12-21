"""Evidence contract for the user's app-comparison meme format."""
from collections import Counter

LEGACY_CONTENT_VERSION = 'male-display-female-oriented-meme-v3'
CONTENT_VERSION = 'male-display-meme-v4'
CONTENT_VERSIONS = (LEGACY_CONTENT_VERSION, CONTENT_VERSION)
STYLE_VERSION = 'character-style-v3'
LABEL = '色情meme'
STYLE_FIELD = '风格标签'
STYLE_FIELD_ID = 'fld8kXWgtX'
OUTCOMES = ('match', 'no_match', 'uncertain')

REVIEW_GUIDE = '''先辨认用户指定的「色情meme」格式。参照 R0617 的三格 App 功能与挤压画面对照、R0605 的分组 App 图标与压物片段、R0624 用冰淇淋比喻不同 App 体验的列表、R0056 的 c.ai／Whispy 双列变形动画加漫画反应。用实际图标或对照文案，以及被拿来比喻/形成反差的画面或 meme 反应确认。名为「色情meme」不要求裸露或性行为；普通 App 功能演示、单独解压画面、仅有片尾品牌或普通性化剧情不能据此打标。
逐条记录 checks.meme_format=match/no_match/uncertain，match/uncertain 写 meme_reason，包含实际版式、品牌对照和素材画面时间点。明确无真人角色且格式确认后，即使没有男性主体、男性展示或女频剧情也保留；实际主体检查按画面记录，不伪填男性。格式证据不足且达不到一般准入则待核。确认保留的格式项仅写 style_tags=["色情meme"]、style_tagging_version=character-style-v3，并写 style_reason。使用风险仍按实际画面独立核定。
本类仍核对原尺寸、明确重投、媒体证据和实际重复。相同网格、对比结构或混合风格不能当作同模板；品牌/卖点、对比镜头或关键段落实质不同的变体保留。'''

COVER_GUIDE = '''新 scope 的 CLIP 主队列另带 meme_cover_review。第一次 pre-review 会输出 meme_cover_review_queue，其中是拟被日内/跨日封面去重剔除的素材。逐一快看代理图，疑似 App 对比梗或无法排除时对照真实原视频/图。保存复核 JSON {"items":[{"id":"队列ID","status":"match/no_match/uncertain","source_sha256s":["队列原件SHA256"],"reason":"实际画面依据"}]}；每条都有状态，match/uncertain 必须写依据。将文件用 --meme-cover-review 传给同一次 pre-review 命令。match/uncertain 恢复进六帧或原图联合审核，no_match 沿原封面决定。直到 plan.meme_cover_review.status=reviewed 再做正式入选；恢复仅代表待审核。确实重复仍在联合审核比对真实媒体，前日仅用独立核验已入表原件及已核验补入项。'''


def outcome(review):
    checks = review.get('checks')
    value = checks.get('meme_format') if isinstance(checks, dict) else None
    if value not in OUTCOMES:
        raise ValueError('Explicit meme_format review is required')
    if value != 'no_match':
        reason = review.get('meme_reason')
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError('Meme review requires an actual visual reason')
    return value


def validate_style_contract(review):
    matched = outcome(review) == 'match'
    tags = review.get('style_tags') or []
    if review.get('decision') == 'keep' and matched:
        reason = review.get('style_reason')
        if (tags != [LABEL] or review.get('style_tagging_version') != STYLE_VERSION
                or not isinstance(reason, str) or not reason.strip()):
            raise ValueError('Confirmed meme format requires its standalone style tag and visual reason')
    elif isinstance(tags, list) and LABEL in tags:
        raise ValueError('Meme style tag requires confirmed format and keep decision')


def resolve_field(schema):
    matches = [f for f in schema if f.get('field_id') == STYLE_FIELD_ID]
    if len(matches) != 1 or matches[0].get('field_name') != STYLE_FIELD or matches[0].get('type') != 4:
        raise ValueError('Expected existing 风格标签 multi-select field')
    options = (matches[0].get('property') or {}).get('options', [])
    if sum(x.get('name') == LABEL for x in options) != 1:
        raise ValueError('Expected one 色情meme option in the existing 风格标签 field')
    return matches[0]


def cover_review(candidates, reviewed):
    """Bind each triage result to the current cover-removed originals."""
    if reviewed is None:
        return {'status': 'pending' if candidates else 'reviewed', 'candidate_count': len(candidates)}, {}
    items = reviewed.get('items') if isinstance(reviewed, dict) else None
    if not isinstance(items, list):
        raise ValueError('Meme cover review requires an items array')
    outcomes = {}
    for item in items:
        if not isinstance(item, dict) or not isinstance(item.get('id'), str):
            raise ValueError('Meme cover review item must have an ID')
        row_id = item['id']
        if row_id not in candidates or row_id in outcomes or item.get('status') not in OUTCOMES:
            raise ValueError('Unexpected or duplicate meme cover review ID/status: ' + row_id)
        expected = [entry['sha256'] for entry in candidates[row_id]['sources']]
        if not expected or item.get('source_sha256s') != expected:
            raise ValueError('Meme cover review source SHA256 mismatch: ' + row_id)
        reason = item.get('reason')
        if item['status'] != 'no_match' and (not isinstance(reason, str) or not reason.strip()):
            raise ValueError('Meme cover review requires a visual reason: ' + row_id)
        outcomes[row_id] = item
    if outcomes.keys() != candidates.keys():
        raise ValueError('Meme cover review must cover every cover-removed candidate')
    return {'status': 'reviewed', 'candidate_count': len(candidates),
            'counts': dict(Counter(item['status'] for item in items))}, outcomes
