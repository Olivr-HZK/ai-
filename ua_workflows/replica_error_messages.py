"""Human-readable failure explanations; original diagnostics stay in run journals."""
import json
import re


STAGES = {
    'swap': '换人视频生成', 'analysis': '视频分析', 'portrait': '人物参考图上传',
    'upload': '原视频上传', 'source': '原素材读取', 'logo': 'Logo替换',
    'translation': '口播翻译', 'image': '图片生成', 'assembly': '视频拼接',
    'download': '成品下载', 'delivery': '成品回填', 'validation': '需求校验',
    'query': '任务状态查询', 'processing': '复刻处理',
}


def error_text(value):
    """Read only current errors, never historical events or successful results."""
    if isinstance(value, BaseException):
        payload = getattr(value, 'payload', None)
        return error_text(payload) if payload is not None else ' '.join(
            str(v) for v in (getattr(value, 'code', ''), str(value)) if v)
    if isinstance(value, dict):
        parts = [error_text(value[k]) for k in ('error', 'message', 'code') if value.get(k)]
        for key in ('job', 'step_errors'):
            child = value.get(key)
            if isinstance(child, dict):
                if key == 'step_errors':
                    parts.extend(error_text(v) for v in child.values()
                                 if isinstance(v, dict) and not v.get('dismissed'))
                else:
                    parts.append(error_text(child))
        parts.extend(error_text(v) for v in value.get('results', [])
                     if isinstance(v, dict) and (v.get('ok') is False or v.get('step_state') == 'error'))
        return ' '.join(p for p in parts if p)
    if isinstance(value, list):
        return ' '.join(error_text(v) for v in value)
    text = str(value or '')
    if text.lstrip().startswith(('{', '[')):
        try:
            return error_text(json.loads(text))
        except (ValueError, RecursionError):
            pass
    return text


def command_stage(args):
    command = args[0]
    if command == 'status':
        if '--wait-for' in args:
            return args[args.index('--wait-for') + 1]
        return 'query'
    return {'translate': 'translation', 'assemble': 'assembly'}.get(command, command)


def is_audio_copyright_rejection(error):
    message = error_text(error).lower()
    return (('output audio' in message and 'copyright restrictions' in message)
            or '输出音频可能涉及版权' in message or '音频版权' in message)


class CommandFailure(RuntimeError):
    def __init__(self, args, payload, diagnostic_path):
        self.payload, self.stage = payload, command_stage(args)
        self.diagnostic_path = str(diagnostic_path)
        # Preserve machine codes for existing admission/recovery checks.
        super().__init__(error_text(payload) or 'CLI未返回可解析的错误原因')


def progress_stage(value):
    stage = value.get('stage', '')
    if stage in {'upload_unknown', 'queued', 'source_ready'}:
        return 'upload'
    if stage == 'source_failed':
        return 'source'
    if stage == 'uploaded':
        return 'analysis'
    if stage in {'logo_submitting', 'logo_accepted', 'logo_unknown'}:
        return 'logo'
    if stage.startswith('translation'):
        return 'translation'
    if stage.startswith('image'):
        return 'image'
    if stage in {'attachment_unknown', 'write_unknown', 'write_intent', 'feishu_uploaded'}:
        return 'delivery'
    return 'processing'


def _explanation(error, *, stage=None, trusted=False, pool=False, validation=False, rejected=False):
    """Explain the reported cause without treating provider claims as proven facts."""
    raw = error_text(error)
    low = raw.lower()
    stage = stage or getattr(error, 'stage', None) or 'processing'
    fallback = 'blocked' if validation else ('failed' if rejected else 'manual')
    has = lambda *parts: any(p in low for p in parts)

    # Unknown paid/write receipts take precedence over a speculative diagnosis.
    if has('原生成回执与当前任务不一致'):
        outcome, pool_stage = 'manual', 'swap'
        cause = '平台当前任务或生成票据与本行原回执不一致'
        action = '已停止处理，请核对本行原票据及平台任务'
    elif stage == 'upload' and has('result_unknown', 'upload_unknown', 'original upload cannot yet be confirmed'):
        outcome, pool_stage = 'manual', 'upload'
        if has('source upload receipt not found'):
            cause = '原视频上传是否成功尚未确认，Replica 查询原上传回执返回 404'
        else:
            cause = '原视频上传是否成功尚未确认，Replica 暂无可核验的回执或任务 ID'
        action = '请核对原上传请求 ID 和平台任务，请勿重复提交'
    elif has('upload_connect_timeout'):
        outcome, pool_stage = 'manual', 'upload'
        cause = '连接 Replica 时超时，原视频尚未上传'
        action = '请先检查 Mini 到 Replica 的连接，再沿原请求处理'
    elif has('result_unknown', 'upload_unknown', 'logo_unknown', 'write_unknown',
           'attachment_unknown', 'portrait_unknown', 'image_unknown', '回执未知',
           '回执待核对', '回执不匹配', '回执与当前任务不一致', '未知回执',
           'write could not be confirmed', 'write not confirmed', 'upload receipt unknown',
           'interrupted attachment upload', '上次附件上传结果未知', '上次成品写表结果未知'):
        outcome, pool_stage = 'manual', 'processing'
        cause = '上次请求或写入是否成功尚未确认'
        action = '保留原任务和成品，仅核对原回执，请勿重复提交'
    elif has('swap_download_exhausted'):
        outcome, pool_stage = 'manual', 'download'
        cause = '平台已生成，四次读取原成品均遇到网络或服务中断'
        action = '连接恢复后选择「继续执行」，系统会核对原票据并取回成品'
    elif has('生成完成时任务回执或角色图已变化', '历史片段缺少本行生成回执'):
        outcome, pool_stage = 'manual', 'swap'
        cause = '无法确认平台当前片段与本行生成票据、角色图一致'
        action = '已停止回填，请核对原任务及本行生成回执'
    elif has('translation_cta_failed'):
        outcome, pool_stage = 'manual', 'download'
        cause = '翻译视频已生成并保存，未能下载拼接所需的片尾'
        action = '选择「继续执行」可沿用原译制视频补接片尾'
    elif has('shared_swap_failure'):
        outcome, pool_stage = 'manual', 'swap'
        cause = '同一原视频的共享任务已报错，平台失败记录与本行的生成回执不匹配'
        action = '请核对共享任务，确认可用后选择「继续执行」按本行当前参考图处理'
    elif has('copyright restrictions') or is_audio_copyright_rejection(error):
        outcome, pool_stage = 'failed', 'swap'
        cause = '平台以“输出音频可能涉及版权限制”为由拒绝生成'
        action = '请核对相关音频，必要时调整素材后再决定是否重试'
    elif has('sensitive information', 'image_safety', 'safety_violations',
             'safety system', '敏感内容', '图片安全审核'):
        outcome, pool_stage = 'failed', 'portrait'
        cause = '平台的图片内容审核未通过'
        action = '请核对参考图和源视频画面，调整后再重试'
    elif has('api key', 'api_key', '密钥无效'):
        outcome, pool_stage = 'manual', 'processing'
        cause = '平台接口返回鉴权失败，提示接口密钥无效'
        action = '请先核对平台接口配置；确认恢复后再重试'
    elif has('fal.ai', '深度视频接口连接失败'):
        outcome, pool_stage = 'failed', 'swap'
        cause = '平台调用外部深度视频服务（fal.ai）连接超时或失败，原任务已结束'
        action = '请核对原任务后选择「继续执行」重新生成'
    elif has('task_busy', 'wait for the active task'):
        outcome, pool_stage = 'manual', 'swap'
        cause = '同一视频的上一条任务仍在处理，暂时不能替换参考图或启动下一条'
        action = '请等待原任务结束，由调度器依次处理，不要重复提交'
    elif has('没有音轨', '无音轨', 'output file does not contain any stream'):
        outcome, pool_stage = 'blocked', 'source'
        cause = '原视频没有可提取的音轨，平台无法继续处理音频'
        action = '请补充带音轨的原视频后继续执行'
    elif has('account_changed', 'account_mismatch', '账号不匹配', '账号与原断点不一致'):
        outcome, pool_stage = 'manual', 'processing'
        cause = '当前登录账号与原任务账号不一致'
        action = '请恢复原账号登录，再核对原任务'
    elif has('authentication_required', 'invalid access token', '99991663', 'authorized http session'):
        outcome, pool_stage = 'manual', 'processing'
        cause = '登录或接口凭证已失效，暂时无法继续访问服务'
        action = '请恢复对应服务的登录或凭证，再查询原任务'
    elif has('permission_denied', 'permission', 'bot has no availability', '230013', 'forbidden'):
        outcome, pool_stage = 'manual', 'processing'
        cause = '当前账号或机器人没有目标资源的访问权限'
        action = '请核对账号、表格及机器人的使用权限后继续'
    elif has('toomanyrequest', 'rate_limited', 'http 429', '限流'):
        outcome, pool_stage = 'manual', 'query'
        cause = '服务请求过多，暂时受到限流'
        action = '请稍后查询原任务，勿重复提交生成'
    elif has('read_failed', 'data not ready', '1254607', 'timeout', 'timed out',
             'connectionerror', 'connection error', 'temporarily unavailable', 'network',
             'temporarily_rejected', '网络', '连接中断'):
        outcome, pool_stage = 'manual', 'query'
        cause = '服务暂时不可访问，当前无法确认原任务的最新结果'
        action = '保留原任务，稍后继续查询，勿重新提交生成'
    elif has('no verified cta for the original speech language'):
        outcome, pool_stage = 'blocked', 'assembly'
        cause = '片尾素材库缺少与原口播同语言的 CTA'
        action = '请先补齐对应语言的片尾素材，再核对原任务'
    elif has('confirm the original speech language'):
        outcome, pool_stage = 'blocked', 'analysis'
        cause = '平台未确认原视频口播语言，无法选择同语言片尾'
        action = '请核对原任务的视频分析及口播语言'
    elif has('selected pink afizzy logo is unavailable'):
        outcome, pool_stage = 'manual', 'logo'
        cause = '当前 Replica 账号无法读取指定的粉色 A 品牌素材'
        action = '请核对品牌素材库和监听账号后继续'
    elif has('removal of the original cta', 'does not match the trim report'):
        outcome, pool_stage = 'manual', 'assembly'
        cause = '平台报告或成片未能确认旧品牌片尾已裁掉'
        action = '请先查看原任务的换Logo视频，确认片尾后再拼接'
    elif has('logo placement is uncertain'):
        outcome, pool_stage = 'manual', 'logo'
        cause = '平台无法确认粉色 A 是否已应用，暂缓补角标和拼接'
        action = '请查看原任务的换Logo视频，核对品牌和角标'
    elif has('ffmpeg', 'ffprobe', 'decode', '解码', '视频损坏', 'invalid_media'):
        outcome, pool_stage = 'manual', 'processing'
        cause = '本地媒体处理或视频完整性校验未通过'
        action = '请检查处理工具和视频文件；已有平台成品应优先恢复下载，不要直接重生成'
    elif has('sha', 'identity changed', '输入变化', '输入已变化', '需求已变化',
             '原附件已变化', '参考图已变化', '原视频变化', '需求参数已变化'):
        outcome, pool_stage = 'blocked', 'validation'
        cause = '当前原视频、参考图或需求参数与执行时的记录不一致'
        action = '请先核对本行输入与原任务，确认后再继续执行'
    elif trusted and re.search(r'[\u4e00-\u9fff]', raw) and not re.search(
            r'CLI 失败|Traceback|https?://|HTTP \d|[{}]|Request[ _]?[Ii][Dd]|[A-Za-z_]+Error', raw):
        # Our validation errors carry necessary details (positions/counts/genders).
        outcome, pool_stage = fallback, stage
        cause = raw.strip('；。 \n')[:400]
        action = ('请先核对原任务与本行记录，确认后再继续处理'
                  if has('回执', '禁止', '未知', '已有', '断点') else '请按上述要求补齐或修正本行信息后继续执行')
    else:
        outcome, pool_stage = fallback, stage
        cause = '未取得可确认的具体失败原因'
        action = '已保留原始日志和任务回执，请人工核对原任务后再决定是否重试'
    label = STAGES.get(pool_stage if pool else stage, '复刻处理')
    return outcome, f'{label}未完成：{cause}；{action}。'


def describe_error(error, *, stage=None, trusted=False):
    return _explanation(error, stage=stage, trusted=trusted)[1]


def pool_failure(error, *, validation=False, rejected=False):
    outcome, message = _explanation(error, stage='validation' if validation else None,
                                    pool=True, trusted=validation, validation=validation, rejected=rejected)
    status = {'manual': '需人工处理', 'blocked': '待补充信息', 'failed': '失败'}[outcome]
    return outcome, {'复刻状态': status, '执行说明': message}


def progress_error(value):
    # The durable stage alone must protect an unknown receipt, even if its error
    # text contains only a secondary network/provider error.
    error = value.get('error') or value.get('last_message') or ''
    stage = value.get('stage', '')
    if stage.endswith('_unknown'):
        error = stage + ' ' + error_text(error)
    return describe_error(error, stage=progress_stage(value), trusted=True)
