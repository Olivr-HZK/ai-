"""需求池执行器（母版共享版）：一条需求一条流水线，只有 Logo 母版跨需求复用。

- 需求状态「已验收」才会执行；其余状态只读跳过。
- 母版：主表有 `复刻母版` 就直接用，没有就换一次并写回主表。
- 替换logo：母版就是成品。
- 替换语言：在母版任务上提交翻译（text+voice、input=original），不重新上传。
- 替换人物：用原视频创建 Replica 产品任务 → 分析 → 参考图 → 换人 → 拼接产品 CTA。
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import re
import os
import shutil
import subprocess
import sys
import time
import uuid
from tempfile import TemporaryDirectory

import requests
from urllib.parse import quote
from contextlib import ExitStack, contextmanager
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ua_workflows.replica_pool_languages import POOL, TEST_POOL, PoolFeishu as Feishu, target_languages  # noqa: E402
from ua_workflows.social_chat_mixed_delivery import upload  # noqa: E402
from ua_workflows.replica_studio_api import BUSY as PLATFORM_BUSY, ReplicaAPI, ReplicaError, identifier, media_url, step_state  # noqa: E402
from ua_workflows.replica_cli import Checkpoint  # noqa: E402
from ua_workflows.replica_logo_workflow import _fetch_asset  # noqa: E402
from ua_workflows.replica_translation import language_state, translate_many, translation_input, video_duration  # noqa: E402
from ua_workflows.replica_products import (  # noqa: E402
    AFIZZY, AFMUSE, afmuse_cta, afmuse_logo_result, has_selected_product, prepare_afmuse_story,
    product_value, require_job_product,
)
from ua_workflows.replica_pool_language_append import (  # noqa: E402
    advance as advance_language_append, requested_languages, source_signature as translation_source_signature,
    translation_attachments,
)
from ua_workflows.replica_swap import swap_fallback_info, swap_status  # noqa: E402
from ua_workflows.replica_cast_analysis import localize_cast_text  # noqa: E402
from ua_workflows.replica_studio_api import (  # noqa: E402
    PORTRAIT_MAX_BYTES, PORTRAIT_MIN_SIDE, prepare_portrait, save_private,
)
from ua_workflows.replica_error_messages import CommandFailure, pool_failure  # noqa: E402
from ua_workflows.replica_audio import (  # noqa: E402
    assemble_delivery, inspect_audio, matches_prepared_dialogue, restore_bgm, verified_audio_cache,
)
from ua_workflows.replica_audio_local import AudioReviewRequired  # noqa: E402
from ua_workflows.replica_pool_selective import run_selective_swap  # noqa: E402
from ua_workflows.replica_pool_state import sha256_file  # noqa: E402
from ua_workflows.replica_recovery import find_uploaded_source  # noqa: E402
from ua_workflows.replica_role_selection import ROLE_SELECTION_FIELD, bind_reference_order  # noqa: E402
from ua_workflows.replica_pool_scheduler import (  # noqa: E402
    PoolScheduler, BUSY, WAITING_FOR_CAST_INPUT, acquire, claimed_row, eligible, input_signature,
    record_lock_path, group_lock_path, has_role_selection, supported_row, uses_v2,
)

APP = 'Adz4bj9ECaCCJrsgkj7coheYn3c'
MAIN = 'tblwhAqPfQoBXK3Q'
ROOT = Path('data/replica-pool-run')
# launchd 的 PATH 很窄，ffmpeg/ffprobe 通常在 Homebrew 目录
OWNER_OPEN_ID = 'ou_e94416b8d17116481afde4e229147771'  # 霍振堃：异常兜底通知对象


GENDER_MODEL = None
PORTRAIT_POLICY = 'upload-order-gender-v1'
CAST_FIELD = '人物列表与特征'
ORIGINAL_VIDEO_SWAP = '-original-video'


def detect_gender(path):
    """本地模型识别参考图性别，返回 male/female/''（不确定）。"""
    global GENDER_MODEL
    try:
        from PIL import Image
        from transformers import pipeline
    except Exception:
        return ''
    try:
        if GENDER_MODEL is None:
            GENDER_MODEL = pipeline('image-classification', model='dima806/man_woman_face_image_detection')
        result = GENDER_MODEL(Image.open(path))
        top = max(result, key=lambda item: item['score'])
        if top['score'] < 0.6:
            return ''
        label = top['label'].lower()
        if label in {'man', 'male', 'boy'}:
            return 'male'
        if label in {'woman', 'female', 'girl'}:
            return 'female'
    except Exception:
        return ''
    return ''


class SwapLanguageUnsupported(RuntimeError):
    """换人+换语言暂不支持：需求池只做原语言换人，翻译走原视频。"""


class MultiPersonUnsupported(RuntimeError):
    """参考图数量、顺序或性别无法通过校验，需要人工处理。"""


class ReferenceCorrectionNeeded(MultiPersonUnsupported):
    """执行人需要补图或调整参考图对应关系。"""


class CastInputNeeded(RuntimeError):
    def __init__(self, listing, reason):
        super().__init__(reason)
        self.listing = listing


class CastAnalysisEmpty(RuntimeError):
    pass


class ClaimReadFailed(RuntimeError):
    """The pre-dispatch read failed before any write was sent."""


class ClaimChanged(MultiPersonUnsupported):
    """The live row superseded this worker's claim."""


PLATFORM_REASONS = [
    ('sensitive information', '参考图含敏感内容被平台拒绝，请更换参考图后重试'),
    ('copyright restrictions', '输出音频可能涉及版权限制，请更换素材或处理音频'),
    ('copyright', '可能涉及版权限制，请更换素材'),
]


def platform_reason(text):
    low = (text or '').lower()
    for key, zh in PLATFORM_REASONS:
        if key in low:
            return zh
    return ''


class PlatformRejected(RuntimeError):
    """平台明确拒绝/生成失败：直接判失败，不自动重试。"""
    stage = 'swap'


class BrowserAuthWait(RuntimeError):
    """工作台浏览器登录桥认证失效/不可用：触发熔断等待，不把飞书行刷成需人工处理。"""
    def __init__(self, error):
        super().__init__(str(error))
        self.error = error
        self.code = getattr(error, 'code', 'authentication_required')


BROWSER_AUTH_COOLDOWN = 180
BROWSER_AUTH_NOTIFY_COOLDOWN = 1800
BROWSER_AUTH_CODES = {'authentication_required', 'read_failed', 'bridge_upgrade_required'}


def browser_auth_breaker_path(root):
    return Path(root) / 'scheduler' / 'browser-auth-wait.json'


def record_browser_auth_pause(root, error, *, now=None):
    now = time.time() if now is None else now
    path = browser_auth_breaker_path(root)
    previous = {}
    if path.exists():
        try:
            previous = json.loads(path.read_text())
        except (OSError, ValueError):
            previous = {}
    prev_notified = float(previous.get('notified_at') or 0)
    should_notify = (now - prev_notified) >= BROWSER_AUTH_NOTIFY_COOLDOWN
    payload = {
        'at': now,
        'until': now + BROWSER_AUTH_COOLDOWN,
        'code': getattr(error, 'code', 'authentication_required'),
        'message': str(error)[:200],
        'notified_at': now if should_notify else prev_notified,
    }
    save_private(path, payload)
    return should_notify


def clear_browser_auth_pause(root):
    path = browser_auth_breaker_path(root)
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


def browser_auth_ready(root, row, now, *, probe_bridge=None):
    """Gate only selective-swap rows when the browser auth bridge is unavailable."""
    if not has_role_selection(row):
        return True, None
    path = browser_auth_breaker_path(root)
    if path.exists():
        try:
            breaker = json.loads(path.read_text())
            if float(breaker.get('until') or 0) > now:
                return False, breaker.get('code') or 'browser_auth_cooldown'
        except (OSError, ValueError, TypeError):
            pass
    if probe_bridge is None:
        from ua_workflows.replica_auth_bridge import bridge_status
        from ua_workflows.shared.config import PROJECT_ROOT, project_env_values
        values = project_env_values()
        session_file = values.get('REPLICA_SESSION_FILE') or (
            str(PROJECT_ROOT / 'data/replica-cli/session.json')
            if (PROJECT_ROOT / 'data/replica-cli/session.json').is_file() else None
        )
        if session_file:
            return True, None
        probe_bridge = bridge_status
    try:
        status = probe_bridge()
    except Exception:
        status = None
    if not isinstance(status, dict) or not status.get('authenticated'):
        code = 'authentication_required' if isinstance(status, dict) else 'read_failed'
        record_browser_auth_pause(root, ReplicaError(code, 'Replica browser auth bridge unavailable'), now=now)
        return False, code
    if path.exists():
        clear_browser_auth_pause(root)
    return True, None


def _platform_running(state):
    return (state.get('status') in PLATFORM_BUSY or state.get('status') == 'processing'
            or bool((state.get('dashboard') or {}).get('running')) or bool(state.get('retrying')))


ENV = {**os.environ, 'PATH': '/opt/homebrew/bin:/usr/local/bin:' + os.environ.get('PATH', '/usr/bin:/bin:/usr/sbin:/sbin')}
PORTRAIT = Path('data/replica-cast-50-20261116/portraits/01.png')
LANG = {'日语': 'ja', '韩语': 'ko', '英语': 'en', '中文': 'zh', '德语': 'de', '法语': 'fr',
        '西班牙语': 'es', '葡萄牙语': 'pt', '意大利语': 'it', '俄语': 'ru', '印尼语': 'id', '阿拉伯语': 'ar',
        '土耳其语': 'tr'}


def text(value):
    if value is None:
        return ''
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, list):
        return '、'.join(x.get('text', '') if isinstance(x, dict) else str(x) for x in value).strip()
    if isinstance(value, dict):
        return (value.get('text') or value.get('name') or '').strip()
    return str(value).strip()


def link_ids(value):
    if isinstance(value, dict):
        return [x for x in (value.get('link_record_ids') or []) if isinstance(x, str)]
    if isinstance(value, list):
        ids = []
        for row in value:
            if isinstance(row, dict):
                ids.extend(x for x in (row.get('record_ids') or []) if isinstance(x, str))
                if isinstance(row.get('record_id'), str):
                    ids.append(row['record_id'])
        return ids
    return []

def portrait_resize_note(note, resized):
    if not resized:
        return note
    prefix = note.rstrip('。') + '。' if note else ''
    return prefix + '。'.join(resized) + '。'


def fingerprint(fields):
    """同一素材/同一原视频 + 同类型 + 同语言 + 同角色 + 同一张参考图 = 完全相同的需求。"""
    links = link_ids(fields.get('关联原素材'))
    videos = fields.get('原视频') or []
    refs = fields.get('人物参考图') or []
    lang = '、'.join(target_languages(fields))
    ref = tuple((a.get('name'), a.get('size')) for a in refs)
    source = links[0] if len(links) == 1 else (
        f"video:{videos[0].get('name')}:{videos[0].get('size')}" if len(videos) == 1 else '')
    return (
        source,
        text(fields.get('需求类型')),
        lang,
        text(fields.get('换人角色')),
        ref,
    )


class Runner:
    def __init__(self, run_dir: Path, feishu: Feishu, api: ReplicaAPI, auth, dry: bool, auth_mode=None,
                 redo_unverified=False, recover_confirmed=False, claim_fd=None,
                 selective=False, test_record=None, reuse_evidence=None, require_product=False):
        self.auth_mode = auth_mode
        self.product = AFIZZY
        self.require_product = require_product
        self.selective = selective
        self.test_record = test_record
        self.pool_table = TEST_POOL if test_record else POOL
        self.reuse_evidence = reuse_evidence
        self.redo_unverified = redo_unverified
        self.recover_confirmed = recover_confirmed
        self.delivery_only = False
        self.recovery_job = None
        self.recovery_tag = None
        self.recovery_translation = None
        self.claim_fd = claim_fd
        self.expected_signature = None
        self.expected_source_sha = None
        self.active_record = None
        self.adopted_job_id = None
        self.swap_audit = {}
        self.claim_portraits = None
        self.expected_status = None
        self.dir = run_dir
        self.dir.mkdir(parents=True, exist_ok=True)
        self.feishu = feishu
        self.fe_at = time.time()
        self.api = api
        self.auth = auth
        self.dry = dry
        self.ck = Checkpoint(self.dir / 'checkpoint.json', auth['account_id'])

    # ---------- 基础 ----------
    def cli(self, *args, timeout=1800, checkpoint=None):
        if args[0] in {'upload', 'logo', 'portrait', 'swap'}:
            self.check_claim()
        if self.product == AFMUSE and args[0] in {'upload', 'logo'}:
            args = (*args, '--product', AFMUSE)
        mode = ['--auth-mode', self.auth_mode] if self.auth_mode else []
        path = str(checkpoint or self.ck.path)
        cmd = ['./scripts/replica-studio', *mode, '--checkpoint', path, *args]
        readonly = args[0] in {'status', 'characters', 'download'}
        if self.delivery_only and not readonly:
            raise ReplicaError('result_unknown', '守护续接只允许读取原任务和成品')
        attempts = 3 if readonly else 1
        last = None
        for attempt in range(attempts):
            out = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=ENV)
            try:
                body = json.loads(out.stdout.strip().splitlines()[-1])
            except (ValueError, IndexError):
                body = None
            if out.returncode == 0:
                if isinstance(body, dict) and not (body.get('ok') is False and body.get('code') in {'read_failed', 'result_unknown'}):
                    if checkpoint is None and args[0] in {'upload', 'download'}:
                        self.ck = Checkpoint(self.ck.path, self.auth['account_id'])
                    return body
            diagnostic = self.dir / 'errors' / (uuid.uuid4().hex + '.json')
            save_private(diagnostic, {'at': time.time(), 'command': list(args), 'returncode': out.returncode,
                                     'stdout': out.stdout, 'stderr': out.stderr, 'payload': body})
            last = CommandFailure(args, body if body is not None else out.stdout + '\n' + out.stderr, diagnostic)
            if attempt + 1 < attempts:
                time.sleep(15)  # 只读命令遇到读失败/网络抖动时重试
        raise last

    def fe(self, method, path, **kw):
        if time.time() - self.fe_at > 5400:  # 飞书 tenant token 约 2 小时过期
            self.feishu, self.fe_at = Feishu(), time.time()
        try:
            return self.feishu.call(method, path, **kw)
        except Exception as error:
            if '99991663' in str(error) or 'Invalid access token' in str(error):
                self.feishu, self.fe_at = Feishu(), time.time()
                return self.feishu.call(method, path, **kw)
            raise

    def record(self, table, rid):
        return self.fe('GET', f'bitable/v1/apps/{APP}/tables/{table}/records/{rid}',
                                params={'user_id_type': 'open_id'})['record']['fields']

    def check_claim(self):
        if not self.active_record:
            return
        try:
            row = next((r for r in pool_rows(self) if r['record_id'] == self.active_record), None)
        except Exception as error:
            raise ClaimReadFailed('暂时无法核对飞书当前输入，等待重新领取') from error
        if (not claimed_row(row, self.expected_signature, self.claim_portraits, self.selective)
                or (self.require_product and not has_selected_product(row['fields']))
                or text(row['fields'].get('需求状态')) != '已验收'
                or text(row['fields'].get('复刻状态')) != self.expected_status
                or (self.adopted_job_id and text(row['fields'].get('Replica任务ID')) != self.adopted_job_id)):
            raise ClaimChanged('领取后飞书输入、审批或执行状态已变化，交还调度器核对当前记录')
        return row

    def put(self, table, rid, fields):
        if self.delivery_only:
            if table != self.pool_table or rid != self.active_record:
                raise ClaimChanged('守护续接只能交付原飞书行')
            live = self.check_claim()
            if '复刻结果' not in fields:
                return
            if live['fields'].get('复刻结果') or fields.get('复刻状态') != '已完成':
                raise ClaimChanged('原行已有成品或当前操作并非交付')
            self.check_recovery_translation()
        if table == self.pool_table and rid == self.active_record:
            live = self.check_claim()
            if '复刻结果' in fields and input_signature(live) != self.expected_signature:
                names = '、'.join(a.get('name') or f'第{i}张' for i, a in enumerate(self.claim_portraits, 1))
                fields = {**fields, '执行说明': fields.get('执行说明', '') + f'。本次成品使用领取时的参考图（{names}）；表内参考图已更新。'}
        self.fe('PUT', f'bitable/v1/apps/{APP}/tables/{table}/records/{rid}',
                         params={'user_id_type': 'open_id'}, json={'fields': fields})
        if table == self.pool_table and rid == self.active_record and '复刻状态' in fields:
            self.expected_status = fields['复刻状态']
            # 执行人可在分析期间变更，使用本次写表前核对过的人员。
            return live['fields']

    def download(self, att, dest: Path):
        dest.parent.mkdir(parents=True, exist_ok=True)
        with dest.with_name(dest.name + '.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if dest.exists() and dest.stat().st_size == att.get('size'):
                return dest
            temporary = dest.with_name(dest.name + '.' + uuid.uuid4().hex + '.part')
            try:
                with self.feishu.session.get(att['url'], timeout=(15, 300), stream=True) as resp:
                    resp.raise_for_status()
                    with temporary.open('wb') as fh:
                        for chunk in resp.iter_content(1 << 20):
                            fh.write(chunk)
                if temporary.stat().st_size != att['size']:
                    raise RuntimeError('下载字节数不符')
                os.replace(temporary, dest)
            finally:
                temporary.unlink(missing_ok=True)
        return dest

    def source_path(self, att):
        return self.dir / 'sources' / hashlib.sha256(att['file_token'].encode()).hexdigest() / Path(att['name']).name

    def attach(self, path: Path, name=None):
        token = upload(self.feishu, {'feishu': {'app_token': APP}}, path, name or path.name)
        return [{'file_token': token}]

    # ---------- 母版 ----------
    def ensure_master(self, source_id, *, existing_only=False):
        src = self.record(MAIN, source_id)
        atts = src.get('竞品素材（图片/视频/Playable）去除男频') or []
        if not atts:
            raise RuntimeError('素材没有原附件')
        source = atts[0]
        if self.product == AFMUSE:
            if self.dry:
                return {'path': None, 'job_id': None, 'story_end': None, 'reused': False}
            return self.ensure_afmuse_master(self.download(source, self.source_path(source)), existing_only=existing_only)
        master_atts = src.get('复刻母版') or []
        job_id = text(src.get('母版任务ID'))
        story_end = src.get('剧情切点')
        if master_atts and text(src.get('母版状态')) == '已换好' and job_id:
            local = self.dir / 'masters' / (hashlib.sha256(source['file_token'].encode()).hexdigest()[:16] + '.mp4')
            path = self.download(master_atts[0], local)
            return {'path': path, 'job_id': job_id, 'story_end': story_end, 'reused': True}
        if self.dry:
            return {'path': None, 'job_id': None, 'story_end': None, 'reused': False}
        if self.delivery_only or existing_only:
            raise MultiPersonUnsupported('旧母版未确认，守护任务不能创建母版')
        src_path = self.download(source, self.source_path(source))
        up = self.cli('upload', str(src_path), '--yes')
        job = up['results'][0]['ids'][0]
        self.cli('status', job, '--wait-for', 'analysis', '--timeout', '1200', '--interval', '6')
        self.cli('logo', job, '--yes')
        self.cli('status', job, '--wait-for', 'logo', '--timeout', '2400', '--interval', '12')
        got = self.cli('download', job, '--step', 'logo', '--output-dir', str(self.dir / 'masters'))
        master = Path(got['results'][0]['path'])
        view = self.api.job(job).get('logo_replace_view') or {}
        finish = ((view.get('report') or {}).get('finish') or {})
        self.put(MAIN, source_id, {'复刻母版': self.attach(master), '母版任务ID': job,
                                   '剧情切点': finish.get('story_s'), '母版状态': '已换好'})
        return {'path': master, 'job_id': job, 'story_end': finish.get('story_s'), 'reused': False}

    # ---------- 需求 ----------
    def ensure_job(self, master):
        """直接上传的视频还没有任务：上传并等分析，返回任务 ID。"""
        if master.get('job_id'):
            return master['job_id']
        up = self.cli('upload', str(master['path']), '--yes')
        job = up['results'][0]['ids'][0]
        self.cli('status', job, '--wait-for', 'analysis', '--timeout', '1500', '--interval', '6')
        master['job_id'] = job
        return job

    def afmuse_master_checkpoint(self, source):
        root = self.dir / 'afmuse-masters' / sha256_file(source)
        return Checkpoint(root / 'checkpoint.json', self.auth['account_id'])

    def translation_upload_matches(self, source, job):
        ck = self.afmuse_master_checkpoint(source) if self.product == AFMUSE else self.ck
        digest = sha256_file(source)
        return any(item.get('stage') == 'uploaded' and item.get('ids') == [job]
                   and (item.get('identity') or {}).get('sha256') == digest
                   and (item.get('identity') or {}).get('product', AFIZZY) == self.product
                   for item in ck.data.get('uploads', {}).values())

    def ensure_afmuse_master(self, source, *, existing_only=False):
        checkpoint = self.afmuse_master_checkpoint(source)
        root = checkpoint.path.parent
        with self.video_lock('afmuse-master-' + root.name):
            uploads = list(Checkpoint(checkpoint.path, checkpoint.account).data.get('uploads', {}).values())
            if len(uploads) > 1:
                raise MultiPersonUnsupported('Afmuse 母版存在多份原上传回执')
            if uploads:
                identity = uploads[0]['identity']
                if identity.get('sha256') != root.name or identity.get('product') != AFMUSE:
                    raise MultiPersonUnsupported('Afmuse 母版的原件绑定不符')
                if uploads[0].get('stage') == 'uploaded':
                    job, = uploads[0]['ids']
                else:
                    if self.delivery_only or existing_only:
                        raise MultiPersonUnsupported('守护续接不可重提 Afmuse 原件')
                    source = Path(identity['path'])
                    if not source.is_file() or sha256_file(source) != root.name:
                        raise MultiPersonUnsupported('Afmuse 原上传待核对，缺少同字节原文件')
                    job, = self.cli('upload', str(source), '--yes', checkpoint=checkpoint.path)['results'][0]['ids']
            else:
                if self.delivery_only or existing_only:
                    raise MultiPersonUnsupported('守护续接缺少 Afmuse 母版原上传回执')
                job, = self.cli('upload', str(source.resolve()), '--yes', checkpoint=checkpoint.path)['results'][0]['ids']
            observed = self.api.job(job)
            require_job_product(observed, AFMUSE)
            if (observed.get('logo_replace_view') or {}).get('state') != 'replaced':
                prior = Checkpoint(checkpoint.path, checkpoint.account).get('logos', job)
                if not prior:
                    if self.delivery_only or existing_only:
                        raise MultiPersonUnsupported('守护续接缺少 Afmuse 换 Logo 回执')
                    self.cli('status', job, '--wait-for', 'analysis', '--timeout', '1500', '--interval', '6')
                    self.cli('logo', job, '--yes', checkpoint=checkpoint.path)
                self.cli('status', job, '--wait-for', 'logo', '--timeout', '2400', '--interval', '10')
            view = afmuse_logo_result(self.api.job(job))
            got = self.cli('download', job, '--step', 'logo', '--output-dir', str(root), checkpoint=checkpoint.path)
            output, = [Path(item['path']) for item in got['results'] if item.get('ok') and item['id'] == job]
            return {'path': output, 'job_id': job, 'story_end': view['report']['finish']['story_s'],
                    'reused': True}

    def afmuse_story(self, master):
        path = Path(master['path'])
        output = path.parent / (path.stem + '-story.mp4')
        with self.video_lock('afmuse-story-' + sha256_file(path)):
            if not output.exists():
                prepare_afmuse_story(path, master['story_end'], output)
        return output

    def original_video_attachment(self, videos, links):
        if len(videos) == 1:
            return videos[0]
        if not videos and len(links) == 1:
            files = self.record(MAIN, links[0]).get('竞品素材（图片/视频/Playable）去除男频') or []
            return files[0] if files else None
        return None

    def swap_input(self, videos, links, *, legacy):
        attachment = self.original_video_attachment(videos, links)
        if not attachment:
            raise MultiPersonUnsupported('素材没有原视频附件')
        source = self.download(attachment, self.source_path(attachment))
        if self.expected_source_sha and sha256_file(source) != self.expected_source_sha:
            raise MultiPersonUnsupported('原视频与领取时核验的原件不符')
        if not legacy:
            return source
        if self.product == AFMUSE:
            return self.afmuse_story(self.ensure_afmuse_master(source, existing_only=True))
        if not videos:
            return self.ensure_master(links[0], existing_only=True)['path']
        return source

    def swap_media_tag(self, legacy_tag, *, selective=False):
        """Only confirmed pre-change swaps can resume from their old input."""
        current_tag = legacy_tag + ORIGINAL_VIDEO_SWAP
        if self.delivery_only:
            return current_tag if (self.recovery_tag or '').startswith(current_tag) else legacy_tag
        if self.recover_confirmed:
            suffix = '' if selective else r'(?:-[0-9a-f]{16}-[0-9a-f]{16})?'
            files = list((self.dir / 'ck').glob(legacy_tag + '*.json'))
            if any(path.stem.startswith(current_tag) for path in files):
                return current_tag
            for path in files:
                if re.fullmatch(re.escape(legacy_tag) + suffix, path.stem):
                    checkpoint = Checkpoint(path, self.auth['account_id'])
                    if any(entry.get('stage') == 'confirmed' for entry in checkpoint.data.get('video_swaps', {}).values()):
                        return legacy_tag
        return current_tag

    def swap_source_key(self, video, tag):
        return video + '-afmuse' if self.product == AFMUSE and ORIGINAL_VIDEO_SWAP in tag else video

    def notify(self, fields, text, owner=False, *, mention=False):
        """私聊执行人，异常兜底发霍振堃。通知失败不影响业务结果。"""
        if self.delivery_only:
            return
        targets = [OWNER_OPEN_ID] if owner else [
            person['id'] for person in (fields.get('执行人') or [])
            if isinstance(person, dict) and isinstance(person.get('id'), str) and person['id']]
        for open_id in dict.fromkeys(targets):
            try:
                message = text
                if mention:
                    if not re.fullmatch(r'ou_[\w-]+', open_id):
                        continue
                    message = f'<at user_id="{open_id}"></at> ' + text.replace('<', '＜')
                self.fe('POST', 'im/v1/messages', params={'receive_id_type': 'open_id'},
                                 json={'receive_id': open_id, 'msg_type': 'text',
                                       'content': json.dumps({'text': message}, ensure_ascii=False)})
            except Exception as error:
                print('  通知失败', str(error)[:80])

    def notify_reference_input(self, row, live_fields, status):
        if self.dry or self.delivery_only or self.test_record or self.pool_table != POOL:
            return
        rid = row['record_id']
        try:
            fields = live_fields if live_fields is not None else row['fields']
            if not fields.get('执行人'):
                print('  参考图提醒跳过，未填写执行人', rid, flush=True)
                return
            name = text(fields.get('需求名称')) or rid
            selected = fields.get(ROLE_SELECTION_FIELD)
            if status == WAITING_FOR_CAST_INPUT:
                roles = f'选中的 {"、".join(sorted(selected, key=lambda sid: int(sid[1:])))}' if selected else '每个角色'
                action = f'请按「{CAST_FIELD}」的顺序，为{roles}上传或核对「人物参考图」，每人一张。'
            else:
                action = '请查看「执行说明」，补齐或调整「人物参考图」。'
            config = Path(__file__).resolve().parents[1] / 'config/replica_request_pool.json'
            url = json.loads(config.read_text())['table_url'] + '&record=' + quote(rid, safe='')
            message = f'【换人待确认参考图】{name}\n{action}\n确认后将「复刻状态」改为「继续执行」。\n{url}'
            self.notify(fields, message, mention=True)
        except Exception as error:
            print('  参考图提醒失败', rid, type(error).__name__, flush=True)

    def wait_for_cast_input(self, row, request, instruction):
        live = self.put(self.pool_table, row['record_id'], {
            CAST_FIELD: request.listing, '复刻状态': WAITING_FOR_CAST_INPUT, '执行说明': f'{request}。{instruction}'})
        self.notify_reference_input(row, live, WAITING_FOR_CAST_INPUT)

    @staticmethod
    def cast_line(self, cast):
        return '、'.join(f"{c['source_id']}={c.get('source_name') or '?'}（{c.get('source_gender') or '未知'}）" for c in cast)

    @staticmethod
    def ordered_cast(cast):
        if not cast:
            raise MultiPersonUnsupported('视频未识别出角色，无法校验参考图，请人工处理')

        def num(item):
            found = re.fullmatch(r'C([1-9]\d*)', item.get('source_id', ''))
            if not found:
                raise MultiPersonUnsupported('角色编号无法确认，请人工处理')
            return int(found.group(1))

        ordered = sorted(cast, key=num)
        if [num(c) for c in ordered] != list(range(1, len(ordered) + 1)):
            raise MultiPersonUnsupported('角色编号重复或不连续，无法校验参考图顺序，请人工处理')
        return ordered

    def map_portraits(self, cast, portraits, genders=None, *, allow_unknown_gender=False,
                      confirmed_cast=False, detected=None, selected=None):
        """Validate reference count, order, and known gender. Keep manual confirmation explicit."""
        ordered = self.ordered_cast(cast)
        if selected is not None:
            ordered = [role for role in ordered if role['source_id'] in selected]
        zh = {'male': '男', 'female': '女'}
        if len(portraits) != len(ordered):
            raise ReferenceCorrectionNeeded(
                f'视频识别出 {len(ordered)} 个角色，需要 {len(ordered)} 张参考图（当前 {len(portraits)} 张），请补齐后改成「继续执行」')

        bad = []
        unknown = []
        expected = []
        for i, (path, person) in enumerate(zip(portraits, ordered), 1):
            want = (genders or {}).get(person['source_id']) or (person.get('source_gender') or '').lower()
            expected.append(f'第{i}张={person["source_id"]} {zh.get(want, "未知")}')
            if want not in zh:
                if not confirmed_cast:
                    bad.append(f'第{i}个角色 {person["source_id"]} 性别未知，无法核对参考图')
                continue
            got = detect_gender(path) if detected is None else detected[i - 1]
            if got not in zh:
                unknown.append(f'第{i}张 {path.name} 识别不出性别，应为{zh[want]}（{person["source_id"]}）')
            elif want != got:
                bad.append(f'第{i}张 {path.name}（{zh.get(got)}）≠ {person["source_id"]} {person.get("source_name") or ""}（{zh.get(want)}）')
        if bad:
            raise ReferenceCorrectionNeeded(
                '参考图顺序和角色性别对不上，请人工处理：' + '；'.join(bad)
                + f'。按角色顺序应为：{"、".join(expected)}；调整附件上传顺序后改成「继续执行」')
        if unknown:
            if not allow_unknown_gender:
                raise ReferenceCorrectionNeeded(
                    '无法识别参考图性别：' + '；'.join(unknown)
                    + '。请人工核对参考图及上传顺序，确认正确后把「复刻状态」改成「继续执行」')
            print('  已人工确认继续执行，按上传顺序绑定性别无法识别的参考图：' + '；'.join(unknown), flush=True)
        return {c['source_id']: path for c, path in zip(ordered, portraits)}

    def media_tag(self, tag, video, ports, portraits):
        """Keep old files and billing receipts when a row is edited."""
        binding = {'video': video, 'ports': ports}
        original = self.ck.get('media_binding', tag)
        if not original:
            final = self.dir / 'finals' / (tag + '.json')
            if final.exists():
                saved = json.loads(final.read_text())
                original = {k: saved[k] for k in binding}
            else:
                # Older rows may have a generation receipt but no downloaded file.
                old = Checkpoint(self.dir / 'ck' / (tag + '.json'), self.auth['account_id'])
                paid = old.data.get('video_swaps') or {}
                if paid:
                    job = self.job_state(self.swap_source_key(video, tag)).get('job_id')
                    prior = paid.get(job) or {}
                    sources = prior.get('portraits') or {}
                    if not sources or any(not (old.get('portraits', f'{job}:{sid}') or {}).get('identity', {}).get('sha256')
                                          for sid in sources):
                        raise MultiPersonUnsupported('原生成回执待核对，无法确认已有片段对应的原视频和参考图')
                    roles = old.get('portrait_roles', job) or [f'C{i}' for i in range(1, len(portraits) + 1)]
                    same = len(sources) == len(portraits) == len(roles) and set(roles) == set(sources) and all(
                        (old.get('portraits', f'{job}:{sid}') or {}).get('identity', {}).get('sha256')
                        == hashlib.sha256(path.read_bytes()).hexdigest()
                        and (old.get('portraits', f'{job}:{sid}') or {}).get('portrait_file') == sources[sid]
                        for sid, path in zip(roles, portraits))
                    resized_inputs = old.get('portrait_inputs', job)
                    if resized_inputs:
                        same = (resized_inputs == [hashlib.sha256(path.read_bytes()).hexdigest() for path in portraits])
                    if not same:
                        # Historical receipts cannot be assigned to a new input by filename.
                        return f'{tag}-{video}-{ports}'
                original = binding
            self.ck.put('media_binding', tag, original)
        return tag if original == binding else f'{tag}-{video}-{ports}'

    def save_result(self, tag, video_sha, ports_sha, job_id, files):
        path = self.dir / 'finals' / f'{tag}.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({'tag': tag, 'video': video_sha, 'ports': ports_sha, 'job_id': job_id,
                                    'files': [str(f) for f in files], 'at': time.time(),
                                    'sha256': [hashlib.sha256(Path(f).read_bytes()).hexdigest() for f in files],
                                    'portrait_policy': PORTRAIT_POLICY, 'generation': dict(self.swap_audit),
                                    'portrait_resizes': self.swap_audit.get('portrait_resizes', [])},
                                   ensure_ascii=False, indent=1))

    def load_result(self, tag, video_sha, ports_sha, portraits=None, *, allow_unknown_gender=False):
        path = self.dir / 'finals' / f'{tag}.json'
        if not path.exists():
            return None
        try:
            rec = json.loads(path.read_text())
        except Exception:
            return None
        if rec.get('video') != video_sha or rec.get('ports') != ports_sha:
            return None
        checkpoint = Checkpoint(self.dir / 'ck' / f'{tag}.json', self.auth['account_id'])
        recorded_roles = checkpoint.get('portrait_roles', rec['job_id'])
        if portraits is not None and not recorded_roles:
            self.checked_portraits(rec['job_id'], portraits, allow_unknown_gender=allow_unknown_gender)
        generation = rec.get('generation') or {}
        if generation.get('queue_ticket'):
            prior = checkpoint.get('video_swaps', rec['job_id']) or {}
            receipt = prior.get('receipt') or {}
            if (generation['tag'] != tag or generation.get('job_id') != rec['job_id']
                    or (self.active_record and generation.get('record_id') != self.active_record)
                    or prior.get('stage') != 'confirmed' or receipt.get('id') != rec['job_id']
                    or receipt.get('queue_ticket') != generation['queue_ticket']):
                raise MultiPersonUnsupported('已有成品与本行生成回执不匹配，请核对原任务')
            if recorded_roles and portraits is not None:
                saved_hashes = checkpoint.get('portrait_inputs', rec['job_id'])
                if not saved_hashes:
                    saved_hashes = [(checkpoint.get('portraits', f"{rec['job_id']}:{sid}") or {})
                                    .get('identity', {}).get('sha256') for sid in recorded_roles]
                if (len(recorded_roles) != len(portraits) or set(recorded_roles) != set(prior.get('portraits') or {})
                        or saved_hashes != [hashlib.sha256(path.read_bytes()).hexdigest() for path in portraits]):
                    raise MultiPersonUnsupported('已有成品的参考图绑定回执不匹配，请核对原任务')
        if rec.get('portrait_policy') != PORTRAIT_POLICY:
            if self.redo_unverified:
                return None
            raise MultiPersonUnsupported('历史成品未通过当前参考图顺序校验，请人工确认；不自动复用或重新生成')
        files = [Path(f) for f in rec.get('files') or []]
        if not files or not all(f.is_file() and f.stat().st_size > 0 for f in files):
            raise MultiPersonUnsupported('已有成品文件缺失，须从原任务核对恢复，禁止重复生成')
        if rec.get('sha256') and rec['sha256'] != [hashlib.sha256(f.read_bytes()).hexdigest() for f in files]:
            raise MultiPersonUnsupported('已有成品文件校验不符，须从原任务核对恢复，禁止重复生成')
        return rec

    def preflight_portraits(self, portraits):
        """Validate every image before the first portrait upload."""
        from PIL import Image, ImageOps

        if not shutil.which('ffprobe', path=ENV['PATH']):
            raise RuntimeError('缺少 ffprobe，无法校验人物参考图')
        formats = {'.png': 'PNG', '.jpg': 'JPEG', '.jpeg': 'JPEG', '.webp': 'WEBP'}
        ready, resized = [], []
        for i, path in enumerate(portraits, 1):
            label = f'第{i}张参考图「{path.name}」'
            expected = formats.get(path.suffix.lower())
            if not expected or not path.is_file() or not 0 < path.stat().st_size <= PORTRAIT_MAX_BYTES:
                raise MultiPersonUnsupported(f'{label}必须是有效的 PNG、JPG 或 WebP，大小不能超过 30 MiB')
            upload_path = path
            try:
                with Image.open(path) as probe:
                    if probe.format != expected:
                        raise MultiPersonUnsupported(f'{label}的实际格式是 {probe.format}，与文件扩展名不一致')
                    probe.verify()
                with Image.open(path) as image:
                    image.load()
                    pixels = ImageOps.exif_transpose(image)
                    width, height = pixels.size
                    short = min(width, height)
                    if short < PORTRAIT_MIN_SIDE:
                        if getattr(image, 'n_frames', 1) != 1:
                            raise MultiPersonUnsupported(f'{label}尺寸不足且有多个画面，请换一张静态图')
                        size = tuple(round(n * PORTRAIT_MIN_SIDE / short) for n in pixels.size)
                        upload_path = self.enlarge_portrait(path, pixels, size)
                        resized.append(f'{label}已等比例放大：{width} × {height} → {size[0]} × {size[1]} 像素')
                prepare_portrait(upload_path, env=ENV)
            except (OSError, ValueError, SyntaxError, Image.DecompressionBombError) as error:
                raise MultiPersonUnsupported(f'{label}无法读取或图片已损坏') from error
            except ReplicaError as error:
                raise MultiPersonUnsupported(f'{label}未通过上传规格校验，请检查图片格式、尺寸及大小') from error
            ready.append(upload_path)
        return ready, resized

    def enlarge_portrait(self, original, image, size):
        """Store a local copy named by the original bytes, so recovery uses identical upload bytes."""
        from PIL import Image

        checksum = hashlib.sha256(original.read_bytes()).hexdigest()
        destination = self.dir / 'portrait-scaled' / checksum / original.with_suffix('.png').name
        receipt = destination.with_name(destination.name + '.json')
        with self.video_lock('portrait-scale-' + checksum):
            if receipt.exists():
                proof = json.loads(receipt.read_text())
                if (not destination.is_file() or proof.get('size') != list(size) or
                        hashlib.sha256(destination.read_bytes()).hexdigest() != proof.get('sha256')):
                    raise MultiPersonUnsupported(f'参考图「{original.name}」的本地放大副本与原回执不匹配，请核对已有任务')
                return destination
            destination.parent.mkdir(parents=True, exist_ok=True)
            partial = destination.with_suffix('.part')
            try:
                pixels = image.convert('RGBA' if 'A' in image.mode or 'transparency' in image.info else 'RGB')
                pixels.resize(size, Image.Resampling.LANCZOS).save(partial, format='PNG')
                partial.replace(destination)
                save_private(receipt, {'size': list(size), 'sha256': hashlib.sha256(destination.read_bytes()).hexdigest()})
            finally:
                partial.unlink(missing_ok=True)
        return destination

    def checked_portraits(self, job, portraits, state=None, *, allow_unknown_gender=False):
        cast = self.cli('characters', job)['characters']
        state = self.api.job(job) if state is None else state
        genders = {person.get('source_id'): (person.get('source_gender') or '').lower()
                   for person in (state.get('cast_members') or [])}
        return self.map_portraits(cast, portraits, genders, allow_unknown_gender=allow_unknown_gender)

    def reviewed_portraits(self, row, job, state, portraits, *, approved):
        if not state.get('cast_members'):
            raise CastAnalysisEmpty('原视频分析已结束，平台未识别到可替换的人物，请人工核对原视频。')
        cast = self.ordered_cast(state['cast_members'])
        genders = [(role.get('source_gender') or '').lower() for role in cast]
        raw = ((state.get('analysis') or {}).get('gemini') or {}).get('on_screen_characters') or []
        analyzed = {role['id']: role for role in raw if isinstance(role, dict) and 'id' in role}
        lines = []
        descriptions = {}
        details = {}
        for i, (role, gender) in enumerate(zip(cast, genders), 1):
            sid = role['source_id']
            detail = analyzed.get(sid, {})
            name = role.get('source_name') or detail.get('name') or sid
            appearance = detail.get('appearance') or role.get('source_appearance') or '平台未提供外貌描述'
            times = [span['start_s'] for span in detail.get('face_intervals') or []
                     if isinstance(span, dict) and isinstance(span.get('start_s'), (int, float))]
            face = f' · 首次露脸 {min(times):g} 秒' if times else ''
            label = {'male': '男', 'female': '女'}.get(gender, '性别未确认')
            description = ' '.join(str(appearance).split())
            descriptions[sid] = {'name': name, 'appearance': description}
            details[sid] = (label, face)
            lines.append(f'第 {i} 张 · {name}（{label}）{face}\n{description}')
        listing = '\n\n'.join(lines)
        path = self.dir / 'cast-reviews' / (identifier(row['record_id']) + '.json')
        saved = json.loads(path.read_text()) if path.exists() else {}
        source_snapshot = {'job_id': job, 'roles': list(descriptions), 'listing': listing}
        previous = saved.get('snapshot')
        same_analysis = saved.get('source_snapshot', previous) == source_snapshot
        snapshot = previous if same_analysis else source_snapshot
        cell = row['fields'].get(CAST_FIELD)
        current_listing = (''.join(part.get('text', '') for part in cell if isinstance(part, dict))
                           if isinstance(cell, list) else text(cell))
        confirmed = approved and same_analysis and current_listing == snapshot['listing']

        if len(cast) == 1 and len(portraits) == 1:
            try:
                return self.map_portraits(cast, portraits, allow_unknown_gender=approved,
                                          confirmed_cast=confirmed)
            except MultiPersonUnsupported as error:
                if confirmed or genders[0] not in {'female', 'male'}:
                    reason = str(error)
                else:
                    raise
        elif len(cast) == 2 and set(genders) == {'female', 'male'} and len(portraits) == 2 and not saved:
            by_gender = dict(zip(genders, snapshot['roles']))
            detected = [detect_gender(path) for path in portraits]
            if set(detected) == set(by_gender):
                return {by_gender[gender]: portrait for gender, portrait in zip(detected, portraits)}
            reason = '两张参考图无法明确按一男一女自动匹配'
        elif confirmed:
            try:
                return self.map_portraits(cast, portraits, allow_unknown_gender=True, confirmed_cast=True)
            except MultiPersonUnsupported as error:
                reason = str(error)
        else:
            reason = f'识别到 {len(cast)} 个角色，需要确认参考图对应关系'
        if not same_analysis:
            # Keep a usable source listing if the optional text service is unavailable or interrupted.
            save_private(path, {'snapshot': source_snapshot})
            if os.getenv('REPLICA_CAST_TEXT_ZH') == '1':
                try:
                    localized = localize_cast_text(descriptions)
                except Exception as error:
                    print('  中文人物描述暂不可用，使用 Replica 原描述：', type(error).__name__, flush=True)
                else:
                    localized_lines = []
                    for i, sid in enumerate(descriptions, 1):
                        name = localized[sid]['name']
                        description = localized[sid]['appearance']
                        label, face = details[sid]
                        localized_lines.append(f'第 {i} 张 · {sid} {name}（{label}）{face}\n{description}')
                    snapshot = {**source_snapshot, 'listing': '\n\n'.join(localized_lines)}
                    save_private(path, {'snapshot': snapshot, 'source_snapshot': source_snapshot})
        raise CastInputNeeded(snapshot['listing'], reason)

    def portrait_ready(self, job_id, source_id, timeout=60):
        deadline = time.time() + timeout
        while time.time() < deadline:
            for person in (self.api.job(job_id).get('cast_members') or []):
                if person.get('source_id') == source_id and person.get('portrait_file'):
                    return True
            time.sleep(5)
        return False

    def refresh_translation_session(self):
        if self.auth_mode == 'browser':
            identity = self.api.authenticate()
            if identity['account_id'] != self.auth['account_id']:
                raise ReplicaError('account_changed', '译制登录账号与原回执不一致')

    def translation_job(self, job_id):
        try:
            return self.api.job(job_id)
        except ReplicaError as error:
            if self.auth_mode != 'browser' or error.code != 'authentication_required':
                raise
        self.refresh_translation_session()
        return self.api.job(job_id)

    def translate(self, job_id, lang, mode='original'):
        if self.delivery_only:
            raise ReplicaError('result_unknown', '守护续接不可提交译制')
        trim = {'remove_cta': True, 'remove_gameplay': False} if mode == 'original' else None
        self.refresh_translation_session()
        self.check_claim()
        if self.product == AFMUSE:
            require_job_product(self.translation_job(job_id), AFMUSE)
        result = translate_many(self.api, [job_id], self.ck, [lang], parts=('text', 'voice'),
                                input_mode=mode, trim=trim)
        res = result['results'][0]
        if not res.get('ok'):
            raise RuntimeError('翻译未提交：' + str(res.get('code')))
        for _ in range(240):
            try:
                job = self.translation_job(job_id)
            except ReplicaError as error:
                if error.code not in {'read_failed', 'rate_limited', 'temporarily_rejected'} and not (
                        error.status is not None and error.status >= 500):
                    raise
                # This job is already accepted. Retry its status read only.
                time.sleep(max(20, error.retry_after or 0))
                continue
            ko = ((job.get('translation') or {}).get('languages') or {}).get(lang) or {}
            if ko.get('status') == 'completed':
                break
            if ko.get('status') in {'failed', 'error'}:
                raise RuntimeError('翻译失败')
            time.sleep(20)
        else:
            raise RuntimeError('翻译超时')
        return self.download_pool_translation(job_id, lang)

    def download_pool_translation(self, job_id, lang):
        checkpoint = (self.dir / 'guard-downloads' / f'{identifier(self.active_record)}.json'
                      if self.delivery_only else None)
        args = ('download', job_id, '--step', 'translation', '--languages', lang,
                '--output-dir', str(self.dir / 'translations'))
        got = self.cli(*args, checkpoint=checkpoint) if checkpoint else self.cli(*args)
        videos = [item for item in got['results'] if item.get('ok') and item.get('kind') == 'video'
                  and item.get('id') == job_id and item.get('language') == lang]
        if len(videos) != 1:
            raise ReplicaError('invalid_media', '未找到唯一匹配原任务和目标语言的翻译视频')
        return Path(videos[0]['path'])

    def read_pool_translation(self, job_id, lang):
        job = self.translation_job(job_id)
        require_job_product(job, self.product)
        if job.get('id') != job_id:
            raise MultiPersonUnsupported('译制任务身份不匹配')
        saved = self.ck.get('translations', job_id) or {}
        attempts = [item for item in saved.get('attempts', [])
                    if lang in (item.get('options') or {}).get('languages', [])]
        expected_trim = {'remove_cta': True, 'remove_gameplay': False}
        if len(attempts) != 1:
            raise ReplicaError('result_unknown', '缺少唯一的本语言请求回执')
        attempt = attempts[0]
        options = attempt['options']
        receipt = attempt.get('receipt') or {}
        if (attempt.get('stage') not in {'accepted', 'complete'} or receipt.get('id') != job_id
                or receipt.get('last_action') != 'translate' or type(receipt.get('revision')) is not int
                or type(job.get('revision')) is not int or job['revision'] < receipt['revision']
                or options.get('input') != 'original' or options.get('parts') != ['text', 'voice']
                or options.get('trim') != expected_trim):
            raise ReplicaError('result_unknown', '译制回执未确认或译制参数变化')
        phase = language_state(job, lang, options['parts'], options.get('source_language'),
                               input_mode=options['input'], trim=expected_trim)
        if phase in {'waiting', 'running'} and job.get('status') not in {'error', 'interrupted'}:
            raise ReplicaError('translation_pending', '原译制任务仍在等待平台完成')
        if phase != 'ready':
            raise MultiPersonUnsupported('原语言结果未通过交付核验')
        result = job['translation']['languages'][lang]
        removed = result.get('trim_removed')
        if type(removed) is not list or any(item != 'cta' for item in removed):
            raise MultiPersonUnsupported('平台的裁剪结果与译制请求不一致')
        return result['video_file']

    def check_recovery_translation(self):
        if self.recovery_translation:
            job, lang, filename = self.recovery_translation
            if self.read_pool_translation(job, lang) != filename:
                raise ClaimChanged('回填前平台原译制文件变化')

    def translation_link_binding(self, row, job):
        ids = link_ids(row['fields'].get('关联原素材'))
        if len(ids) != 1:
            return None
        fields = self.record(MAIN, ids[0])
        if product_value(row['fields']) == AFMUSE:
            originals = fields.get('竞品素材（图片/视频/Playable）去除男频') or []
            if len(originals) != 1:
                return None
            return {'record_id': ids[0], 'job_id': job, 'product': AFMUSE,
                    'source': {key: originals[0].get(key) for key in ('file_token', 'name', 'size')}}
        if (text(fields.get('母版任务ID')) != job or text(fields.get('母版状态')) != '已换好'
                or not fields.get('竞品素材（图片/视频/Playable）去除男频') or not fields.get('复刻母版')):
            return None
        return {'record_id': ids[0], **{
            key: [{field: item.get(field) for field in ('file_token', 'name', 'size')}
                  for item in fields[key]]
            for key in ('竞品素材（图片/视频/Playable）去除男频', '复刻母版')
        }}

    def prepare_pool_translation(self, row, lang, path, progress, *, resume_only=False, tag=None, announce=True):
        rid = row['record_id']
        job = progress['job_id']
        self.swap_audit.update(job_id=job, language=lang)
        if progress.get('batch') and progress.get('linked_source'):
            if self.translation_link_binding(row, job) != progress['linked_source']:
                raise MultiPersonUnsupported('关联母版与原译制任务的绑定变化，保留原结果')
        if resume_only and not progress.get('story') and not progress.get('final'):
            current = self.read_pool_translation(job, lang)
            if self.recovery_translation and current != self.recovery_translation[2]:
                raise ClaimChanged('平台原译制文件变化')
            story = self.download_pool_translation(job, lang)
            if self.read_pool_translation(job, lang) != current:
                raise MultiPersonUnsupported('下载期间原译制文件变化')
            progress['story'] = {'path': str(story.resolve()), 'sha256': sha256_file(story)}
            progress['video_file'] = current
            save_private(path, progress)
        final_info = progress.get('final')
        if final_info:
            final = self.translation_file(final_info)
        else:
            story_info = progress.get('story')
            if not story_info:
                story = self.translate(job, lang)
                progress['story'] = {'path': str(story.resolve()), 'sha256': hashlib.sha256(story.read_bytes()).hexdigest()}
                save_private(path, progress)
            else:
                story = self.translation_file(story_info)
            # Save the verified translation before attempting local delivery.
            if announce:
                self.put(self.pool_table, rid, {'复刻状态': '拼接中', '执行说明': '译制视频已生成，正在下载片尾并拼接。'})
            self.swap_audit['stage'] = '片尾下载'
            for delay in (5, 15, 30, None):
                try:
                    cta, cta_lang = self.cta_for(lang)
                    break
                except (ReplicaError, requests.RequestException) as error:
                    temporary = isinstance(error, requests.RequestException) or error.code in {
                        'read_failed', 'rate_limited', 'temporarily_rejected'}
                    if not temporary or delay is None:
                        raise ReplicaError('translation_cta_failed', '已生成的翻译视频已保存，片尾下载失败') from error
                    if announce:
                        self.put(self.pool_table, rid, {'执行说明': '译制视频已生成，片尾暂时无法下载，正在重试。'})
                    time.sleep(delay)
            self.swap_audit['stage'] = '翻译成品拼接'
            if self.product == AFMUSE:
                view = afmuse_logo_result(self.translation_job(job))
                story_seconds = view['report']['finish']['story_s']
                seconds = video_duration(story)
                if abs(seconds - story_seconds) > .25:
                    if abs(seconds - view['report']['finish']['duration_s']) > .25:
                        raise ReplicaError('invalid_media', 'Afmuse 译制结果时长与原主体和片尾均无法匹配')
                    story = prepare_afmuse_story(story, story_seconds, path.parent / f'{rid}-{lang}-afmuse.mp4')
            final = self.assemble(story, cta, tag or rid[-8:])
            progress.update(final={'path': str(final.resolve()), 'sha256': hashlib.sha256(final.read_bytes()).hexdigest()},
                            cta_language=cta_lang)
            save_private(path, progress)
        return final

    def finish_pool_translation(self, row, lang, path, progress, *, resume_only=False):
        rid, f = row['record_id'], row['fields']
        final = self.prepare_pool_translation(row, lang, path, progress, resume_only=resume_only)
        job = progress['job_id']
        self.swap_audit['stage'] = '翻译成品回填'
        name = text(f.get('需求名称'))
        self.deliver_swap(rid, [final], [f'{name}.mp4'],
                          f'复用任务 {job[:8]} 的译制视频，已接上 {progress["cta_language"]} 片尾')
        print('  done', name, '->', final)

    def translation_file(self, saved):
        path = Path(saved['path'])
        if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != saved['sha256']:
            raise MultiPersonUnsupported('已有译制文件与记录的哈希不符，请核对原任务和成品')
        return path

    def bind_translation_row(self, row, status=None):
        self.product = product_value(row['fields'])
        self.active_record = row['record_id']
        self.expected_signature = input_signature(row)
        self.claim_portraits = None
        self.expected_status = status if status is not None else text(row['fields'].get('复刻状态'))

    def submit_translation_group(self, members, source):
        """Submit distinct languages together and leave each row ready for read-only delivery."""
        with ExitStack() as locks:
            admitted = []
            for row, lang in members:
                rid = identifier(row['record_id'])
                fd = acquire(record_lock_path(self.dir, rid))
                if fd is None:
                    continue
                locks.callback(os.close, fd)
                path = self.dir / 'translation-resume' / f'{rid}.json'
                self.bind_translation_row(row)
                if path.exists():
                    continue
                try:
                    live = self.check_claim()
                except ClaimChanged:
                    continue
                if not live['fields'].get('复刻结果'):
                    admitted.append((row, lang, path))
            if len({lang for _, lang, _ in admitted}) < 2:
                return set()

            leader = admitted[0][0]
            self.bind_translation_row(leader)
            link, video, digest = source
            if link:
                master = self.ensure_master(link)
            else:
                if sha256_file(video) != digest:
                    raise ClaimChanged('译制原视频内容变化')
                master = (self.ensure_afmuse_master(video) if self.product == AFMUSE
                          else {'path': video, 'job_id': None})
            job = self.ensure_job(master)
            master_binding = self.translation_link_binding(leader, job) if link else None
            if link and not master_binding:
                raise ClaimChanged('关联素材母版与本次译制任务不一致')
            state = self.translation_job(job)
            if translation_input(state, input_mode='original')['code'] == 'job_busy':
                raise ReplicaError('translation_pending', '同源 Replica 任务仍在运行，下一轮重新核对')
            source_language = (state.get('translation') or {}).get('source_language')
            if not source_language and link:
                language_field = self.record(MAIN, link).get('文案语言')
                source_language = LANG.get(text(language_field[0] if isinstance(language_field, list)
                                                and language_field else language_field))

            bound = []
            for row, lang, path in admitted:
                if lang == source_language:
                    continue
                self.bind_translation_row(row)
                try:
                    self.check_claim()
                    progress = {'record_id': row['record_id'], 'account_id': self.auth['account_id'],
                                'signature': self.expected_signature, 'job_id': job, 'language': lang,
                                'source_signature': translation_source_signature(row),
                                'batch': True, 'linked_source': master_binding, 'source_sha256': digest}
                    if self.product == AFMUSE:
                        progress['product'] = AFMUSE
                    save_private(path, progress)
                    self.put(self.pool_table, row['record_id'],
                             {'复刻状态': '翻译中', '执行说明': '已领取，正在提交同一原视频的多语言译制。'})
                except ClaimChanged:
                    continue
                bound.append((row, lang))
            for row, _ in bound:
                self.bind_translation_row(row, '翻译中')
                self.check_claim()
            if link and self.translation_link_binding(leader, job) != master_binding:
                raise ClaimChanged('提交前母版绑定变化')
            languages = list(dict.fromkeys(lang for _, lang in bound))
            if languages:
                self.refresh_translation_session()
                result = translate_many(self.api, [job], self.ck, languages, parts=('text', 'voice'),
                                        source_language=source_language, input_mode='original',
                                        trim={'remove_cta': True, 'remove_gameplay': False})
                receipt = result['results'][0]
                print('  同源译制', job, ','.join(languages), receipt['code'], flush=True)
            return {row['record_id'] for row, _ in bound}

    def job_state(self, key):
        path = self.dir / 'jobs' / f'{key}.json'
        return json.loads(path.read_text()) if path.exists() else {}

    def save_job(self, key, value):
        path = self.dir / 'jobs' / f'{key}.json'
        save_private(path, value)

    def adopt_row_analysis(self, row, source):
        fields = row['fields'] if row else {}
        job_id = text(fields.get('Replica任务ID'))
        if not job_id or len(fields.get('原视频') or []) != 1 or fields.get('复刻结果'):
            return None
        job_id = identifier(job_id)
        self.adopted_job_id = job_id
        self.check_claim()
        state = self.api.job(job_id)
        phase, segments = swap_status(state)
        cast = state.get('cast_members') or []
        revision = state.get('revision')
        if (type(revision) is not int or step_state(state, 'analysis') != 'ready'
                or state.get('last_action') not in {'auto_analyze', 'analyze', 'upload'}
                or phase != 'waiting' or not segments or state.get('final_file') or state.get('completed_videos')
                or not cast or any(p.get('portrait_file') or p.get('keep_original') for p in cast)
                or any(part.get('video_file') for part in segments)):
            raise MultiPersonUnsupported('本行 Replica 任务还未完成分析、已有参考图或已有生成记录，请核对原任务。')
        source = Path(source)
        if not self.api.source_matches(job_id, state.get('source_file'), source.stat().st_size, sha256_file(source)):
            raise MultiPersonUnsupported('本行 Replica 任务的原视频与飞书附件不一致，请核对原任务。')
        self.check_claim()
        if self.api.job(job_id).get('revision') != revision:
            raise ReplicaError('read_failed', '核对原视频时 Replica 任务发生变化，请沿原任务再核对')
        return {'job_id': job_id, 'swaps': 0, 'analysis_record_id': row['record_id']}, state

    @property
    def bgm_disabled(self):
        return ENV.get('REPLICA_POOL_DISABLE_BGM') == '1'

    def original_audio_checkpoint(self, checkpoint, alternate, *, prepared=False):
        uploads = list(checkpoint.data.get('uploads', {}).values())
        cache = self.dir.resolve() / 'audio-cache'
        prepared = prepared or any(
            Path(path).resolve().is_relative_to(cache)
            for receipt in uploads if (path := (receipt.get('identity') or {}).get('path'))
        )
        if not prepared:
            return checkpoint
        if any(r.get('stage') in {'upload_intent', 'upload_unknown'} for r in uploads):
            raise MultiPersonUnsupported('原视频的历史去配乐上传回执未知，请先核对原任务。')
        return alternate

    @contextmanager
    def video_lock(self, key):
        path = self.dir / 'locks' / f'{key}.lock'
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('a') as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    def receipt_matches(self, job, state, prior, stage):
        receipt = (prior or {}).get('receipt') or {}
        ticket = receipt.get('queue_ticket')
        self.swap_audit.update(job_id=job, queue_ticket=ticket,
                               observed_ticket=state.get('queue_ticket'), stage=stage)
        return bool(ticket and prior.get('stage') == 'confirmed' and receipt.get('id') == job
                    and ticket == state.get('queue_ticket'))

    def failed_swap(self, job, tag, state):
        prior = Checkpoint(self.dir / 'ck' / (tag + '.json'), self.auth['account_id']).get('video_swaps', job) or {}
        matches = self.receipt_matches(job, state, prior, '平台失败')
        if prior.get('stage') in {'intent', 'unknown'}:
            return MultiPersonUnsupported('本行的生成回执未知，请核对原任务')
        if not matches:
            return RuntimeError('shared_swap_failure：共享视频任务报错，未找到属于本行的对应生成回执')
        return PlatformRejected(str(state.get('error') or state.get('message') or '原任务生成失败'))

    def shared_swap_is_terminal(self, job, state):
        ticket = state.get('queue_ticket')
        if (not ticket or state.get('last_action') != 'videos'
                or (state.get('step_states') or {}).get('analysis') != 'done'
                or state.get('retrying') or (state.get('dashboard') or {}).get('running')):
            return False
        confirmed = 0
        for path in (self.dir / 'ck').glob('*.json'):
            data = json.loads(path.read_text())
            prior = (data.get('video_swaps') or {}).get(job)
            if prior:
                if prior.get('stage') != 'confirmed':
                    return False
                receipt = prior.get('receipt') or {}
                if receipt.get('id') == job and receipt.get('queue_ticket') == ticket:
                    confirmed += 1
            for retired in data.get('retired_video_swaps') or []:
                receipt = retired.get('receipt') or {}
                if (retired.get('job_id') == job and retired.get('stage') == 'confirmed'
                        and receipt.get('id') == job and receipt.get('queue_ticket') == ticket):
                    confirmed += 1
        return confirmed == 1

    def retire_terminal_failed_swap(self, owned, tag, *, cast_row=None, current_job=None, current_state=None):
        """Archive a verified terminal-failed swap on explicit user Continue so the row can retry safely."""
        continuing = (self.expected_status == '继续执行'
                      or text((cast_row or {}).get('fields', {}).get('复刻状态')) == '继续执行')
        if self.delivery_only or not continuing:
            return None
        paid = owned.data.get('video_swaps') or {}
        if len(paid) != 1:
            return None
        old_job, prior = next(iter(paid.items()))
        if prior.get('stage') != 'confirmed':
            return None
        if self.active_record and unresolved_row_receipts(self.dir, self.active_record):
            return None
        old_state = current_state if (old_job == current_job and current_state is not None) else self.api.job(old_job)
        if (old_state.get('id') not in {None, old_job}
                or _platform_running(old_state)
                or old_state.get('status') not in {'error', 'interrupted'}
                or old_state.get('last_action') != 'videos'
                or not self.receipt_matches(old_job, old_state, prior, '核对历史失败回执')
                or old_state.get('final_file')
                or any(seg.get('video_file') for seg in old_state.get('segments') or [])):
            return None
        archived = {
            **prior,
            'job_id': old_job,
            'retired_at': time.time(),
            'retired_status': old_state.get('status'),
            'retired_error': str(old_state.get('error') or old_state.get('message') or '')[:500],
        }
        with owned.mutex:
            candidate = json.loads(json.dumps(owned.data))
            candidate.setdefault('retired_video_swaps', []).append(archived)
            candidate.get('video_swaps', {}).pop(old_job, None)
            candidate.get('portrait_roles', {}).pop(old_job, None)
            portraits = candidate.get('portraits')
            if isinstance(portraits, dict):
                for pkey in [k for k in portraits if k.startswith(f'{old_job}:')]:
                    portraits.pop(pkey, None)
            save_private(owned.path, candidate)
            owned.data = candidate
        print('  已归档历史终态失败回执，按继续执行重跑', tag, old_job, flush=True)
        return old_job

    def upload_swap_source(self, source, checkpoint):
        source = Path(source).resolve()
        # Upload receipts are keyed by exact path. Preserve the original path
        # and bytes of any previous intent, including across audio upgrades.
        uploads = Checkpoint(checkpoint, self.auth['account_id']).data.get('uploads', {})
        source_sha = sha256_file(source)
        cache = self.dir.resolve() / 'audio-cache'
        if uploads:
            if len(uploads) != 1:
                raise MultiPersonUnsupported('换人上传回执对应多个文件，请先核对原任务')
            identity = next(iter(uploads.values())).get('identity') or {}
            if not identity.get('path') or not identity.get('sha256'):
                raise MultiPersonUnsupported('换人上传回执缺少原文件身份，请先核对原任务')
            saved = Path(identity['path']).resolve()
            if ((saved != source and not saved.is_relative_to(cache / source_sha))
                    or not saved.is_file() or sha256_file(saved) != identity['sha256']):
                raise MultiPersonUnsupported('换人上传回执与原文件不匹配，请先核对原任务')
            source = saved
        elif ENV.get('REPLICA_POOL_AUDIO_PYTHON') and not self.bgm_disabled:
            source = self.prepare_swap_audio(source, source_sha, cache)
        if source.is_relative_to(cache / source_sha):
            self.swap_audit['audio_job_input'] = {'path': str(source), 'master_sha256': source_sha,
                                                  'sha256': sha256_file(source)}
        try:
            result = self.cli('upload', str(source), '--yes', checkpoint=checkpoint)
        except CommandFailure as error:
            report = error.payload if isinstance(error.payload, dict) else {}
            entries = report.get('results') or []
            if (len(entries) != 1 or entries[0].get('code') != 'result_unknown'
                    or entries[0].get('http_status') != 404):
                raise
            recovered = self.reconcile_swap_upload(source, checkpoint)
            if not recovered:
                raise
            return recovered
        return result['results'][0]['ids'][0]

    def reconcile_swap_upload(self, source, checkpoint):
        account = self.auth['account_id']
        pending = Checkpoint(checkpoint, account)
        key = hashlib.sha256(str(source).encode()).hexdigest()
        prior = pending.get('uploads', key)
        if not prior or prior.get('stage') not in {'upload_intent', 'upload_unknown'}:
            return None
        bound = {state.get('job_id') for path in (self.dir / 'jobs').glob('*.json')
                 for state in (json.loads(path.read_text()),)}
        for path in (self.dir / 'ck').glob('*.json'):
            data = json.loads(path.read_text())
            if data.get('account_id') != account:
                continue
            bound.update(data.get('video_swaps') or {})
            bound.update(job for receipt in (data.get('uploads') or {}).values()
                         for job in receipt.get('ids') or [])
        result, proof = find_uploaded_source(self.api, prior, bound)
        save_private(self.dir / 'upload-reconciliation' / f"{prior['request_id']}.json",
                     {'at': time.time(), 'request_id': prior['request_id'], **proof})
        if result:
            self.check_claim()
            pending.put('uploads', key, {**prior, 'stage': 'uploaded', 'ids': result['ids'],
                                        'recovered_readonly': True, 'receipt_confirmed': False})
            return result['ids'][0]
        return None

    def prepare_swap_audio(self, source, source_sha, cache):
        whisper, demucs = (ENV.get(key) for key in ('REPLICA_POOL_AUDIO_WHISPER', 'REPLICA_POOL_AUDIO_DEMUCS'))
        if not whisper or not demucs:
            raise AudioReviewRequired('runtime_unavailable', '换人音频处理环境尚未配齐，请检查 Mini 的模型配置。')
        command = [ENV['REPLICA_POOL_AUDIO_PYTHON'], str(Path(__file__).with_name('replica_pool_audio.py').resolve()),
                   'prepare', '--auto', '--source', str(source), '--cache-dir', str(cache), '--whisper-model', whisper]
        reviewed = self.dir / 'audio-reviewed' / f'{source_sha}.wav'
        command += ['--reviewed-vocals', str(reviewed)] if reviewed.is_file() else ['--demucs-checkpoint', demucs]
        try:
            with self.video_lock('audio-worker'):
                result = subprocess.run(command, capture_output=True, text=True, timeout=600,
                                        env={**ENV, 'HF_HUB_OFFLINE': '1'})
        except (OSError, subprocess.TimeoutExpired) as error:
            raise AudioReviewRequired('runtime_unavailable', '换人音频检查未完成，请检查 Mini 音频进程。') from error
        if result.returncode not in {0, 2}:
            self.swap_audit['audio_error'] = result.stderr[-2000:]
            raise AudioReviewRequired('runtime_unavailable', '换人音频检查失败，请检查 Mini 音频日志。')
        try:
            receipt = json.loads(result.stdout)
            if result.returncode == 2 and receipt['status'] == 'needs_audio_review':
                raise AudioReviewRequired(receipt['code'], receipt['message'], windows=receipt['windows_seconds'])
            mode = receipt['validation']['audio_preflight']
            if receipt['status'] != 'ready' or receipt['source_sha256'] != source_sha or mode not in {'original', 'dialogue_only'}:
                raise ValueError('Audio receipt does not match this source')
            prepared = (Path(receipt['directory']) / 'swap_input.mp4').resolve()
            if not prepared.is_relative_to(cache / source_sha) or sha256_file(prepared) != receipt['prepared_sha256']:
                raise ValueError('Prepared media does not match its receipt')
            if mode == 'original' and (receipt['prepared_sha256'] != source_sha or sha256_file(source) != source_sha):
                raise ValueError('Original media changed during preparation')
        except AudioReviewRequired:
            raise
        except (OSError, ValueError, KeyError, TypeError) as error:
            raise AudioReviewRequired('receipt_mismatch', '换人音频检查回执与本条原视频不匹配，请核对后继续。') from error
        self.swap_audit['audio_preflight'] = mode
        if self.active_record and mode == 'dialogue_only':
            self.put(self.pool_table, self.active_record, {'执行说明': '已自动去除检测到的配乐并核对口播，开始上传换人副本。'})
        return source if mode == 'original' else prepared

    def swap(self, master, tag, portraits, post=None, languages=None, *, allow_unknown_gender=False, cast_row=None):
        """同一视频共用一个任务：第一次分析+换人，之后换参考图并 force_new 重新生成。"""
        key = self.swap_source_key(sha256_file(Path(master['path']))[:16], tag)
        with self.video_lock(key):
            owned = Checkpoint(self.dir / 'ck' / f'{tag}.json', self.auth['account_id'])
            paid = owned.data.get('video_swaps') or {}
            resume_job = master.get('resume_job')
            legacy_key = key
            cache = self.job_state(key)
            state = None
            table_job = text((cast_row or {}).get('fields', {}).get('Replica任务ID'))
            original_audio_key = key + '-original-audio'
            if self.delivery_only and (tag != self.recovery_tag or
                    (paid.get(self.recovery_job) or {}).get('stage') != 'confirmed'):
                raise MultiPersonUnsupported('缺少本次领取的已确认换人回执')
            if paid and self.job_state(original_audio_key).get('job_id') in paid:
                key = original_audio_key
            elif not paid and table_job and table_job != cache.get('job_id'):
                raw_cache = self.job_state(original_audio_key)
                if (not cache.get('job_id') or cache.get('analysis_pending')) and (
                        not raw_cache.get('job_id') or raw_cache.get('analysis_pending')):
                    adopted = self.adopt_row_analysis(cast_row, master['path'])
                    if adopted:
                        cache, state = adopted
                        self.save_job(key, cache)
                        print('  复用本行已完成的 Replica 分析', cache['job_id'], flush=True)
            if self.bgm_disabled and not paid and not cache.get('analysis_record_id'):
                source_ck = self.dir / 'ck' / f'{key}.json'
                original_audio_ck = source_ck.with_name(original_audio_key + '.json')
                chosen = self.original_audio_checkpoint(
                    Checkpoint(source_ck, self.auth['account_id']),
                    Checkpoint(original_audio_ck, self.auth['account_id']),
                    prepared=bool(cache.get('audio_job_input')),
                )
                if chosen.path == original_audio_ck:
                    key = original_audio_key
            if key != legacy_key:
                cache = self.job_state(key)
            job = cache.get('job_id')
            if resume_job and job != resume_job:
                raise MultiPersonUnsupported('原视频的共享任务与旧版换人票据不一致')
            if paid and job not in paid and (not cast_row or not job):
                if self.retire_terminal_failed_swap(owned, tag, cast_row=cast_row):
                    paid = owned.data.get('video_swaps') or {}
                else:
                    raise MultiPersonUnsupported('原生成回执与当前任务不一致，停止恢复，未重新提交')
            source_checkpoints = self.dir / 'ck'
            if self.delivery_only and job != self.recovery_job:
                raise MultiPersonUnsupported('同源共享任务与本行原回执不一致')
            if not job:
                job = self.upload_swap_source(master['path'], source_checkpoints / f'{key}.json')
                cache = {'job_id': job, 'swaps': 0, 'analysis_pending': True}
                if self.swap_audit.get('audio_job_input'):
                    cache['audio_job_input'] = self.swap_audit.pop('audio_job_input')
                self.save_job(key, cache)
            if cast_row and cache.get('analysis_record_id') == cast_row['record_id']:
                self.adopted_job_id = job
                self.check_claim()
            state = state if state is not None else self.api.job(job)
            require_job_product(state, self.product)
            # A terminal task can still supply a role list. Stop for confirmation
            # before re-uploading this source or acting on an older billing receipt.
            if cast_row and state.get('cast_members') and (state.get('status') in {'error', 'interrupted'}
                                                            or (paid and job not in paid)):
                self.reviewed_portraits(cast_row, job, state, portraits, approved=allow_unknown_gender)
            if paid and job not in paid:
                if self.retire_terminal_failed_swap(owned, tag, cast_row=cast_row):
                    paid = owned.data.get('video_swaps') or {}
                else:
                    raise MultiPersonUnsupported('原生成回执与当前任务不一致，停止恢复，未重新提交')
            if state.get('status') in {'error', 'interrupted'} and not _platform_running(state):
                if resume_job:
                    raise self.failed_swap(job, tag, state)
                if paid and job in paid and not self.adopted_job_id:
                    if self.retire_terminal_failed_swap(owned, tag, cast_row=cast_row,
                                                        current_job=job, current_state=state):
                        paid = owned.data.get('video_swaps') or {}
                if paid or self.adopted_job_id or not self.shared_swap_is_terminal(job, state):
                    raise self.failed_swap(job, tag, state)
                # Keep the old upload and all paid receipts. The replacement has a
                # stable journal so a crash or unknown upload cannot cause replay.
                retired = job
                replacement = source_checkpoints / f'{key}-after-{identifier(retired)}.json'
                job = self.upload_swap_source(master['path'], replacement)
                if job == retired:
                    raise RuntimeError('替换共享任务仍返回原失败任务，停止提交')
                cache = {'job_id': job, 'swaps': 0, 'analysis_pending': True, 'retired_job': retired}
                if self.swap_audit.get('audio_job_input'):
                    cache['audio_job_input'] = self.swap_audit.pop('audio_job_input')
                self.save_job(key, cache)
                print('  已隔离其他记录的失败任务，沿用新上传回执', retired, job, flush=True)
            if cache.get('analysis_pending'):
                if step_state(state, 'analysis') != 'ready':
                    try:
                        self.cli('status', job, '--wait-for', 'analysis', '--timeout', '1500', '--interval', '6')
                    except CommandFailure:
                        state = self.api.job(job)
                        if state.get('status') not in {'error', 'interrupted'} and step_state(state, 'analysis') != 'ready':
                            raise
                    else:
                        state = self.api.job(job)
                if state.get('status') in {'error', 'interrupted'} and not _platform_running(state):
                    raise self.failed_swap(job, tag, state)
                if step_state(state, 'analysis') != 'ready':
                    raise ReplicaError('read_failed', '暂时无法确认已完成分析，保留原任务')
                cache.pop('analysis_pending')
                self.save_job(key, cache)
            force = any(bool(seg.get('video_file')) for seg in (state.get('segments') or []))
            job_src = ((state.get('translation') or {}).get('source_language') or '')
            wanted = [code for code in (languages or []) if code]
            if (job_src or self.delivery_only) and wanted and any(code != job_src for code in wanted):
                raise SwapLanguageUnsupported(
                    f'换人+换语言暂不支持（源语言 {job_src}，目标 {"、".join(wanted)}）；'
                    f'需求池只做原语言换人，翻译请走原视频')
            own = self.dir / 'ck' / f'{tag}.json'
            checkpoint = Checkpoint(own, self.auth['account_id'])
            prior = checkpoint.get('video_swaps', job)
            recovering = prior and (self.recover_confirmed or prior.get('stage') == 'confirmed')
            original_roles = checkpoint.get('portrait_roles', job) if recovering else None
            if cast_row and not recovering:
                if prior and prior.get('stage') in {'intent', 'unknown'}:
                    raise MultiPersonUnsupported('上次生成回执未知，只能只读核对原任务，禁止重新提交')
                mapping = self.reviewed_portraits(cast_row, job, state, portraits, approved=allow_unknown_gender)
                prepared, resized = self.preflight_portraits(portraits)
            else:
                prepared, resized = self.preflight_portraits(portraits)
                if original_roles:
                    if len(original_roles) != len(portraits) or len(set(original_roles)) != len(original_roles):
                        raise MultiPersonUnsupported('原生成的参考图绑定记录不匹配，停止恢复，未重新提交')
                    mapping = dict(zip(original_roles, portraits))
                else:
                    mapping = self.checked_portraits(job, portraits, state, allow_unknown_gender=allow_unknown_gender)
            ports_sig = hashlib.sha256('|'.join(hashlib.sha256(Path(x).read_bytes()).hexdigest() for x in portraits).encode()).hexdigest()[:16]
            mapping = dict(zip(mapping, prepared))
            if resized:
                self.swap_audit['portrait_resizes'] = resized
                if self.active_record:
                    self.put(self.pool_table, self.active_record, {'执行说明': portrait_resize_note('', resized)})
            if prior and prior.get('stage') in {'intent', 'unknown'}:
                raise MultiPersonUnsupported('上次生成回执未知，只能只读核对原任务，禁止重新提交')
            if recovering:
                self.check_recovery(job, state, mapping, prior, checkpoint)
                print('  恢复原生成，仅查询', tag, job, flush=True)
                self.wait_swap(job, tag)
                return self.collect_swap(job, tag, post, cache, key, ports_sig)
            same_request = cache.get('last_tag') == tag and cache.get('last_ports') == ports_sig
            legacy = cache.get('portrait_policy') != PORTRAIT_POLICY
            if same_request and legacy and not self.redo_unverified:
                raise MultiPersonUnsupported('历史换人片段未通过当前参考图顺序校验，请人工确认；不自动复用或重新生成')
            if same_request and not legacy:
                raise MultiPersonUnsupported('历史片段缺少本行生成回执，保留已有成品，请人工核对')
            if cast_row:
                checkpoint.put('portrait_roles', job, list(mapping))
            if resized:
                checkpoint.put('portrait_inputs', job, [hashlib.sha256(path.read_bytes()).hexdigest() for path in portraits])
            own.parent.mkdir(parents=True, exist_ok=True)
            for source_id, portrait in mapping.items():
                try:
                    self.cli('portrait', job, str(portrait), '--source-id', source_id, '--replace', checkpoint=own)
                except RuntimeError as error:
                    if 'result_unknown' not in str(error):
                        raise
                    if not self.portrait_ready(job, source_id):
                        self.cli('portrait', job, str(portrait), '--source-id', source_id, '--replace',
                                 checkpoint=own.with_suffix(f'.retry-{source_id}.json'))
                    if not self.portrait_ready(job, source_id):
                        raise RuntimeError(f'{source_id} 参考图上传未生效')
            try:
                self.cli('swap', job, '--yes', *(['--force-new'] if force else []), checkpoint=own)
            except (ClaimChanged, ClaimReadFailed):
                raise
            except RuntimeError:
                state = self.api.job(job)
                if state.get('status') in {'error', 'interrupted'} and not _platform_running(state):
                    raise self.failed_swap(job, tag, state)
                raise
            self.wait_swap(job, tag)
            return self.collect_swap(job, tag, post, cache, key, ports_sig)

    def wait_swap(self, job, tag):
        try:
            self.cli('status', job, '--wait-for', 'swap', '--timeout', '3600', '--interval', '15', timeout=3700)
        except CommandFailure as error:
            state = self.api.job(job)
            if _platform_running(state):
                raise ReplicaError('read_failed', '已保留本行生成回执，平台仍在处理或自动切换模型，请稍后继续查询原任务') from error
            if state.get('status') in {'error', 'interrupted'} or (state.get('dashboard') or {}).get('has_error'):
                raise self.failed_swap(job, tag, state) from error
            self.verified_segment(job, tag, '核对轮询结果', state=state)
            if state.get('status') != 'completed':
                try:
                    phase, _ = swap_status(state)
                except ReplicaError:
                    phase = 'waiting'
                if phase != 'ready':
                    raise ReplicaError('read_failed', '已保留本行生成回执，暂未确认生成完成，请稍后继续查询原任务') from error

    def check_recovery(self, job, state, mapping, prior, checkpoint):
        if not self.receipt_matches(job, state, prior, '恢复生成'):
            raise MultiPersonUnsupported('原生成回执与当前任务不一致，停止恢复，未重新提交')
        current = {c['source_id']: c.get('portrait_file') for c in state.get('cast_members', [])}
        if current != prior.get('portraits') or set(mapping) != set(current):
            raise MultiPersonUnsupported('原生成的角色参考图已变化，停止恢复，未重新提交')
        for sid, path in mapping.items():
            saved = checkpoint.get('portraits', f'{job}:{sid}') or {}
            identity = saved.get('identity') or {}
            if (saved.get('stage') != 'portrait_uploaded' or saved.get('portrait_file') != current[sid]
                    or identity.get('sha256') != hashlib.sha256(path.read_bytes()).hexdigest()
                    or identity.get('bytes') != path.stat().st_size):
                raise MultiPersonUnsupported(f'{sid} 原参考图回执不匹配，停止恢复，未重新提交')

    def verified_segment(self, job, tag, stage, *, state=None):
        if state is None:
            state = self.api.job(job)
        if _platform_running(state):
            raise RuntimeError('原生成尚未完成，不能回填旧片段')
        if state.get('status') in {'error', 'interrupted'} or (state.get('dashboard') or {}).get('has_error'):
            raise self.failed_swap(job, tag, state)
        prior = Checkpoint(self.dir / 'ck' / f'{tag}.json', self.auth['account_id']).get('video_swaps', job)
        current = {c['source_id']: c.get('portrait_file') for c in state.get('cast_members', [])}
        if (not self.receipt_matches(job, state, prior, stage) or not current
                or current != prior.get('portraits')):
            raise MultiPersonUnsupported('生成完成时任务回执或角色图已变化，保留原回执，请人工核对')
        segments = state.get('segments') or []
        if not segments or any(not segment.get('video_file') for segment in segments):
            raise RuntimeError('生成结果没有片段文件')
        if len(segments) == 1:
            filename = segments[0]['video_file']
        else:
            filename = state.get('final_file')
            if not filename or not any(version.get('file') == filename
                                       for version in state.get('completed_videos') or []):
                raise RuntimeError('平台的多段结果尚无已确认的合并视频')
        fallback = swap_fallback_info(state)
        if fallback['models']:
            self.swap_audit['swap_models'] = fallback['models']
        if fallback['happywan']:
            self.swap_audit['happywan_fallback'] = True
        return (state['queue_ticket'], filename,
                (state.get('source_story') or {}).get('story_end_s') or segments[-1].get('end_s'),
                (state.get('translation') or {}).get('source_language') or '')

    def collect_swap(self, job, tag, post, cache, key, ports_sig, *, restore_prepared_audio=False):
        original = self.verified_segment(job, tag, '下载前核验')
        ticket, filename, story_end, src_lang = original
        url = media_url(f'/api/jobs/{job}/files/{quote(filename)}?download=1', job)
        out = self.dir / 'swaps' / f'{tag}-raw.mp4'
        out.parent.mkdir(parents=True, exist_ok=True)
        partial = out.with_suffix('.mp4.part')
        for attempt, delay in enumerate((15, 30, 60, None)):
            self.check_claim()
            try:
                if attempt and self.verified_segment(job, tag, '重试下载') != original:
                    raise MultiPersonUnsupported('原生成回执与当前任务不一致，停止下载')
                self.swap_audit.update(stage='成品下载', attempt=attempt + 1)
                with self.api.session.get(url, stream=True, timeout=(15, 300), allow_redirects=False) as response:
                    if response.status_code != 200:
                        response.raise_for_status()
                        raise RuntimeError('下载成品未返回完整文件')
                    with partial.open('wb') as stream:
                        for block in response.iter_content(1024 * 1024):
                            stream.write(block)
                    length = response.headers.get('Content-Length')
                    if (length and not response.headers.get('Content-Encoding')
                            and partial.stat().st_size != int(length)):
                        raise requests.exceptions.ChunkedEncodingError('下载文件长度不完整')
                if not partial.stat().st_size:
                    raise requests.exceptions.ChunkedEncodingError('下载文件为空')
                if self.verified_segment(job, tag, '下载后核验') != original:
                    raise MultiPersonUnsupported('原生成回执与当前任务不一致，停止回填')
                partial.replace(out)
                break
            except (requests.Timeout, requests.ConnectionError, requests.exceptions.ChunkedEncodingError,
                    requests.HTTPError, ReplicaError) as error:
                if isinstance(error, ReplicaError) and not (error.retryable or error.code in
                        {'rate_limited', 'temporarily_rejected'}):
                    raise
                if isinstance(error, requests.HTTPError) and (error.response is None or
                        error.response.status_code not in {408, 429, 500, 502, 503, 504}):
                    raise
                if delay is None:
                    raise RuntimeError('swap_download_exhausted') from error
                note = '平台已生成，成品下载暂时中断，正在按本行原票据重试下载。'
                print('下载重试', self.active_record or tag, job, ticket, attempt + 1, flush=True)
                if self.active_record and not attempt and not restore_prepared_audio:
                    self.put(self.pool_table, self.active_record, {'执行说明': note})
                time.sleep(delay)
            finally:
                partial.unlink(missing_ok=True)
        self.swap_audit.update(stage='成品拼接', tag=tag, filename=filename)
        if post and cache.get('audio_job_input') and (restore_prepared_audio or not self.bgm_disabled):
            with TemporaryDirectory(prefix=f'{tag}-audio-', dir=out.parent) as scratch:
                mixed = self.restore_swap_music(out, story_end, cache['audio_job_input'], Path(scratch) / 'mixed.mp4')
                extra = post(job, mixed, story_end, src_lang)
        else:
            extra = post(job, out, story_end, src_lang) if post else None
        if cache.get('last_tag') != tag or cache.get('last_ports') != ports_sig or cache.get('portrait_policy') != PORTRAIT_POLICY:
            cache['swaps'] = int(cache.get('swaps') or 0) + 1
        cache.update(last_tag=tag, last_ports=ports_sig, portrait_policy=PORTRAIT_POLICY)
        self.save_job(key, cache)
        return job, out, story_end, src_lang, extra

    def restore_swap_music(self, story, story_end, binding, output, *, include_tail=False):
        try:
            prepared = Path(binding['path']).resolve()
            root = self.dir.resolve() / 'audio-cache' / binding['master_sha256']
            if prepared.name != 'swap_input.mp4' or not prepared.is_relative_to(root):
                raise ValueError('Audio evidence belongs to a different source')
            manifest = verified_audio_cache(prepared.parent)
            if (manifest['prepared_sha256'] != binding['sha256']
                    or manifest['master_sha256'] != binding['master_sha256']
                    or manifest['validation']['audio_preflight'] != 'dialogue_only'):
                raise ValueError('Audio evidence does not match the original upload')
            end = float(story_end)
            checks = manifest['validation']
            background = prepared.with_name('bgm.wav')
            dialogue = None
            if checks.get('background_dialogue_detected') is not False:
                dialogue = prepared.with_name('vocals.wav')
                if not matches_prepared_dialogue(story, dialogue, end):
                    raise AudioReviewRequired(
                        'bgm_dialogue_mismatch', '成片已生成，原背景轨仍有对白，且成片口播与上传口播不完全一致，需试听混音。',
                        windows=checks.get('background_review_windows_seconds', ()))
                background = prepared.with_name('original_audio.wav')
            duration = inspect_audio(story).duration if include_tail else end
            restored = restore_bgm(story, background, output, source_start=0, source_end=duration, source_mix_end=end,
                                   rights_decision='verified_original_bgm', gain=1.0, dialogue_reference=dialogue)
        except (OSError, ValueError, TypeError, KeyError, subprocess.CalledProcessError) as error:
            if isinstance(error, AudioReviewRequired):
                raise
            raise AudioReviewRequired('bgm_restore_failed', '成片已生成，补回原配乐时未通过音轨或时间轴校验。') from error
        self.swap_audit['bgm_restored'] = True
        return restored

    def cta_for(self, lang):
        if self.product == AFMUSE:
            return afmuse_cta(self.api, lang, self.dir / 'cta')
        rows = self.api.request('GET', '/api/assembly-assets')
        want = f'builtin_cta_{lang}_cta' if lang else 'builtin_cta_cta'
        asset = next((a for a in rows if a['id'] == want), None)
        if self.delivery_only and lang and (not asset or asset.get('language') != lang):
            raise MultiPersonUnsupported('片尾库缺少已核验的目标语言素材')
        if not asset:
            asset = next(a for a in rows if a['id'] == 'builtin_cta_cta')
        dest = self.dir / 'cta' / (asset['id'] + '.mp4')
        size = asset.get('size_bytes')
        with self.video_lock('cta-' + asset['id']):
            if not dest.exists() or (size and dest.stat().st_size != size) or not dest.stat().st_size:
                try:
                    _fetch_asset(self.api, 'assembly-assets', asset['id'], dest, size=size)
                except ReplicaError as error:
                    if self.auth_mode != 'browser' or error.code != 'read_failed':
                        raise
                    # The browser bridge may list assets even when it cannot fetch the media.
                    device = ReplicaAPI.configured(auth_mode='device', expected_account=self.auth['account_id'])
                    device.authenticate()
                    _fetch_asset(device, 'assembly-assets', asset['id'], dest, size=size)
        return dest, asset.get('language') or 'en'

    def assemble(self, segment: Path, second: Path, tag, second_start=None):
        import subprocess as sp
        ffmpeg = shutil.which('ffmpeg', path=ENV['PATH'])
        if ffmpeg is None:
            raise RuntimeError('未找到 ffmpeg，无法本地拼接')
        final = self.dir / 'finals' / f'{tag}.mp4'
        final.parent.mkdir(parents=True, exist_ok=True)
        graph = ("[0:v]fps=30,scale=480:854,setsar=1,setpts=PTS-STARTPTS,format=yuv420p[v0];"
                 "[1:v]fps=30,scale=480:854,setsar=1,setpts=PTS-STARTPTS,format=yuv420p[v1];"
                 "[0:a]aresample=48000,asetpts=PTS-STARTPTS[a0];[1:a]aresample=48000,asetpts=PTS-STARTPTS[a1];"
                 "[v0][a0][v1][a1]concat=n=2:v=1:a=1[v][a]")
        tail = [] if second_start is None else ['-ss', str(second_start)]
        sp.run([ffmpeg, '-hide_banner', '-loglevel', 'error', '-i', str(segment),
                *tail, '-i', str(second), '-filter_complex', graph,
                '-map', '[v]', '-map', '[a]', '-r', '30', '-fps_mode', 'cfr',
                '-c:v', 'libx264', '-crf', '19', '-preset', 'medium', '-pix_fmt', 'yuv420p',
                '-c:a', 'aac', '-b:a', '192k', '-movflags', '+faststart', str(final), '-y'], check=True, env=ENV)
        sp.run([ffmpeg, '-v', 'error', '-i', str(final), '-f', 'null', '-'], check=True, env=ENV)
        return final


    def source_sig(self, source_id):
        """素材附件也要一致：素材换了原片就不算同一个需求。"""
        src = self.record(MAIN, source_id)
        atts = src.get('竞品素材（图片/视频/Playable）去除男频') or []
        return (atts[0].get('name'), atts[0].get('size')) if atts else ('', 0)

    def delivered_proof(self, rid, attachments):
        tag = rid[-8:]
        paths = sorted((self.dir / 'finals').glob(tag + '*.json'))
        tokens = [a.get('file_token') for a in attachments]
        journals = [json.loads(p.read_text()) for p in (self.dir / 'deliveries' / rid).glob('*.json')]
        for path in paths:
            proof = json.loads(path.read_text())
            hashes = proof.get('sha256')
            if not hashes and len(paths) == 1 and path.stem == tag:
                return proof
            if hashes and any(j.get('phase') == 'complete'
                              and [a.get('file_token') for a in j['attachments']] == tokens
                              and [a.get('sha256') for a in j['identity']] == hashes for j in journals):
                return proof
        return {}

    def duplicate(self, fields):
        """找一条已完成、且参数完全相同的需求，返回 (record_id, 复刻结果)。"""
        key = fingerprint(fields)
        if not key[0]:
            return None
        is_swap = text(fields.get('需求类型')) == '替换人物'
        mine = None if key[0].startswith('video:') else self.source_sig(key[0])
        rows = self.fe('POST', f'bitable/v1/apps/{APP}/tables/{self.pool_table}/records/search',
                                params={'page_size': 500, 'user_id_type': 'open_id'}, json={}).get('items', [])
        for row in rows:
            other = row['fields']
            if (other.get('产品') or AFIZZY) != self.product:
                continue
            if has_role_selection(row):
                continue
            if text(other.get('复刻状态')) != '已完成':
                continue
            if not (other.get('复刻结果') or []):
                continue
            if '完全相同' in text(other.get('执行说明')):
                continue  # 那条本身也是复制来的，不能当权威结果
            if fingerprint(other) == key and (mine is None or self.source_sig(key[0]) == mine):
                if is_swap:
                    proof = self.delivered_proof(row['record_id'], other['复刻结果'])
                    if ORIGINAL_VIDEO_SWAP not in (proof.get('tag') or ''):
                        continue
                    if self.expected_source_sha and proof.get('portrait_policy') == PORTRAIT_POLICY:
                        if proof.get('video') != self.expected_source_sha[:16]:
                            continue
                        portraits = [self.download(a, self.dir / 'portraits' /
                                     hashlib.sha256(a['file_token'].encode()).hexdigest()[:16] /
                                     Path(a['name']).name) for a in fields.get('人物参考图') or []]
                        ports = hashlib.sha256('|'.join(hashlib.sha256(p.read_bytes()).hexdigest()
                                                      for p in portraits).encode()).hexdigest()[:16]
                        if proof.get('ports') != ports:
                            continue
                return row['record_id'], other['复刻结果']
        return None


    # ---------- 主流程 ----------
    def run_row(self, row):
        self.adopted_job_id = None
        self.swap_audit = {'record_id': row['record_id'], 'name': text(row['fields'].get('需求名称'))}
        path = record_lock_path(self.dir, row['record_id'])
        fd = self.claim_fd if self.claim_fd is not None else acquire(path)
        if fd is None:
            print('  已有进程领取', row['record_id'], flush=True)
            return
        try:
            if self.expected_signature and not self.dry:
                self.claim_portraits = (row['fields'].get('人物参考图') or []
                                        if text(row['fields'].get('需求类型')) == '替换人物' else None)
                self.active_record = row['record_id']
                self.expected_status = text(row['fields'].get('复刻状态'))
            if self.claim_fd is not None and os.fstat(fd).st_ino != path.stat().st_ino:
                raise RuntimeError('领取锁身份不匹配')
            return self._run_row(row)
        finally:
            if self.claim_fd is None:
                os.close(fd)

    def portrait_gender_override(self, row):
        status = text(row['fields'].get('复刻状态'))
        approved = status == '继续执行'
        if self.dry or not self.expected_signature:
            return approved
        # The per-row checkpoint retains only the current input's confirmation.
        # The worker overwrites the table status before validating the portraits.
        saved = self.ck.get('portrait_review', 'current') or {}
        confirmation = {'signature': input_signature(row)}
        if self.recover_confirmed and status in BUSY:
            return saved == confirmation
        if approved:
            if saved != confirmation:
                self.ck.put('portrait_review', 'current', confirmation)
        elif saved:
            self.ck.put('portrait_review', 'current', None)
        return approved

    def run_selected_row(self, row, videos, links, refs, languages):
        rid, fields = row['record_id'], row['fields']
        name = text(fields.get('需求名称'))
        selected = fields[ROLE_SELECTION_FIELD]
        try:
            selected = list(bind_reference_order(selected, selected, refs))
        except ValueError as error:
            if isinstance(selected, list) and len(selected) != len(refs):
                raise ReferenceCorrectionNeeded(str(error)) from error
            raise MultiPersonUnsupported(str(error)) from error
        if self.test_record and not videos:
            raise MultiPersonUnsupported('测试表指定换人需要本行的原视频附件。')
        if fields.get('复刻结果') and not self.reuse_evidence:
            raise MultiPersonUnsupported('本行已有成品，请先核对现有成品与当前角色选择。')
        approved = self.portrait_gender_override(row)
        api_type = type(self.api) if self.delivery_only else ReplicaAPI
        try:
            browser = api_type.configured(auth_mode='browser', expected_account=self.auth['account_id'],
                                          confirm_paid=not self.delivery_only)
            authorization = browser.authenticate()
            browser.require_browser_role_selection()
        except ReplicaError as error:
            if not self.delivery_only and error.code in BROWSER_AUTH_CODES:
                if record_browser_auth_pause(self.dir, error) and not self.test_record:
                    self.notify(fields,
                                '【指定换人已熔断暂停】Replica 工作台浏览器登录桥未认证或暂不可用，'
                                '已暂停领取指定换人任务（不影响普通换人），请恢复登录后自动继续。',
                                owner=True)
                raise BrowserAuthWait(error) from error
            raise
        if not self.delivery_only:
            clear_browser_auth_pause(self.dir)
        self.put(self.pool_table, rid, {'复刻状态': '换人中', '执行说明': '已领取，正在核对指定角色与原成品。'})
        signature = input_signature(row)
        legacy_tag = f'{rid[-8:]}-selection-{identifier(rid)}-{signature}'
        tag = self.swap_media_tag(legacy_tag, selective=True)
        legacy = tag == legacy_tag
        source = self.swap_input(videos, links, legacy=legacy)
        refs = [self.download(att, self.dir / 'portraits' /
                              hashlib.sha256(att['file_token'].encode()).hexdigest() / Path(att['name']).name)
                for att in refs]
        checkpoint = Checkpoint(self.dir / 'ck' / f'{tag}.json', authorization['account_id'])
        if self.delivery_only and tag != self.recovery_tag:
            raise MultiPersonUnsupported('已确认票据与指定角色的原输入不符')
        source_key = self.swap_source_key(sha256_file(source), tag)
        scope = self.dir / 'selective-sources' / f'{identifier(rid)}-{source_key}.json'
        source_checkpoint = Checkpoint(scope, authorization['account_id'])
        paid = checkpoint.data.get('video_swaps') or {}
        recovery_job = self.recovery_job if self.delivery_only else None
        if legacy and not recovery_job:
            confirmed = [job for job, entry in paid.items() if entry.get('stage') == 'confirmed']
            if len(confirmed) != 1:
                raise MultiPersonUnsupported('缺少可唯一归属本行的旧版换人回执')
            recovery_job = confirmed[0]
        if paid or self.bgm_disabled:
            raw_path = scope.with_name(scope.stem + '-original-audio.json')
            raw = Checkpoint(raw_path, authorization['account_id'])
            if paid:
                if any(job in paid for receipt in raw.data.get('uploads', {}).values() for job in receipt.get('ids', [])):
                    source_checkpoint = raw
            else:
                previous = source_checkpoint.get('selective', 'source') or {}
                source_checkpoint = self.original_audio_checkpoint(
                    source_checkpoint, raw, prepared=previous.get('sha256') != previous.get('master_sha256'))
        if not self.reuse_evidence:
            pending = unresolved_row_receipts(self.dir, rid, ignore_checkpoint=checkpoint.path, ignore_delivery_tag=tag)
            if pending:
                raise MultiPersonUnsupported('这条需求的上一版换人回执未确认，请先核对原任务。')

        def review(job, roles, references):
            cast = self.ordered_cast(job['cast_members'])
            detected = ((job.get('analysis') or {}).get('gemini') or {}).get('on_screen_characters') or []
            appearances = {person.get('id'): person.get('appearance') for person in detected
                           if isinstance(person, dict) and isinstance(person.get('id'), str)}
            listing = '\n\n'.join(
                f"{role['source_id']} {role.get('source_name') or ''}（"
                f"{ {'male': '男', 'female': '女'}.get(role.get('source_gender'), '性别未确认')}）\n"
                f"{role.get('source_appearance') or appearances.get(role['source_id']) or '平台未提供外貌描述'}"
                for role in cast)
            snapshot = {'job_id': job['id'], 'listing': listing}
            previous = source_checkpoint.get('selective', 'cast_review')
            cell = fields.get(CAST_FIELD)
            observed = (''.join(piece.get('text', '') for piece in cell if isinstance(piece, dict))
                        if isinstance(cell, list) else text(cell))
            if previous != snapshot or observed != listing:
                if self.delivery_only:
                    raise MultiPersonUnsupported('角色清单变化，需要人工核对')
                source_checkpoint.put('selective', 'cast_review', snapshot)
                raise CastInputNeeded(listing, '已分析指定换人的人物组')
            if not approved and not checkpoint.get('video_swaps', job['id']):
                raise CastInputNeeded(listing, '请确认选中的角色及参考图顺序')
            return bind_reference_order(roles, selected, references)

        def prepare_references(job, mapping):
            if not checkpoint.get('video_swaps', job['id']):
                self.map_portraits(job['cast_members'], list(mapping.values()), allow_unknown_gender=approved,
                                   confirmed_cast=approved, selected=mapping)
            images, resized = self.preflight_portraits(list(mapping.values()))
            self.swap_audit['portrait_resizes'] = resized
            return dict(zip(mapping, images))

        def prepare_audio(path, digest):
            if ENV.get('REPLICA_POOL_AUDIO_PYTHON') and not self.bgm_disabled:
                return self.prepare_swap_audio(path, digest, self.dir.resolve() / 'audio-cache')
            return path

        def deliver_media(segments, windows, language, uploaded, directory):
            tail, start = ((source, windows[-1][1]) if legacy and videos and self.product == AFIZZY
                           else (self.cta_for(language)[0], 0))
            restore_music = uploaded['master_sha256'] != uploaded['sha256'] and not self.bgm_disabled
            final_path = directory / 'finished.mp4'
            with TemporaryDirectory(prefix='assemble-', dir=directory) as temporary:
                working = Path(temporary)
                output = assemble_delivery(segments, windows, tail, working / 'assembled.mp4',
                                           tail_start_ms=start, align_story_frames=True)
                if restore_music:
                    output = self.restore_swap_music(output, windows[-1][1] / 1000, {
                        **uploaded, 'path': uploaded['prepared_path'],
                    }, working / 'mixed.mp4', include_tail=True)
                output.replace(final_path)
            return final_path, restore_music

        def all_swap_api():
            device = ReplicaAPI.configured(auth_mode='device', expected_account=self.auth['account_id'], confirm_paid=True)
            return device, device.authenticate()

        try:
            final = run_selective_swap(browser, authorization, checkpoint, source_checkpoint, selected=selected,
                                       source=source, references=refs, prepare_audio=prepare_audio, review=review,
                                       prepare_references=prepare_references, deliver_media=deliver_media,
                                       check_claim=self.check_claim, languages=languages, adoption=self.reuse_evidence,
                                       all_swap_api=all_swap_api, product=self.product, recovery_job=recovery_job)
        except CastInputNeeded as request:
            self.wait_for_cast_input(row, request, '按人物清单上传选中角色的参考图，再改成「继续执行」。')
            return
        except ValueError as error:
            raise MultiPersonUnsupported(str(error)) from error
        path = Path(final['path'])
        subprocess.run(['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-i', str(path),
                        '-f', 'null', '-'], check=True, timeout=240, env=ENV)
        names = [f'{name}_仅换{"-".join(selected)}.mp4']
        note = f'按本行选角替换 {"、".join(selected)}。'
        if self.reuse_evidence:
            note += '已核对原视频、参考图及 Replica 原票据，复用已有成品。'
        if final.get('happywan_fallback'):
            note += '已自动切换 happywan 生成。'
        if final['bgm_restored']:
            note += '已补回原配乐并保留原口播及片尾。'
        info = {'tag': tag, 'record_id': rid, 'job_id': final['job_id'],
                'queue_ticket': final['ticket'], 'segments': final['segments'], 'selected_roles': selected}
        if final.get('happywan_fallback'):
            info['happywan_fallback'] = True
            info['swap_models'] = final.get('swap_models') or []
        existing = fields.get('复刻结果') or []
        if existing:
            if len(existing) != 1 or sha256_file(self.download(existing[0], checkpoint.path.parent /
                                                               f'{tag}-existing.mp4')) != final['sha256']:
                raise MultiPersonUnsupported('本行已有不同的成品附件，需人工核对。')
            self.deliver_swap(rid, [], [existing[0]['name']], note, existing=existing, saved_generation=info)
        else:
            self.deliver_swap(rid, [path], names, portrait_resize_note(note, self.swap_audit.get('portrait_resizes')),
                              saved_generation=info)

    def _run_row(self, row):
        if not supported_row(row, self.selective):
            return
        rid, f = row['record_id'], row['fields']
        if self.require_product and not has_selected_product(f):
            return
        try:
            self.product = product_value(f)
        except ReplicaError as error:
            raise MultiPersonUnsupported(str(error)) from error
        name = text(f.get('需求名称'))
        kind = text(f.get('需求类型'))
        langs = [LANG[name] for name in target_languages(f) if name in LANG]
        lang = langs[0] if langs else ''
        role = text(f.get('换人角色')) or (text(f.get('人物参考图')[0].get('name')).rsplit('.', 1)[0]
                                            if f.get('人物参考图') else '')
        links = link_ids(f.get('关联原素材'))
        videos = f.get('原视频') or []
        refs = f.get('人物参考图') or []
        # 先把输入校验干净，任何付费动作之前就停
        problems = []
        if not links and not videos:
            problems.append('必须关联素材或上传原视频（二选一）')
        if videos and len(videos) != 1:
            problems.append(f'原视频只能上传 1 个（当前 {len(videos)} 个）')
        if links and len(links) != 1 and not videos:
            problems.append('关联素材必须恰好一条')
        if kind not in {'替换logo', '替换语言', '替换人物'}:
            problems.append('需求类型为空或不受支持')
        if kind == '替换语言' and not lang:
            problems.append('替换语言必须选一个目标语言')
        if kind == '替换人物' and len(langs) > 1 and not all(langs):
            problems.append('目标语言有无法识别的选项')
        selected = has_role_selection(row)
        if kind == '替换人物' and not selected and not self.dry and unresolved_row_receipts(self.dir, rid):
            raise MultiPersonUnsupported('上次换人或交付回执未知，请先核对原任务')
        if problems:
            if not self.dry:
                self.put(self.pool_table, rid, {'复刻状态': '待补充信息',
                                     '执行说明': '；'.join(problems) + '；补齐后把「复刻状态」改成「继续执行」'})
            print('  [blocked]', name, '|', '；'.join(problems))
            return
        translation_path = self.dir / 'translation-resume' / f'{rid}.json'
        translation = None
        if kind == '替换语言' and not self.dry and translation_path.exists():
            translation = json.loads(translation_path.read_text())
            if (translation['account_id'] != self.auth['account_id'] or translation['record_id'] != rid
                    or translation['signature'] != input_signature(row) or translation['language'] != lang):
                raise MultiPersonUnsupported('当前输入与原翻译任务回执不匹配，请核对原任务')
            if f.get('复刻结果'):
                raise MultiPersonUnsupported('本行已有译制附件，请先核对成品写表回执')
            try:
                self.finish_pool_translation(row, lang, translation_path, translation,
                                             resume_only=bool(translation.get('batch')) or
                                             text(f.get('复刻状态')) != '继续执行')
            except ReplicaError as error:
                temporary = error.code in {'read_failed', 'rate_limited', 'temporarily_rejected'} or (
                    error.status is not None and error.status >= 500)
                if error.code != 'translation_pending' and not (translation.get('batch') and temporary):
                    raise
            return
        if self.delivery_only and kind == '替换语言':
            raise MultiPersonUnsupported('缺少原译制续接断点')
        if selected:
            if not self.dry:
                self.run_selected_row(row, videos, links, refs, langs)
            return
        same = None if self.delivery_only or (kind == '替换人物' and self.redo_unverified) else self.duplicate(f)
        if same:
            other, result = same
            if kind == '替换人物':
                proof = self.delivered_proof(other, result)
                if proof.get('portrait_policy') != PORTRAIT_POLICY:
                    raise MultiPersonUnsupported('相同需求的历史成品未通过当前参考图顺序校验，请人工确认；不自动复用或重新生成')
            if not self.dry and kind == '替换人物':
                self.deliver_swap(rid, [], [a['name'] for a in result],
                                  f'与 {other} 需求完全相同，直接复用已核验的成品', existing=result)
            elif not self.dry and kind == '替换语言':
                self.deliver_swap(rid, [], [a['name'] for a in result],
                                  f'与 {other} 需求完全相同，直接复用已核验的成品', existing=result)
            elif not self.dry:
                self.put(self.pool_table, rid, {'复刻结果': result, '复刻状态': '已完成',
                                     '执行说明': f'与 {other} 需求完全相同，直接复用那条的成品；如需重做请新建需求并说明'})
            print('  [duplicate]', name, '->', other)
            return
        direct = bool(videos)
        allow_unknown_gender = kind == '替换人物' and self.portrait_gender_override(row)
        source_id = links[0] if links else ''
        plan = {'需求': name, '类型': kind, '语言': lang, '角色': role,
                '素材': ('原视频：' + videos[0]['name']) if direct else source_id,
                '参考图': refs[0]['name'] if refs else ''}
        tag = rid[-8:]
        legacy_swap = False
        if kind == '替换人物':
            legacy_tag = tag + ('-afmuse' if self.product == AFMUSE else '')
            tag = self.swap_media_tag(legacy_tag)
            legacy_swap = tag == legacy_tag
            if not self.dry:
                self.put(self.pool_table, rid, {'复刻状态': '换人中', '执行说明': '已领取，正在按原视频和参考图核对已有成品。'})
                master = {'path': self.swap_input(videos, links, legacy=legacy_swap)}
            plan['换人输入'] = '原任务输入' if legacy_swap else '原视频'
        elif direct:
            if not self.dry:
                if kind == '替换语言':
                    self.put(self.pool_table, rid, {'复刻状态': '翻译中', '执行说明': '已领取，正在核对原视频和目标语言。'})
                else:
                    self.put(self.pool_table, rid, {'复刻状态': '换人中', '执行说明': '已领取，正在核对原视频和已有成品。'})
            source_video = (None if self.dry else
                            self.download(videos[0], self.source_path(videos[0])))
            master = {'path': source_video, 'job_id': None, 'story_end': None, 'reused': False}
            if not self.dry and self.product == AFMUSE:
                master = self.ensure_afmuse_master(source_video)
            plan['母版'] = '不适用（直接上传视频）'
        else:
            if not self.dry:
                fields = {'复刻状态': '换Logo中'}
                if text(f.get('执行说明')).startswith(('同源排队：', '等待空闲并行名额。')):
                    fields['执行说明'] = '已领取，正在核对原视频母版。'
                self.put(self.pool_table, rid, fields)
            master = self.ensure_master(source_id)
            plan['母版'] = '复用' if master['reused'] else '新建'
        if self.dry:
            print('  [plan]', json.dumps(plan, ensure_ascii=False))
            return
        if kind != '替换人物':
            self.put(self.pool_table, rid, {'复刻状态': '翻译中' if kind == '替换语言' else '已完成'})
        if direct or (kind == '替换人物' and not legacy_swap):
            src_lang = ''
        else:
            src = self.record(MAIN, source_id)
            src_lang = LANG.get(text((src.get('文案语言') or [''])[0]) if isinstance(src.get('文案语言'), list) else text(src.get('文案语言')), '')
        if kind == '替换logo':
            final, note = master['path'], '母版即成品'
        elif kind == '替换语言':
            job = self.ensure_job(master)
            if not src_lang:
                src_lang = ((self.api.job(job).get('translation') or {}).get('source_language') or '')
            if lang == src_lang:
                final, note = master['path'], '目标语言=源语言，视频本身即成品'
            else:
                translation = {'record_id': rid, 'account_id': self.auth['account_id'], 'signature': input_signature(row),
                               'source_signature': translation_source_signature(row),
                               'job_id': job, 'language': lang}
                if self.product == AFMUSE:
                    translation['product'] = AFMUSE
                if not direct:
                    translation['linked_source'] = self.translation_link_binding(row, job)
                save_private(translation_path, translation)
                self.finish_pool_translation(row, lang, translation_path, translation)
                return
        elif kind == '替换人物':
            portraits = [self.download(att, self.dir / 'portraits' /
                                      hashlib.sha256(att['file_token'].encode()).hexdigest()[:16] /
                                      Path(att['name']).name) for att in refs]
            video_sha = hashlib.sha256(Path(master['path']).read_bytes()).hexdigest()[:16]
            ports_sha = hashlib.sha256('|'.join(hashlib.sha256(Path(x).read_bytes()).hexdigest()
                                                for x in portraits).encode()).hexdigest()[:16]
            tag = self.media_tag(tag, video_sha, ports_sha, portraits)
            if legacy_swap:
                checkpoint = Checkpoint(self.dir / 'ck' / f'{tag}.json', self.auth['account_id'])
                confirmed = [job for job, entry in checkpoint.data.get('video_swaps', {}).items()
                             if entry.get('stage') == 'confirmed']
                if len(confirmed) != 1:
                    raise MultiPersonUnsupported('旧版换人回执与本次原视频或参考图不符')
                master['resume_job'] = confirmed[0]
            done = self.load_result(tag, video_sha, ports_sha, portraits=portraits,
                                    allow_unknown_gender=allow_unknown_gender)
            if done:
                if self.delivery_only:
                    generation = done.get('generation') or {}
                    if done.get('job_id') != self.recovery_job or tag != self.recovery_tag:
                        raise MultiPersonUnsupported('本地成品与确认票据不属于同一次领取')
                    ticket, filename, *_ = self.verified_segment(self.recovery_job, tag, '守护交付')
                    if (generation.get('queue_ticket'), generation.get('filename')) != (ticket, filename):
                        raise MultiPersonUnsupported('本地成品与平台原票据不符')
                files = [Path(f) for f in done['files']]
                for path in files:
                    subprocess.run(['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-i', str(path),
                                    '-f', 'null', '-'], check=True, timeout=240, env=ENV)
                if langs and set(langs) != {f.stem.split('-')[-1] for f in files}:
                    raise SwapLanguageUnsupported('已有成品语言与当前目标语言不一致；换人需求仅支持原语言')
                note = portrait_resize_note(f'复用本地已生成的成品（任务 {str(done.get("job_id"))[:8]}…）',
                                            done.get('portrait_resizes'))
                self.deliver_swap(rid, files, [f'{name}_{f.stem.split("-")[-1]}.mp4' for f in files],
                                  note, saved_generation=done.get('generation'))
                print('  reuse-local', name, '->', [f.name for f in files])
                return

            def build(job, seg, story_end, job_src):
                # 翻译必须在本条换人之后、下一条 force_new 覆盖之前完成，所以在视频锁内做
                base = src_lang or job_src
                targets = langs or [base]
                finals, notes = [], []
                for code in dict.fromkeys(targets):
                    if code == base:
                        if legacy_swap and direct and self.product == AFIZZY:
                            out = self.assemble(seg, master['path'], f'{tag}-{code}', second_start=story_end)
                            notes.append(f'{code}（片段+原视频片尾）')
                        else:
                            cta, _ = self.cta_for(base)
                            out = self.assemble(seg, cta, f'{tag}-{code}')
                            notes.append(f'{code}（源语言片段+CTA）')
                    else:
                        story = self.translate(job, code, mode='swap')
                        cta, cta_lang = self.cta_for(code)
                        out = self.assemble(story, cta, f'{tag}-{code}')
                        notes.append(f'{code}（翻译+{cta_lang} CTA）')
                    finals.append((code, out))
                return finals, notes

            try:
                swap_job, seg, story_end, job_src, built = self.swap(
                    master, tag, portraits, post=build, languages=langs,
                    allow_unknown_gender=allow_unknown_gender, cast_row=row)
            except CastInputNeeded as review:
                self.wait_for_cast_input(row, review, f'请按「{CAST_FIELD}」的顺序上传参考图，核对后选择「继续执行」。')
                return
            except CastAnalysisEmpty as review:
                self.put(self.pool_table, rid, {'复刻状态': '需人工处理', CAST_FIELD: None, '执行说明': str(review)})
                return
            finals, notes = built
            self.save_result(tag, video_sha, ports_sha, swap_job, [out for _, out in finals])
            src_lang = src_lang or job_src
            self.put(self.pool_table, rid, {'复刻状态': '拼接中'})
            finals, notes = built
            note = portrait_resize_note(f'换人任务 {swap_job[:8]}…（{role}）；' + '；'.join(notes),
                                        self.swap_audit.get('portrait_resizes'))
            if self.swap_audit.get('happywan_fallback'):
                note += ' 已自动切换 happywan 生成。'
            if self.swap_audit.get('bgm_restored'):
                note += ' 已补回原视频剧情段配乐，保留成片对白和片尾音轨。'
            self.deliver_swap(rid, [out for _, out in finals], [f'{name}_{code}.mp4' for code, _ in finals], note)
            self.notify(f, f'【换人完成】{name}\n' + '；'.join(f'{c}.mp4' for c, _ in finals))
            print('  done', name, '->', [str(o) for _, o in finals])
            return
        else:
            raise RuntimeError('不支持的需求类型')
        self.put(self.pool_table, rid, {'复刻结果': self.attach(final, f'{name}.mp4'), '复刻状态': '已完成', '执行说明': note})
        print('  done', name, '->', final)

    def deliver_swap(self, rid, files, names, note, *, existing=None, saved_generation=None, binding_job_id=None,
                     preserve=None):
        generation = dict(saved_generation or self.swap_audit)
        if self.active_record and self.active_record != rid:
            raise ClaimChanged('回填目标与领取记录不同，已停止写入')
        if generation.get('queue_ticket'):
            tag = generation.get('tag') or ''
            if ((generation.get('record_id') and generation['record_id'] != rid)
                    or (tag != rid[-8:] and not tag.startswith(rid[-8:] + '-'))):
                raise MultiPersonUnsupported('已有成品与本行生成回执不匹配，请核对原任务')
        if len(existing or files) != len(names) or not names:
            raise ValueError('成品文件与附件名数量不一致')
        def current_record():
            row = next((r for r in pool_rows(self) if r['record_id'] == rid), None)
            if self.expected_signature and (not claimed_row(row, self.expected_signature, self.claim_portraits, self.selective)
                                             or text(row['fields'].get('需求状态')) != '已验收'):
                raise ClaimChanged('生成期间飞书输入或审批已变化，保留原成品并交还调度器')
            return row['fields'] if row else {}
        if binding_job_id and generation.get('job_id') != binding_job_id:
            raise MultiPersonUnsupported('新任务与成品的生成回执不一致，停止回填')

        def matches(current, attachments):
            remote = current.get('复刻结果') or []
            return (current.get('复刻状态') == '已完成' and len(remote) == len(identity)
                    and (not binding_job_id or text(current.get('Replica任务ID')) == binding_job_id)
                    and [a['file_token'] for a in remote] == [a['file_token'] for a in attachments]
                    and all(a.get('name') == item['name'] and a.get('size') == item['size']
                            for a, item in zip(remote, identity)))
        if self.expected_signature:
            current_record()
        identity = [{'name': name, 'sha256': hashlib.sha256(path.read_bytes()).hexdigest(),
                     'size': path.stat().st_size} for path, name in zip(files, names)]
        if existing:
            identity = [{'name': a['name'], 'size': a['size'], 'file_token': a['file_token']} for a in existing]
        if preserve is not None:
            identity = preserve + identity
        key = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
        path = self.dir / 'deliveries' / rid / (key + '.json')
        journal = (json.loads(path.read_text()) if path.exists() else
                   {'identity': identity, 'attachments': [
                       {'file_token': a['file_token']} for a in (preserve if preserve is not None else existing or [])]})
        if generation.get('selected_roles'):
            owner = journal.get('generation')
            if owner and any(owner.get(k) != generation[k] for k in ('tag', 'record_id', 'queue_ticket', 'selected_roles')):
                raise MultiPersonUnsupported('成品上传回执属于不同的选角或生成票据。')
            journal['generation'] = generation
        if journal.get('phase') in {'write_intent', 'write_unknown', 'complete'}:
            current = current_record()
            if matches(current, journal['attachments']):
                save_private(path, {**journal, 'phase': 'complete'})
                return
            raise MultiPersonUnsupported('成品写表回执待核对，禁止重放写入')
        if journal.get('phase') in {'upload_intent', 'upload_unknown'}:
            raise MultiPersonUnsupported('附件上传回执待核对，禁止重复上传')
        def verify_preserved():
            if preserve is not None and translation_attachments(current_record()) != preserve:
                raise ClaimChanged('原成品附件变化，等待核对后追加')

        verify_preserved()
        for index in range(len(journal['attachments']) - len(preserve or []), len(files)):
            self.check_claim()
            self.check_recovery_translation()
            journal['phase'] = 'upload_intent'; save_private(path, journal)
            try:
                attached = self.attach(files[index], names[index])
            except Exception:
                save_private(path, {**journal, 'phase': 'upload_unknown'})
                raise
            journal['attachments'].extend(attached)
            journal['phase'] = 'uploaded'; save_private(path, journal)
        fields = {'复刻结果': journal['attachments'], '复刻状态': '已完成', '执行说明': note}
        if binding_job_id:
            fields['Replica任务ID'] = binding_job_id
        if self.expected_signature:
            current_record()
        if self.swap_audit.get('filename'):
            audit = self.swap_audit
            ticket, filename, *_ = self.verified_segment(audit['job_id'], audit['tag'], '成品回填')
            if (ticket, filename) != (generation['queue_ticket'], generation['filename']):
                raise MultiPersonUnsupported('原生成回执与当前任务不一致，停止回填')
        if generation.get('queue_ticket'):
            journal['generation'] = {**generation, 'stage': '成品回填'}
        verify_preserved()
        journal['phase'] = 'write_intent'; save_private(path, journal)
        try:
            self.put(self.pool_table, rid, fields)
        except (ClaimChanged, ClaimReadFailed):
            save_private(path, {**journal, 'phase': 'uploaded'})
            raise
        except Exception:
            save_private(path, {**journal, 'phase': 'write_unknown'})
            current = current_record()
            if matches(current, journal['attachments']):
                save_private(path, {**journal, 'phase': 'complete'})
                return
            raise
        if not matches(current_record(), journal['attachments']):
            save_private(path, {**journal, 'phase': 'write_unknown'})
            raise MultiPersonUnsupported('成品字段或附件名/token/字节数读回不符，禁止重复写入')
        save_private(path, {**journal, 'phase': 'complete'})



def execute_row(runner, row, plan=False):
    try:
        runner.run_row(row)
        return 'finished'
    except ClaimReadFailed:
        return 'read_wait'
    except BrowserAuthWait as error:
        print('  浏览器登录桥未就绪，已熔断暂停指定换人：', error.code, flush=True)
        return 'browser_auth_wait'
    except ClaimChanged:
        return 'superseded'
    except Exception as error:
        if (runner.selective and has_role_selection(row) and isinstance(error, ReplicaError)
                and error.code in {'read_failed', 'rate_limited', 'temporarily_rejected'}):
            return 'read_wait'
        import traceback
        validation = isinstance(error, (SwapLanguageUnsupported, MultiPersonUnsupported))
        if isinstance(error, AudioReviewRequired):
            windows = '、'.join(f'{start:g}–{end:g} 秒' for start, end in error.windows)
            note = f'成片音频复核暂停。{error}请沿原生成回执续做。' if error.code.startswith('bgm_') else f'上传前音频检查暂停。{error}'
            if windows:
                note += f'需核对 {windows}。'
            outcome, fields = 'manual', {'复刻状态': '需人工处理', '执行说明': note}
        else:
            outcome, fields = pool_failure(error, validation=validation, rejected=isinstance(error, PlatformRejected))
        fields['执行说明'] = portrait_resize_note(fields['执行说明'], runner.swap_audit.get('portrait_resizes'))
        print('  ' + fields['复刻状态'], fields['执行说明'], flush=True)
        if not plan:
            save_private(runner.dir / 'errors' / (uuid.uuid4().hex + '.json'),
                         {'record_id': row['record_id'], 'at': time.time(), 'error': str(error),
                          'code': getattr(error, 'code', None), 'signature': input_signature(row),
                          'name': text(row['fields'].get('需求名称')), **runner.swap_audit,
                          'traceback': traceback.format_exc(), 'display': fields['执行说明']})
            try:
                live = runner.put(runner.pool_table, row['record_id'], fields)
            except ClaimReadFailed:
                return 'read_wait'
            except ClaimChanged:
                return 'superseded'
            if outcome == 'blocked' and isinstance(error, ReferenceCorrectionNeeded):
                runner.notify_reference_input(row, live, fields['复刻状态'])
            elif outcome != 'blocked' and not has_role_selection(row) and not runner.test_record:
                runner.notify(row['fields'], f'【换人{fields["复刻状态"]}】{text(row["fields"].get("需求名称"))}\n'
                              + fields['执行说明'], owner=outcome == 'manual')
        return outcome


def pool_rows(runner):
    if runner.test_record:
        result = runner.fe('GET', f'bitable/v1/apps/{APP}/tables/{runner.pool_table}/records/{runner.test_record}',
                           params={'user_id_type': 'open_id'})
        row = result['record']
        if row['record_id'] != runner.test_record:
            raise ValueError('飞书读回的测试记录 ID 不一致')
        return [row]
    rows, cursor = [], None
    while True:
        params = {'page_size': 500, 'user_id_type': 'open_id'}
        if cursor:
            params['page_token'] = cursor
        page = runner.fe('POST', f'bitable/v1/apps/{APP}/tables/{runner.pool_table}/records/search', params=params, json={'automatic_fields': True})
        rows.extend(page.get('items') or [])
        if not page.get('has_more'):
            return rows
        next_cursor = page.get('page_token')
        if not next_cursor or next_cursor == cursor:
            raise RuntimeError('需求池分页没有前进')
        cursor = next_cursor


def submit_translation_groups(runner, rows):
    """Find newly approved single-language rows that share the same translation input."""
    pending, active_sources = [], set()
    for row in rows:
        fields = row['fields']
        if (text(fields.get('需求类型')) != '替换语言' or uses_v2(row)
                or (runner.require_product and not has_selected_product(fields))):
            continue
        rid = identifier(row['record_id'])
        path = runner.dir / 'translation-resume' / f'{rid}.json'
        status = text(fields.get('复刻状态'))
        if path.exists():
            if status in {'翻译中', '拼接中'}:
                progress = json.loads(path.read_text())
                product = progress.get('product', AFIZZY)
                if progress.get('batch') and progress.get('source_sha256'):
                    active_sources.add((product, 'video', progress['source_sha256']))
                elif progress.get('batch') and progress.get('linked_source'):
                    active_sources.add((product, 'linked', progress['linked_source']['record_id']))
            continue
        if (text(fields.get('需求状态')) != '已验收' or status not in {'', '未启动', '继续执行'}
                or fields.get('复刻结果')):
            continue
        languages = target_languages(fields)
        if len(languages) != 1 or languages[0] not in LANG:
            continue
        pending.append((row, LANG[languages[0]]))
    if not active_sources and len({language for _, language in pending}) < 2:
        return set()
    groups, sources = {}, {}
    for row, lang in pending:
        fields = row['fields']
        try:
            product = product_value(fields)
        except ReplicaError:
            continue
        attachments = fields.get('原视频') or []
        links = link_ids(fields.get('关联原素材'))
        if len(attachments) == 1:
            try:
                video = runner.download(attachments[0], runner.source_path(attachments[0]))
                digest = sha256_file(video)
            except (OSError, requests.RequestException, ReplicaError, ValueError, KeyError) as error:
                print('  暂未核对译制原视频', row['record_id'], type(error).__name__, flush=True)
                continue
            key, source = (product, 'video', digest), (None, video, digest)
        elif not attachments and len(links) == 1:
            key, source = (product, 'linked', links[0]), (links[0], None, None)
        else:
            continue
        groups.setdefault(key, []).append((row, lang))
        sources.setdefault(key, source)

    handled = set()
    for key, members in groups.items():
        if key in active_sources:
            handled.update(row['record_id'] for row, _ in members)
            continue
        if len({lang for _, lang in members}) < 2:
            continue
        try:
            handled.update(runner.submit_translation_group(members, sources[key]))
        except Exception as error:
            # The next scan reads saved row and Replica receipts before doing anything else.
            handled.update(row['record_id'] for row, _ in members)
            print('  同源译制本轮暂停', [row['record_id'] for row, _ in members],
                  type(error).__name__, str(error)[:180], flush=True)
        finally:
            runner.active_record = None
            runner.expected_signature = None
    return handled


def run_language_append(runner, row, legacy_path, heartbeat):
    """Return whether the row belongs to the additional-language flow."""
    if runner.require_product and not has_selected_product(row['fields']):
        return True
    rid = identifier(row['record_id'])
    path = runner.dir / 'translation-append' / rid / 'state.json'
    selected = requested_languages(row, LANG)
    if not legacy_path.is_file():
        if len(selected) > 1 and text(row['fields'].get('复刻状态')) == '已完成':
            print('  原行补译待核对，缺少原任务断点', rid, flush=True)
        return False
    legacy = json.loads(legacy_path.read_text())
    if not path.exists() and not (set(selected) - {legacy.get('language')}):
        return False
    if text(row['fields'].get('复刻状态')) in {'失败', '待补充信息', WAITING_FOR_CAST_INPUT, '需人工处理'}:
        return True
    fd = acquire(record_lock_path(runner.dir, rid))
    if fd is None:
        return True
    heartbeat('working')
    runner.swap_audit = {'record_id': rid, 'job_id': legacy['job_id']}
    try:
        runner.bind_translation_row(row)
        advance_language_append(runner, row, legacy, path, LANG, text(row['fields'].get('需求名称')) or rid)
    except (ClaimReadFailed, ClaimChanged, MultiPersonUnsupported, ReplicaError, requests.RequestException,
            OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError) as error:
        print('  原行补译待核对', rid, getattr(error, 'code', type(error).__name__), str(error)[:200], flush=True)
    finally:
        os.close(fd)
        runner.active_record = None
        runner.expected_signature = None
        heartbeat('scanned')
    return True


def scheduler_account(args, paid=False, *, scan_only=False):
    root = Path(args.run_dir)
    pin = root / 'scheduler' / 'account.json'
    original = root / 'checkpoint.json'
    if paid and not pin.exists():
        raise RuntimeError('调度账号绑定缺失，工作进程不能自行创建，未提交业务请求')
    expected = None
    for path in (pin, original):
        if path.exists():
            account = json.loads(path.read_text()).get('account_id')
            if expected and account != expected:
                raise RuntimeError('调度账号与原断点不一致')
            expected = account
    api = ReplicaAPI.configured(auth_mode=args.auth_mode, expected_account=expected, confirm_paid=paid)
    if scan_only and not paid and pin.exists() and expected:
        # Row scans and local source preparation use the existing account binding.
        # Workers authenticate before business calls; remote review authenticates below.
        return api, {'account_id': expected}
    auth = api.authenticate()
    if expected and auth['account_id'] != expected:
        raise RuntimeError('调度账号不匹配')
    # Only the controller holding controller.lock creates this pin. Workers
    # validate it read-only: concurrent writes share save_private's .tmp name.
    if not pin.exists():
        save_private(pin, {'account_id': auth['account_id']})
    return api, auth


def prepare_pool_source(row, run_dir, auth):
    runner = Runner(Path(run_dir), Feishu(), None, auth, dry=True)
    fields = row['fields']
    videos = fields.get('原视频') or []
    links = link_ids(fields.get('关联原素材'))
    att = runner.original_video_attachment(videos, links)
    if not att:
        return {'video_key': 'invalid-' + row['record_id'], 'source_path': None}
    path = runner.download(att, runner.source_path(att))
    return {'video_key': hashlib.sha256(path.read_bytes()).hexdigest(), 'source_path': str(path.resolve())}


def source_audio_error(path):
    probe = shutil.which('ffprobe', path=ENV['PATH'])
    if probe is None:
        raise RuntimeError('缺少ffprobe，不能在付费前核验原视频音轨')
    out = subprocess.run([probe, '-v', 'error', '-show_entries', 'stream=codec_type', '-of', 'json', str(path)],
                         capture_output=True, text=True, timeout=30, check=True, env=ENV)
    streams = [s.get('codec_type') for s in json.loads(out.stdout).get('streams', [])]
    if 'video' not in streams:
        return '原附件没有有效视频轨，请更换原视频后改成「继续执行」'
    if 'audio' not in streams:
        return '原视频没有音轨，平台无法提取换人所需音频；请补充带音轨的原视频后改成「继续执行」'
    return ''


def report_wait(reader, row, note):
    rid = row['record_id']
    fd = acquire(record_lock_path(reader.dir, rid))
    if fd is None:
        return
    try:
        current = reader.record(reader.pool_table, rid)
        latest = {'record_id': rid, 'fields': current}
        if (eligible(latest, reader.selective) and input_signature(latest) == input_signature(row)
                and all(text(current.get(field)) == text(row['fields'].get(field))
                        for field in ('复刻状态', '执行说明'))
                and text(current.get('执行说明')) != note):
            reader.put(reader.pool_table, rid, {'执行说明': note})
    finally:
        os.close(fd)


def report_unowned(reader, row):
    rid = row['record_id']
    fd = acquire(record_lock_path(reader.dir, rid))
    if fd is None:
        return
    try:
        latest = next((r for r in pool_rows(reader) if r['record_id'] == rid), None)
        if (not latest or latest.get('last_modified_time') != row.get('last_modified_time')
                or latest['fields'].get('复刻状态') not in BUSY or input_signature(latest) != input_signature(row)
                or (reader.dir / 'scheduler' / 'records' / (rid + '.json')).exists()):
            return
        reader.put(reader.pool_table, rid, {'复刻状态': '需人工处理',
                               '执行说明': '表格显示处理中，但监听没有对应的领取记录。请核对原任务后选择「继续执行」，系统将按当前输入先核对已有成品和回执。'})
    finally:
        os.close(fd)


def review_changed_claim(reader, row, claim):
    """Check old writes before releasing an isolated source for a different input."""
    rid = row['record_id']
    try:
        if unresolved_row_receipts(reader.dir, rid):
            raise MultiPersonUnsupported('上次换人或交付回执未知')
        ids = {job for data in row_receipts(reader.dir, rid)
               for job, receipt in data.get('video_swaps', {}).items() if receipt.get('stage') == 'confirmed'}
        old_key = claim.get('video_key', '')[:16]
        for source_key in (old_key, old_key + '-original-audio', old_key + '-afmuse', old_key + '-afmuse-original-audio'):
            old_upload = Checkpoint(reader.dir / 'ck' / (source_key + '.json'), reader.auth['account_id'])
            for receipt in old_upload.data.get('uploads', {}).values():
                if receipt.get('identity', {}).get('path') == claim.get('source_path'):
                    if receipt.get('stage') in {'upload_intent', 'upload_unknown'}:
                        raise MultiPersonUnsupported('上次原视频上传回执未知')
                    ids.update(receipt.get('ids') or [])
        if ids and reader.api.authenticate()['account_id'] != reader.auth['account_id']:
            raise RuntimeError('调度账号与原断点不一致')
        for job in ids:
            state = reader.api.job(job)
            if _platform_running(state):
                # Next scan rechecks without overwriting the user's Continue selection.
                return False
        return True
    except MultiPersonUnsupported as error:
        latest = next((r for r in pool_rows(reader) if r['record_id'] == rid), None)
        if (latest and text(latest['fields'].get('需求状态')) == '已验收'
                and text(latest['fields'].get('复刻状态')) == text(row['fields'].get('复刻状态'))
                and input_signature(latest) == input_signature(row)):
            reader.put(reader.pool_table, rid, pool_failure(error, validation=True)[1])
        return False


def run_watch(args):
    if args.plan or args.only or args.redo_unverified or args.types != '替换人物':
        raise ValueError('并行监听仅用于换人需求池，不能混用单条重做或其他需求类型')
    if not 1 <= args.scan_interval <= 60:
        raise ValueError('扫描间隔必须在1至60秒')
    root = Path(args.run_dir)
    controller = acquire(root / 'scheduler' / 'controller.lock')
    if controller is None:
        print('并行监听已在运行', flush=True)
        return
    scheduler = None
    try:
        scope_path = root / 'scheduler' / 'test-scope.json'
        if args.test_record:
            scope = {'table': TEST_POOL, 'record_id': args.test_record,
                     'reuse_evidence': str(args.reuse_selective_evidence) if args.reuse_selective_evidence else None}
            if scope_path.exists():
                if json.loads(scope_path.read_text()) != scope:
                    raise ValueError('测试监听运行目录已经绑定另一条记录或复用凭据')
            else:
                if (root / 'scheduler' / 'account.json').exists() or (root / 'checkpoint.json').exists():
                    raise ValueError('测试表监听须使用独立的运行目录')
                save_private(scope_path, scope)
        elif scope_path.exists():
            raise ValueError('该运行目录绑定了测试表，不能用来监听正式需求池')
        api, auth = scheduler_account(args, scan_only=True)
        reader = Runner(root, Feishu(), api, auth, dry=True, selective=args.selective_swap,
                        test_record=args.test_record, require_product=not args.test_record)

        def launch(row, admission, record_fd, group_fd):
            rid = row['record_id']
            command = [sys.executable, '-u', str(Path(__file__).resolve()),
                       '--run-dir', str(root), '--worker-record', rid,
                       '--claim-fd', str(record_fd), '--group-fd', str(group_fd)]
            if args.auth_mode:
                command += ['--auth-mode', args.auth_mode]
            if args.selective_swap:
                command += ['--selective-swap']
            if args.test_record:
                command += ['--test-record', args.test_record]
            if args.reuse_selective_evidence:
                command += ['--reuse-selective-evidence', str(args.reuse_selective_evidence)]
            path = root / 'scheduler' / 'worker-logs' / (rid + '-' + admission['run_id'] + '.log')
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open('a') as log:
                child = subprocess.Popen(command, stdout=log, stderr=log, env=ENV,
                                         pass_fds=(record_fd, group_fd))
            print('并行领取', rid, '原视频', admission['video_key'][:12],
                  '恢复' if admission['recover'] else '执行', flush=True)
            return child

        scheduler = PoolScheduler(root, lambda: pool_rows(reader),
                                  lambda row: prepare_pool_source(row, root, auth), launch,
                                  max_workers=args.max_workers, selective=args.selective_swap,
                                  require_product=not args.test_record,
                                  can_launch=lambda row, now: browser_auth_ready(root, row, now),
                                  review_change=lambda row, claim: review_changed_claim(reader, row, claim),
                                  report_unowned=lambda row: report_unowned(reader, row),
                                  report_wait=lambda row, note: report_wait(reader, row, note))
        import signal
        stopping = [False]
        def stop(*unused):
            stopping[0] = True
        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        while not stopping[0]:
            try:
                scheduler.tick()
            except Exception as error:
                print('调度扫描等待', type(error).__name__, str(error)[:200], flush=True)
            for _ in range(max(1, int(args.scan_interval * 10))):
                if stopping[0]:
                    break
                time.sleep(.1)
    finally:
        if scheduler:
            scheduler.close()
        os.close(controller)


def row_receipts(root, rid, ignore_checkpoint=None):
    tag = rid[-8:]
    for path in (root / 'ck').glob(tag + '*.json'):
        if ignore_checkpoint == path:
            continue
        yield json.loads(path.read_text())


def unresolved_row_receipts(root, rid, ignore_checkpoint=None, ignore_delivery_tag=None):
    for data in row_receipts(root, rid, ignore_checkpoint):
        for section in ('video_swaps', 'portraits', 'swap_selections'):
            if any(r.get('stage') in {'intent', 'unknown', 'portrait_intent', 'portrait_unknown'}
                   for r in data.get(section, {}).values()):
                return True
    for path in (root / 'deliveries' / rid).glob('*.json'):
        delivery = json.loads(path.read_text())
        if (ignore_delivery_tag is not None and (delivery.get('generation') or {}).get('tag') == ignore_delivery_tag):
            continue
        if delivery.get('phase') in {'upload_intent', 'upload_unknown', 'write_intent', 'write_unknown'}:
            return True
    return False


def explain_connection_wait(root, admission, *, selective=False, test_record=None):
    """Expose a pre-submission outage once, preserving the user's current selection."""
    rid = admission['record_id']
    reader = Runner(root, Feishu(), None, json.loads((root / 'scheduler/account.json').read_text()),
                    dry=True, selective=selective, test_record=test_record)
    row = next((r for r in pool_rows(reader) if r['record_id'] == rid), None)
    if not row or not supported_row(row, selective) or input_signature(row) != admission['signature']:
        return
    fields = row['fields']
    if (text(fields.get('需求状态')) != '已验收'
            or not (eligible(row, selective) or text(fields.get('复刻状态')) in BUSY)):
        return
    note = '监听已领取，连接 Replica 暂时失败。本轮尚未提交生成，已保留原回执，60 秒后自动重试连接。'
    if text(fields.get('执行说明')) != note:
        reader.expected_signature = admission['signature']
        reader.expected_status = text(fields.get('复刻状态'))
        reader.active_record = rid
        reader.put(reader.pool_table, rid, {'执行说明': note})


def run_worker(args):
    root = Path(args.run_dir)
    manifest = root / 'scheduler' / 'records' / (args.worker_record + '.json')
    admission = json.loads(manifest.read_text())
    if admission['record_id'] != args.worker_record:
        raise RuntimeError('领取记录不匹配')
    scope_path = root / 'scheduler' / 'test-scope.json'
    if scope_path.exists() or args.test_record:
        scope = json.loads(scope_path.read_text())
        if (args.test_record != args.worker_record or scope != {
                'table': TEST_POOL, 'record_id': args.test_record,
                'reuse_evidence': str(args.reuse_selective_evidence) if args.reuse_selective_evidence else None}):
            raise RuntimeError('工作进程的测试表范围与调度领取不一致')
    for fd, path in [(args.claim_fd, record_lock_path(root, args.worker_record)),
                     (args.group_fd, group_lock_path(root, admission['video_key']))]:
        if fd is None or (os.fstat(fd).st_dev, os.fstat(fd).st_ino) != (path.stat().st_dev, path.stat().st_ino):
            raise RuntimeError('领取锁身份不匹配')
    result = {'record_id': args.worker_record, 'run_id': admission['run_id'], 'phase': 'finished'}
    try:
        try:
            api, auth = scheduler_account(args, paid=True)
        except ReplicaError as error:
            if error.code not in {'read_failed', 'rate_limited', 'temporarily_rejected'}:
                raise
            result.update(phase='connection_wait', message='连接平台暂时失败，尚未提交本轮生成请求，稍后重试')
            try:
                explain_connection_wait(root, admission, selective=args.selective_swap, test_record=args.test_record)
            except Exception as readback_error:
                result['note_error'] = type(readback_error).__name__
            return
        runner = Runner(root, Feishu(), api, auth, False, auth_mode=args.auth_mode,
                        recover_confirmed=admission['recover'], claim_fd=args.claim_fd, selective=args.selective_swap,
                        test_record=args.test_record, reuse_evidence=args.reuse_selective_evidence,
                        require_product=not args.test_record)
        runner.expected_signature = admission['signature']
        runner.expected_source_sha = admission['video_key']
        runner.ck = Checkpoint(root / 'row-checkpoints' / (args.worker_record + '.json'), auth['account_id'])
        row = next((r for r in pool_rows(runner) if r['record_id'] == args.worker_record), None)
        row = claimed_row(row, admission['signature'], admission.get('portraits'), args.selective_swap)
        if not row or (runner.require_product and not has_selected_product(row['fields'])):
            result.update(phase='superseded', message='领取后输入变化，未执行')
            return
        if not eligible(row, args.selective_swap) and not ((admission['recover'] or admission.get('refresh')) and text(row['fields'].get('复刻状态')) in BUSY
                                      and text(row['fields'].get('需求状态')) == '已验收'):
            result['message'] = '最新记录状态不可执行'
            return
        path = admission.get('source_path')
        if path and hashlib.sha256(Path(path).read_bytes()).hexdigest() != admission['video_key']:
            raise RuntimeError('领取原视频SHA256变化，未执行')
        error = source_audio_error(path) if path else ''
        if error:
            runner.claim_portraits = row['fields'].get('人物参考图') or []
            runner.active_record = args.worker_record
            runner.expected_status = text(row['fields'].get('复刻状态'))
            runner.put(runner.pool_table, args.worker_record, pool_failure(error, validation=True)[1])
            result.update(outcome='blocked', message=error)
            return
        before = [d.get('video_swaps', {}) for d in row_receipts(root, args.worker_record)]
        outcome = execute_row(runner, row)
        after = [d.get('video_swaps', {}) for d in row_receipts(root, args.worker_record)]
        if outcome == 'browser_auth_wait':
            result.update(phase='connection_wait',
                          message='工作台浏览器登录桥未认证，已熔断暂停领取指定换人任务，保留当前状态')
        if outcome == 'read_wait':
            result['phase'] = 'orphaned'
        if outcome == 'superseded':
            result['phase'] = 'superseded'
        if unresolved_row_receipts(root, args.worker_record) or (
                outcome in {'blocked', 'manual'} and (admission['recover'] or before != after)):
            result['phase'] = 'quarantined'
        result['outcome'] = outcome
    except ClaimChanged:
        result.update(phase='superseded')
    except ClaimReadFailed:
        result.update(phase='orphaned')
    except BaseException as error:
        result.update(phase='uncertain', error=type(error).__name__, message=str(error)[:400])
        raise
    finally:
        save_private(Path(admission['result_path']), result)
        os.close(args.claim_fd); os.close(args.group_fd)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--plan', action='store_true')
    p.add_argument('--guard-heartbeat', action='store_true', help=argparse.SUPPRESS)
    p.add_argument('--only', help='只跑某条需求 record_id')
    p.add_argument('--redo-unverified', action='store_true', help='明确重做尚未通过当前顺序校验的历史换人成品；必须配合 --only')
    p.add_argument('--run-dir', default=str(ROOT))
    p.add_argument('--auth-mode', choices=['device', 'browser'], help='默认取项目 REPLICA_AUTH_MODE')
    p.add_argument('--types', default='替换人物', help='只处理这些需求类型，逗号分隔（默认 替换人物）')
    p.add_argument('--watch', action='store_true', help='持续扫描：不同视频并行，同视频串行')
    p.add_argument('--max-workers', type=int, default=3)
    p.add_argument('--scan-interval', type=float, default=10)
    p.add_argument('--selective-swap', action='store_true', help='允许监听通过工作台会话处理指定角色')
    p.add_argument('--test-record', type=identifier, help='仅监听测试表中的这条记录')
    p.add_argument('--reuse-selective-evidence', type=lambda path: Path(path).resolve(), metavar='DIR',
                   help='验收时优先核对并使用已有指定换人成品及回执')
    p.add_argument('--worker-record', help=argparse.SUPPRESS)
    p.add_argument('--claim-fd', type=int, help=argparse.SUPPRESS)
    p.add_argument('--group-fd', type=int, help=argparse.SUPPRESS)
    a = p.parse_args()
    if a.test_record and (not (a.watch or a.worker_record) or Path(a.run_dir).resolve() == ROOT.resolve()):
        p.error('--test-record 需要独立 --run-dir 和监听模式')
    if a.reuse_selective_evidence and not a.test_record:
        p.error('--reuse-selective-evidence 仅用于指定测试表记录')
    if a.test_record:
        a.selective_swap = True
    if a.redo_unverified and not a.only:
        p.error('--redo-unverified 必须指定 --only，禁止整池重做')
    if a.worker_record:
        return run_worker(a)
    if a.watch:
        return run_watch(a)
    def heartbeat(phase):
        if a.guard_heartbeat:
            save_private(Path(a.run_dir) / 'guard-heartbeat.json',
                         {'phase': phase, 'pid': os.getpid(), 'at': time.time()})

    heartbeat('connecting')
    feishu = Feishu()
    api = ReplicaAPI.configured(auth_mode=a.auth_mode, confirm_paid=True); auth = api.authenticate()
    runner = Runner(Path(a.run_dir), feishu, api, auth, dry=a.plan, auth_mode=a.auth_mode,
                    redo_unverified=a.redo_unverified, require_product=True)
    rows = pool_rows(runner)
    heartbeat('scanned')
    types = {item.strip() for item in a.types.split(',') if item.strip()}
    handled = set()
    if types == {'替换语言'} and not a.plan and not a.only:
        heartbeat('working')
        handled = submit_translation_groups(runner, rows)
        heartbeat('scanned')
    for row in rows:
        f = row['fields']
        if row['record_id'] in handled or a.only and row['record_id'] != a.only:
            continue
        if uses_v2(row) or not has_selected_product(f):
            continue
        if text(f.get('需求类型')) not in types:
            continue
        if text(f.get('需求状态')) != '已验收':
            continue
        status = text(f.get('复刻状态'))
        translation_path = runner.dir / 'translation-resume' / f'{row["record_id"]}.json'
        if (text(f.get('需求类型')) == '替换语言' and not a.plan
                and run_language_append(runner, row, translation_path, heartbeat)):
            continue
        resume = text(f.get('需求类型')) == '替换语言' and status in {'翻译中', '拼接中'} and translation_path.is_file()
        if status in {'已完成', '待补充信息', WAITING_FOR_CAST_INPUT, '需人工处理', '失败'} or (status in BUSY and not resume):
            continue
        print('领取', row['record_id'], text(f.get('需求名称')))
        runner.active_record = None
        runner.expected_signature = input_signature(row)
        heartbeat('working')
        execute_row(runner, row, a.plan)
        heartbeat('scanned')
    heartbeat('idle')


if __name__ == '__main__':
    main()
