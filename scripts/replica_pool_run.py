"""需求池执行器（母版共享版）：一条需求一条流水线，只有 Logo 母版跨需求复用。

- 需求状态「已验收」才会执行；其余状态只读跳过。
- 母版：主表有 `复刻母版` 就直接用，没有就换一次并写回主表。
- 替换logo：母版就是成品。
- 替换语言：在母版任务上提交翻译（text+voice、input=original），不重新上传。
- 替换人物：用母版文件新建任务 → 分析 → 参考图 → 换人 → 接回母版 CTA。
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import re
import os
import subprocess
import sys
import time
import uuid
from urllib.parse import quote
from contextlib import contextmanager
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ua_workflows.social_chat_browser_daily import Feishu  # noqa: E402
from ua_workflows.social_chat_mixed_delivery import upload  # noqa: E402
from ua_workflows.replica_studio_api import ReplicaAPI, media_url  # noqa: E402
from ua_workflows.replica_cli import Checkpoint  # noqa: E402
from ua_workflows.replica_translation import translate_many  # noqa: E402

APP = 'Adz4bj9ECaCCJrsgkj7coheYn3c'
MAIN = 'tblwhAqPfQoBXK3Q'
POOL = 'tblKXqqPOYqk3XPd'
ROOT = Path('data/replica-pool-run')
# launchd 的 PATH 很窄，ffmpeg/ffprobe 通常在 Homebrew 目录
OWNER_OPEN_ID = 'ou_e94416b8d17116481afde4e229147771'  # 霍振堃：异常兜底通知对象


GENDER_MODEL = None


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
    """多人素材暂不支持：等参考图顺序映射做好后再开放。"""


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


ENV = {**os.environ, 'PATH': '/opt/homebrew/bin:/usr/local/bin:' + os.environ.get('PATH', '/usr/bin:/bin:/usr/sbin:/sbin')}
PORTRAIT = Path('data/replica-cast-50-20261116/portraits/01.png')
LANG = {'日语': 'ja', '韩语': 'ko', '英语': 'en', '中文': 'zh', '德语': 'de', '法语': 'fr',
        '西班牙语': 'es', '葡萄牙语': 'pt', '意大利语': 'it', '俄语': 'ru', '印尼语': 'id', '阿拉伯语': 'ar'}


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

def fingerprint(fields):
    """同一素材/同一原视频 + 同类型 + 同语言 + 同角色 + 同一张参考图 = 完全相同的需求。"""
    links = link_ids(fields.get('关联原素材'))
    videos = fields.get('原视频') or []
    refs = fields.get('人物参考图') or []
    lang = text(fields.get('目标语言（单选）')) or text(fields.get('目标语言'))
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
    def __init__(self, run_dir: Path, feishu: Feishu, api: ReplicaAPI, auth, dry: bool, auth_mode=None):
        self.auth_mode = auth_mode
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
        mode = ['--auth-mode', self.auth_mode] if self.auth_mode else []
        path = str(checkpoint or self.ck.path)
        cmd = ['./scripts/replica-studio', *mode, '--checkpoint', path, *args]
        readonly = args[0] in {'status', 'characters', 'download'}
        attempts = 3 if readonly else 1
        last = None
        for attempt in range(attempts):
            out = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=ENV)
            if out.returncode == 0:
                try:
                    body = json.loads(out.stdout.strip().splitlines()[-1])
                except Exception:
                    body = None
                if body is not None and not (body.get('ok') is False and body.get('code') in {'read_failed', 'result_unknown'}):
                    return body
                last = RuntimeError(f'CLI 失败 {args[:2]}: {str(body)[:300]}')
            else:
                last = RuntimeError(f'CLI 失败 {args[:2]}: {out.stdout[-300:]} {out.stderr[-300:]}')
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

    def put(self, table, rid, fields):
        self.fe('PUT', f'bitable/v1/apps/{APP}/tables/{table}/records/{rid}',
                         params={'user_id_type': 'open_id'}, json={'fields': fields})

    def download(self, att, dest: Path):
        dest.parent.mkdir(parents=True, exist_ok=True)
        if dest.exists() and dest.stat().st_size == att.get('size'):
            return dest
        with self.feishu.session.get(att['url'], timeout=(15, 300), stream=True) as resp:
            resp.raise_for_status()
            with dest.open('wb') as fh:
                for chunk in resp.iter_content(1 << 20):
                    fh.write(chunk)
        if dest.stat().st_size != att['size']:
            raise RuntimeError('下载字节数不符')
        return dest

    def attach(self, path: Path, name=None):
        token = upload(self.feishu, {'feishu': {'app_token': APP}}, path, name or path.name)
        return [{'file_token': token}]

    # ---------- 母版 ----------
    def ensure_master(self, source_id):
        src = self.record(MAIN, source_id)
        atts = src.get('竞品素材（图片/视频/Playable）去除男频') or []
        if not atts:
            raise RuntimeError('素材没有原附件')
        source = atts[0]
        master_atts = src.get('复刻母版') or []
        job_id = text(src.get('母版任务ID'))
        story_end = src.get('剧情切点')
        if master_atts and text(src.get('母版状态')) == '已换好' and job_id:
            local = self.dir / 'masters' / (hashlib.sha256(source['file_token'].encode()).hexdigest()[:16] + '.mp4')
            path = self.download(master_atts[0], local)
            return {'path': path, 'job_id': job_id, 'story_end': story_end, 'reused': True}
        if self.dry:
            return {'path': None, 'job_id': None, 'story_end': None, 'reused': False}
        src_path = self.download(source, self.dir / 'sources' / source['name'])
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

    def notify(self, fields, text, owner=False):
        """完成后私聊执行人；异常兜底发霍振堃。通知失败不影响业务结果。"""
        targets = [OWNER_OPEN_ID] if owner else [
            person.get('id') for person in (fields.get('执行人') or []) if isinstance(person, dict) and person.get('id')]
        for open_id in dict.fromkeys(targets):
            try:
                self.fe('POST', 'im/v1/messages', params={'receive_id_type': 'open_id'},
                                 json={'receive_id': open_id, 'msg_type': 'text',
                                       'content': json.dumps({'text': text}, ensure_ascii=False)})
            except Exception as error:
                print('  通知失败', str(error)[:80])

    @staticmethod
    def cast_line(self, cast):
        return '、'.join(f"{c['source_id']}={c.get('source_name') or '?'}（{c.get('source_gender') or '未知'}）" for c in cast)

    def map_portraits(self, cast, portraits, genders=None):
        """多人：文件名 C1/C2 优先，其余按性别配对（同性别按顺序对应）。"""
        if len(cast) <= 1:
            return portraits
        by_id = {c['source_id'].upper(): c['source_id'] for c in cast}
        cast_gender = {c['source_id']: (genders or {}).get(c['source_id'], (c.get('source_gender') or '').lower())
                       for c in cast}
        chosen, pending = {}, []
        for path in portraits:
            match = re.search(r'\bC(\d+)', path.name.upper())
            if match and f'C{match.group(1)}' in by_id and by_id[f'C{match.group(1)}'] not in chosen.values():
                chosen[path] = by_id[f'C{match.group(1)}']
            else:
                pending.append(path)
        rest_roles = [c['source_id'] for c in sorted(cast, key=lambda c: int(re.search(r'(\d+)', c['source_id']).group(1))
                                                     if re.search(r'(\d+)', c['source_id']) else 99)
                      if c['source_id'] not in chosen.values()]
        if pending:
            got = {}
            for path in pending:
                gender = detect_gender(path)
                if not gender:
                    name = path.name.upper()
                    gender = 'male' if re.search(r'男|MALE', name) else 'female' if re.search(r'女|FEMALE', name) else ''
                got.setdefault(gender, []).append(path)
            want = {}
            for sid in rest_roles:
                want.setdefault(cast_gender.get(sid, ''), []).append(sid)
            ok = all(len(got.get(g, [])) == len(want.get(g, [])) for g in set(got) | set(want))
            if ok:
                for gender, paths in got.items():
                    for path, sid in zip(paths, want.get(gender, [])):
                        chosen[path] = sid
        if len(chosen) == len(portraits) and len(set(chosen.values())) == len(cast):
            return [path for path, _ in sorted(chosen.items(), key=lambda kv: kv[1])]
        zh = {'male': '男', 'female': '女', '': '未知'}
        ordered = sorted(cast, key=lambda c: int(re.search(r'(\d+)', c['source_id']).group(1))
                         if re.search(r'(\d+)', c['source_id']) else 99)
        roles = '、'.join(f"{c['source_id']}={c.get('source_name') or '?'}（{zh.get(cast_gender.get(c['source_id'], ''), '未知')}）"
                          for c in ordered)
        need = {}
        for c in ordered:
            key = zh.get(cast_gender.get(c['source_id'], ''), '未知')
            need[key] = need.get(key, 0) + 1
        have = {}
        for path in portraits:
            gender = detect_gender(path)
            if not gender:
                name = path.name.upper()
                gender = 'male' if re.search(r'男|MALE', name) else 'female' if re.search(r'女|FEMALE', name) else ''
            key = zh.get(gender, '识别不出')
            have[key] = have.get(key, 0) + 1
        tips = []
        for key, count in need.items():
            got = have.get(key, 0)
            if key != '未知' and got != count:
                tips.append(f'{"缺" if got < count else "多了"} {abs(count - got)} 张{key}性')
        raise MultiPersonUnsupported(
            f'参考图性别对不上，请人工处理。角色顺序：{roles}，需要 '
            + '、'.join(f'{k} {v} 张' for k, v in need.items())
            + '；图片识别 ' + '、'.join(f'{k} {v} 张' for k, v in have.items())
            + (('；' + '，'.join(tips)) if tips else '')
            + '；改好后把「复刻状态」改成「继续执行」')

    def save_result(self, tag, video_sha, ports_sha, job_id, files):
        path = self.dir / 'finals' / f'{tag}.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({'tag': tag, 'video': video_sha, 'ports': ports_sha, 'job_id': job_id,
                                    'files': [str(f) for f in files], 'at': time.time()},
                                   ensure_ascii=False, indent=1))

    def load_result(self, tag, video_sha, ports_sha):
        path = self.dir / 'finals' / f'{tag}.json'
        if not path.exists():
            return None
        try:
            rec = json.loads(path.read_text())
        except Exception:
            return None
        if rec.get('video') != video_sha or rec.get('ports') != ports_sha:
            return None
        files = [Path(f) for f in rec.get('files') or []]
        if not files or not all(f.exists() and f.stat().st_size > 0 for f in files):
            return None
        return rec

    def portrait_ready(self, job_id, source_id, timeout=60):
        deadline = time.time() + timeout
        while time.time() < deadline:
            for person in (self.api.job(job_id).get('cast_members') or []):
                if person.get('source_id') == source_id and person.get('portrait_file'):
                    return True
            time.sleep(5)
        return False

    def translate(self, job_id, lang, mode='original'):
        trim = {'remove_cta': True, 'remove_gameplay': False} if mode == 'original' else None
        result = translate_many(self.api, [job_id], self.ck, [lang], parts=('text', 'voice'),
                                input_mode=mode, trim=trim)
        res = result['results'][0]
        if not res.get('ok'):
            raise RuntimeError('翻译未提交：' + str(res.get('code')))
        for _ in range(240):
            ko = ((self.api.job(job_id).get('translation') or {}).get('languages') or {}).get(lang) or {}
            if ko.get('status') == 'completed':
                break
            if ko.get('status') in {'failed', 'error'}:
                raise RuntimeError('翻译失败')
            time.sleep(20)
        else:
            raise RuntimeError('翻译超时')
        got = self.cli('download', job_id, '--step', 'translation', '--languages', lang,
                       '--output-dir', str(self.dir / 'translations'))
        return Path(got['results'][0]['path'])

    def job_state(self, key):
        path = self.dir / 'jobs' / f'{key}.json'
        return json.loads(path.read_text()) if path.exists() else {}

    def save_job(self, key, value):
        path = self.dir / 'jobs' / f'{key}.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value, ensure_ascii=False, indent=1))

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

    def swap(self, master, tag, portraits, post=None, languages=None):
        """同一视频共用一个任务：第一次分析+换人，之后换参考图并 force_new 重新生成。"""
        key = hashlib.sha256(Path(master['path']).read_bytes()).hexdigest()[:16]
        with self.video_lock(key):
            cache = self.job_state(key)
            job = cache.get('job_id')
            force = False
            if job:
                state = self.api.job(job)
                if state.get('status') in {'error', 'interrupted'}:
                    raw = str(state.get('error') or state.get('message') or '任务失败')
                    # 任务已失败：清掉缓存，下次重新建任务，而不是一直撞同一个错误
                    cache_path = self.dir / 'jobs' / f'{key}.json'
                    cache_path.unlink(missing_ok=True)
                    hint = platform_reason(raw)
                    raise PlatformRejected((hint + '；' if hint else '') + raw[:200])
                # 片段里已经有人物的视频，就一定要 force_new 重新生成，不能捡别人的结果
                force = any(bool(seg.get('video_file')) for seg in (state.get('segments') or []))
            if not job:
                up = self.cli('upload', str(master['path']), '--yes', checkpoint=self.dir / 'ck' / f'{key}.json')
                job = up['results'][0]['ids'][0]
                self.cli('status', job, '--wait-for', 'analysis', '--timeout', '1500', '--interval', '6')
                cache = {'job_id': job, 'swaps': 0}
                self.save_job(key, cache)
            state = self.api.job(job)
            job_src = ((state.get('translation') or {}).get('source_language') or '')
            wanted = [code for code in (languages or []) if code]
            if job_src and wanted and any(code != job_src for code in wanted):
                raise SwapLanguageUnsupported(
                    f'换人+换语言暂不支持（源语言 {job_src}，目标 {"、".join(wanted)}）；'
                    f'需求池只做原语言换人，翻译请走原视频')
            ports_sig = hashlib.sha256('|'.join(hashlib.sha256(Path(x).read_bytes()).hexdigest() for x in portraits).encode()).hexdigest()[:16]
            if cache.get('last_tag') == tag and cache.get('last_ports') == ports_sig:
                # 这条需求上次已经生成过（可能只是写回失败），直接复用现成片段，不再花钱
                state = self.api.job(job)
                seg = (state.get('segments') or [])[0] if state.get('segments') else {}
                if seg.get('video_file') and state.get('status') not in {'generating', 'error'}:
                    out = self.dir / 'swaps' / f'{tag}-raw.mp4'
                    out.parent.mkdir(parents=True, exist_ok=True)
                    url = media_url(f'/api/jobs/{job}/files/{quote(seg["video_file"])}?download=1', job)
                    with self.api.session.get(url, stream=True, timeout=(15, 300), allow_redirects=False) as r:
                        r.raise_for_status()
                        out.write_bytes(r.content)
                    story_end = (state.get('source_story') or {}).get('story_end_s') or seg.get('end_s')
                    src_lang = ((state.get('translation') or {}).get('source_language') or '')
                    extra = post(job, out, story_end, src_lang) if post else None
                    return job, out, story_end, src_lang, extra
            cast = self.cli('characters', job)['characters']
            if len(portraits) != len(cast):
                raise RuntimeError(f'视频识别出 {len(cast)} 个角色，需要 {len(cast)} 张参考图（当前 {len(portraits)} 张）')
            genders = {person.get('source_id'): (person.get('source_gender') or '').lower()
                       for person in (self.api.job(job).get('cast_members') or [])}
            portraits = self.map_portraits(cast, portraits, genders)
            own = self.dir / 'ck' / f'{tag}.json'
            own.parent.mkdir(parents=True, exist_ok=True)
            for person, portrait in zip(cast, portraits):
                source_id = person['source_id']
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
                self.cli('status', job, '--wait-for', 'swap', '--timeout', '3600', '--interval', '15')
            except RuntimeError as error:
                state = self.api.job(job)
                if state.get('status') in {'error', 'interrupted'}:
                    raw = str(state.get('error') or state.get('message') or error)
                    hint = platform_reason(raw)
                    raise PlatformRejected((hint + '；' if hint else '') + raw[:200])
                raise
            state = self.api.job(job)
            seg = (state.get('segments') or [])[0]
            story_end = (state.get('source_story') or {}).get('story_end_s') or seg.get('end_s')
            src_lang = ((state.get('translation') or {}).get('source_language') or '')
            url = media_url(f'/api/jobs/{job}/files/{quote(seg["video_file"])}?download=1', job)
            out = self.dir / 'swaps' / f'{tag}-raw.mp4'
            out.parent.mkdir(parents=True, exist_ok=True)
            with self.api.session.get(url, stream=True, timeout=(15, 300), allow_redirects=False) as r:
                r.raise_for_status()
                out.write_bytes(r.content)
            extra = post(job, out, story_end, src_lang) if post else None
            cache['swaps'] = int(cache.get('swaps') or 0) + 1
            cache['last_tag'] = tag
            cache['last_ports'] = ports_sig
            self.save_job(key, cache)
            return job, out, story_end, src_lang, extra

    def cta_for(self, lang):
        from ua_workflows.replica_studio_api import BASE_URL
        rows = self.api.session.get(BASE_URL + '/api/assembly-assets', timeout=(15, 45)).json()
        want = f'builtin_cta_{lang}_cta' if lang else 'builtin_cta_cta'
        asset = next((a for a in rows if a['id'] == want), None) or next(a for a in rows if a['id'] == 'builtin_cta_cta')
        dest = self.dir / 'cta' / (asset['id'] + '.mp4')
        dest.parent.mkdir(parents=True, exist_ok=True)
        if not dest.exists():
            resp = self.api.session.get(BASE_URL + asset['url'], timeout=(15, 120))
            resp.raise_for_status()
            dest.write_bytes(resp.content)
        return dest, asset.get('language') or 'en'

    def assemble(self, segment: Path, second: Path, tag, second_start=None):
        import subprocess as sp
        final = self.dir / 'finals' / f'{tag}.mp4'
        final.parent.mkdir(parents=True, exist_ok=True)
        graph = ("[0:v]fps=30,scale=480:854,setsar=1,setpts=PTS-STARTPTS,format=yuv420p[v0];"
                 "[1:v]fps=30,scale=480:854,setsar=1,setpts=PTS-STARTPTS,format=yuv420p[v1];"
                 "[0:a]aresample=48000,asetpts=PTS-STARTPTS[a0];[1:a]aresample=48000,asetpts=PTS-STARTPTS[a1];"
                 "[v0][a0][v1][a1]concat=n=2:v=1:a=1[v][a]")
        tail = [] if second_start is None else ['-ss', str(second_start)]
        sp.run(['ffmpeg', '-hide_banner', '-loglevel', 'error', '-i', str(segment),
                *tail, '-i', str(second), '-filter_complex', graph,
                '-map', '[v]', '-map', '[a]', '-r', '30', '-fps_mode', 'cfr',
                '-c:v', 'libx264', '-crf', '19', '-preset', 'medium', '-pix_fmt', 'yuv420p',
                '-c:a', 'aac', '-b:a', '192k', '-movflags', '+faststart', str(final), '-y'], check=True)
        sp.run(['ffmpeg', '-v', 'error', '-i', str(final), '-f', 'null', '-'], check=True, env=ENV)
        return final


    def source_sig(self, source_id):
        """素材附件也要一致：素材换了原片就不算同一个需求。"""
        src = self.record(MAIN, source_id)
        atts = src.get('竞品素材（图片/视频/Playable）去除男频') or []
        return (atts[0].get('name'), atts[0].get('size')) if atts else ('', 0)

    def duplicate(self, fields):
        """找一条已完成、且参数完全相同的需求，返回 (record_id, 复刻结果)。"""
        key = fingerprint(fields)
        if not key[0]:
            return None
        mine = None if key[0].startswith('video:') else self.source_sig(key[0])
        rows = self.fe('POST', f'bitable/v1/apps/{APP}/tables/{POOL}/records/search',
                                params={'page_size': 500, 'user_id_type': 'open_id'}, json={}).get('items', [])
        for row in rows:
            other = row['fields']
            if text(other.get('复刻状态')) != '已完成':
                continue
            if not (other.get('复刻结果') or []):
                continue
            if '完全相同' in text(other.get('执行说明')):
                continue  # 那条本身也是复制来的，不能当权威结果
            if fingerprint(other) == key and (mine is None or self.source_sig(key[0]) == mine):
                return row['record_id'], other['复刻结果']
        return None


    # ---------- 主流程 ----------
    def run_row(self, row):
        rid, f = row['record_id'], row['fields']
        name = text(f.get('需求名称'))
        kind = text(f.get('需求类型'))
        raw = f.get('目标语言') or []
        if isinstance(raw, str):
            raw = [raw]
        langs = [LANG[x] for x in raw if x in LANG]
        if not langs:
            one = text(f.get('目标语言（单选）'))
            langs = [LANG[one]] if one in LANG else []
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
        if kind == '替换人物':
            # 换人角色只是标签：参考图才是真正的主体，没填就用品名兜底
            if not refs:
                problems.append('替换人物必须上传人物参考图（几张由视频里的角色数决定）')
        if problems:
            if not self.dry:
                self.put(POOL, rid, {'复刻状态': '待补充信息',
                                     '执行说明': '；'.join(problems) + '；补齐后把「复刻状态」改成「继续执行」'})
            print('  [blocked]', name, '|', '；'.join(problems))
            return
        same = self.duplicate(f)
        if same:
            other, result = same
            if not self.dry:
                self.put(POOL, rid, {'复刻结果': result, '复刻状态': '已完成',
                                     '执行说明': f'与 {other} 需求完全相同，直接复用那条的成品；如需重做请新建需求并说明'})
            print('  [duplicate]', name, '->', other)
            return
        direct = bool(videos)
        source_id = links[0] if links else ''
        plan = {'需求': name, '类型': kind, '语言': lang, '角色': role,
                '素材': ('原视频：' + videos[0]['name']) if direct else source_id,
                '参考图': refs[0]['name'] if refs else ''}
        if direct:
            if not self.dry:
                self.put(POOL, rid, {'复刻状态': '换人中'})
            source_video = (None if self.dry else
                            self.download(videos[0], self.dir / 'sources' / videos[0]['name']))
            master = {'path': source_video, 'job_id': None, 'story_end': None, 'reused': False}
            plan['母版'] = '不适用（直接上传视频）'
        else:
            if not self.dry:
                self.put(POOL, rid, {'复刻状态': '换Logo中'})
            master = self.ensure_master(source_id)
            plan['母版'] = '复用' if master['reused'] else '新建'
        if self.dry:
            print('  [plan]', json.dumps(plan, ensure_ascii=False))
            return
        self.put(POOL, rid, {'复刻状态': '翻译中' if kind == '替换语言' else ('换人中' if kind == '替换人物' else '已完成')})
        if direct:
            src_lang = ''
        else:
            src = self.record(MAIN, source_id)
            src_lang = LANG.get(text((src.get('文案语言') or [''])[0]) if isinstance(src.get('文案语言'), list) else text(src.get('文案语言')), '')
        tag = rid[-8:]
        if kind == '替换logo':
            final, note = master['path'], '母版即成品'
        elif kind == '替换语言':
            job = self.ensure_job(master)
            if not src_lang:
                src_lang = ((self.api.job(job).get('translation') or {}).get('source_language') or '')
            if lang == src_lang:
                final, note = master['path'], '目标语言=源语言，视频本身即成品'
            else:
                story = self.translate(job, lang)
                self.put(POOL, rid, {'复刻状态': '拼接中'})
                cta, cta_lang = self.cta_for(lang)
                final = self.assemble(story, cta, tag)
                where = '原视频' if direct else '母版'
                note = f'{where}任务 {job[:8]}… 翻译（text+voice，去 CTA）+ {cta_lang} CTA'
        elif kind == '替换人物':
            portraits = [self.download(att, self.dir / 'portraits' / att['name']) for att in refs]
            video_sha = hashlib.sha256(Path(master['path']).read_bytes()).hexdigest()[:16]
            ports_sha = hashlib.sha256('|'.join(hashlib.sha256(Path(x).read_bytes()).hexdigest()
                                                for x in portraits).encode()).hexdigest()[:16]
            done = self.load_result(tag, video_sha, ports_sha)
            if done:
                files = [Path(f) for f in done['files']]
                self.put(POOL, rid, {'复刻结果': [a for f in files for a in self.attach(f, f'{name}_{f.stem.split("-")[-1]}.mp4')],
                                     '复刻状态': '已完成',
                                     '执行说明': f'复用本地已生成的成品（任务 {str(done.get("job_id"))[:8]}…）'})
                print('  reuse-local', name, '->', [f.name for f in files])
                return

            def build(job, seg, story_end, job_src):
                # 翻译必须在本条换人之后、下一条 force_new 覆盖之前完成，所以在视频锁内做
                base = src_lang or job_src
                targets = langs or [base]
                finals, notes = [], []
                for code in dict.fromkeys(targets):
                    if code == base:
                        if direct:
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

            swap_job, seg, story_end, job_src, built = self.swap(master, tag, portraits, post=build, languages=langs)
            finals, notes = built
            self.save_result(tag, video_sha, ports_sha, swap_job, [out for _, out in finals])
            src_lang = src_lang or job_src
            self.put(POOL, rid, {'复刻状态': '拼接中'})
            finals, notes = built
            note = f'换人任务 {swap_job[:8]}…（{role}）；' + '；'.join(notes)
            self.put(POOL, rid, {'复刻结果': [a for code, out in finals for a in self.attach(out, f'{name}_{code}.mp4')],
                                 '复刻状态': '已完成', '执行说明': note})
            self.notify(f, f'【换人完成】{name}\n' + '；'.join(f'{c}.mp4' for c, _ in finals))
            print('  done', name, '->', [str(o) for _, o in finals])
            return
        else:
            raise RuntimeError('不支持的需求类型')
        self.put(POOL, rid, {'复刻结果': self.attach(final, f'{name}.mp4'), '复刻状态': '已完成', '执行说明': note})
        print('  done', name, '->', final)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--plan', action='store_true')
    p.add_argument('--only', help='只跑某条需求 record_id')
    p.add_argument('--run-dir', default=str(ROOT))
    p.add_argument('--auth-mode', choices=['device', 'browser'], help='默认取项目 REPLICA_AUTH_MODE')
    p.add_argument('--types', default='替换人物', help='只处理这些需求类型，逗号分隔（默认 替换人物）')
    a = p.parse_args()
    feishu = Feishu()
    api = ReplicaAPI.configured(auth_mode=a.auth_mode, confirm_paid=True); auth = api.authenticate()
    runner = Runner(Path(a.run_dir), feishu, api, auth, dry=a.plan, auth_mode=a.auth_mode)
    rows = runner.fe('POST', f'bitable/v1/apps/{APP}/tables/{POOL}/records/search',
                       params={'page_size': 500, 'user_id_type': 'open_id'}, json={}).get('items', [])
    for row in rows:
        f = row['fields']
        if a.only and row['record_id'] != a.only:
            continue
        if text(f.get('需求类型')) not in {x.strip() for x in a.types.split(',') if x.strip()}:
            continue
        if text(f.get('需求状态')) != '已验收':
            continue
        if text(f.get('复刻状态')) in {'已完成', '待补充信息', '需人工处理', '失败',
                                       '换人中', '翻译中', '拼接中', '换Logo中'}:
            continue  # 已完成/需人工处理/疑似进行中的行都不自动跑，避免重复付费
        print('领取', row['record_id'], text(f.get('需求名称')))
        try:
            runner.run_row(row)
        except SwapLanguageUnsupported as e:
            print('  换人+换语言暂不支持', e)
            if not a.plan:
                runner.put(POOL, row['record_id'], {'复刻状态': '待补充信息',
                                                    '执行说明': str(e)[:800] + '；如只需原语言，清空目标语言后改成「继续执行」'})
        except MultiPersonUnsupported as e:
            print('  多人暂不支持', e)
            if not a.plan:
                runner.put(POOL, row['record_id'], {'复刻状态': '待补充信息',
                                                    '执行说明': str(e)[:800] + '；补齐后把「复刻状态」改成「继续执行」'})
        except PlatformRejected as e:
            print('  平台拒绝', e)
            if not a.plan:
                runner.put(POOL, row['record_id'], {'复刻状态': '失败', '执行说明': f'平台拒绝生成：{e}'[:900]})
                runner.notify(row['fields'], f'【换人失败】{text(row["fields"].get("需求名称"))}\n平台拒绝生成：{str(e)[:200]}')
        except Exception as e:
            import traceback
            print('  失败', e)
            traceback.print_exc()
            if not a.plan:
                runner.put(POOL, row['record_id'], {'复刻状态': '需人工处理',
                                                    '执行说明': str(e)[:800] + '；处理后把「复刻状态」改成「继续执行」'})
                runner.notify(row['fields'], f'【换人异常】@霍振堃 {text(row["fields"].get("需求名称"))}\n{str(e)[:200]}', owner=True)


if __name__ == '__main__':
    main()
