"""Cooperative demand-pool consumer. Generation is disabled until the explicit cutover."""
from pathlib import Path
from urllib.parse import urlsplit
import argparse
import json
import os
import re
import time

from logo_requests import (APP, MAIN, POOL, SOURCE, LANGUAGES, PRODUCTS, RECORD, RequestError, Requests,
                           lock, private_save, record_route, strings, text)

TRIM = {'remove_cta': True, 'remove_gameplay': False}
IN_FLIGHT = {'queued', 'source_ready', 'uploaded', 'analysis_ready', 'logo_submitting',
             'logo_accepted', 'logo_ready', 'downloaded', 'feishu_uploaded'}
RISK_LEVELS = {'高风险': '高', '待复查': '中', '未发现风险': '低'}


def quality_fields(product, review, languages):
    """Map the Logo review to the existing Feishu fields without guessing unassessed risk."""
    name = {'afizzy': 'Afizzy', 'afmuse': 'Afmuse'}[product]
    description = name + ' 换 Logo 已完成。'
    if languages:
        description += '已交付译制版本：' + '、'.join(languages) + '。'
    level = RISK_LEVELS.get(review.get('logo_usage_risk'))
    if review.get('visual_review_flagged'):
        detail = review.get('visual_review_message') or '平台标记需要人工复查。'
        description += detail.strip()
    elif level == '低':
        description += '平台复查未发现残留。'
    elif not level:
        description += '平台未给出可核验的使用风险评级。'
    fields = {'复刻说明': description}
    if level:
        fields['使用风险'] = level
    return fields


def rollout_enabled(root):
    path = root / 'logo-pool-router.json'
    return path.is_file() and json.loads(path.read_text()) == {'app': APP, 'table': POOL, 'enabled': True}


def original_owner(queue, runtime, source, product, attachment):
    scope = json.loads((runtime/'scope.json').read_text())
    owner = next((row for row in scope['items'] if row['record_id'] == source), None)
    if not owner:
        return None
    old_product = owner.get('product') or 'afizzy'
    if old_product != product:
        return None
    if (owner.get('source') or {}).get('file_token') != attachment.get('file_token'):
        raise RuntimeError('原素材附件已变化，不能沿用旧任务')
    path = (runtime/'translation-followups'/owner['execution_id']/f'{source}.json'
            if owner.get('existing_logo') else runtime/'items'/f'{source}.json')
    return json.loads(path.read_text()) if path.is_file() else {'stage': 'queued'}


def source_file(runner, source, attachment, work):
    from ua_workflows.replica_studio_api import digest
    parsed = urlsplit(attachment.get('url', ''))
    if (parsed.scheme != 'https' or parsed.netloc != 'open.feishu.cn' or parsed.username or parsed.password
            or not parsed.path.startswith('/open-apis/drive/v1/medias/')):
        raise RuntimeError('无法核验原素材附件下载路径')
    name = Path(attachment['name']).name
    size = attachment['size']
    if not isinstance(size, int) or not 0 < size <= 100 * 1024 * 1024:
        raise RuntimeError('原视频附件大小不支持')
    path = work/'source'/name
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    seal = path.parent/'binding.json'
    if seal.is_file():
        value = json.loads(seal.read_text())
        if value['token'] != attachment['file_token'] or value['record'] != source:
            raise RuntimeError('原素材附件已变化，保留原断点')
        if path.is_file() and path.stat().st_size == size and digest(path) == value['sha256']:
            return path
    partial = path.with_name(path.name + '.part')
    try:
        with runner.feishu.session.get(attachment['url'], stream=True, timeout=(15, 120), allow_redirects=False) as response:
            if response.status_code != 200:
                raise RuntimeError('原素材暂时无法下载')
            count = 0
            with partial.open('wb') as stream:
                for chunk in response.iter_content(1 << 20):
                    count += len(chunk)
                    if count > size:
                        raise RuntimeError('下载文件超过原附件大小')
                    stream.write(chunk)
            if count != size:
                raise RuntimeError('下载文件大小与飞书原附件不符')
        value = {'token': attachment['file_token'], 'record': source, 'sha256': digest(partial)}
        if seal.is_file() and json.loads(seal.read_text()) != value:
            raise RuntimeError('原素材字节已改变，保留原断点')
        partial.replace(path)
        private_save(seal, value)
    finally:
        partial.unlink(missing_ok=True)
    return path


class Worker:
    def __init__(self, queue, main, state, api_factory):
        self.queue, self.main, self.state, self.api_factory = queue, main, state, api_factory

    def tick(self, generate=False, sync_mirrors=False):
        if generate and not rollout_enabled(self.main):
            raise RuntimeError('主表安全切换标记尚未登记，禁止启动新一轮生成')
        if generate:
            self.import_main_requests()
        rows = self.queue.client.listing(record_route(POOL))
        for row in rows:
            f = row['fields']
            if f.get('需求状态') not in ('待执行', '执行中', '沿原任务查询'):
                continue
            if not RECORD.fullmatch(row['record_id']):
                continue
            try:
                self.advance(row, generate, sync_mirrors)
            except Exception as exc:
                from ua_workflows.replica_studio_api import ReplicaError
                print('queue', row['record_id'], getattr(exc, 'code', type(exc).__name__), flush=True)
                if isinstance(exc, ReplicaError) and exc.code in {'read_failed', 'rate_limited', 'temporarily_rejected', 'authentication_required', 'translation_pending'}:
                    continue
                if generate:
                    # Do not move successful rows backwards or replay uncertain effects.
                    live = self.queue.record(POOL, row['record_id'])['fields']
                    if live.get('需求状态') in ('待执行', '执行中', '沿原任务查询'):
                        self.queue.put(row['record_id'], {'需求状态': '需核对', '执行说明': '保留原任务和回执，请核对后继续。'})

    def backfill_confirmed_quality(self, row):
        """Fill metadata on a completed, byte-identified handoff without submitting anything."""
        from ua_workflows.replica_products import require_job_product
        from ua_workflows.replica_studio_api import logo_review_fields, step_state

        rid, fields = row['record_id'], row['fields']
        if (not RECORD.fullmatch(rid) or fields.get('需求状态') != '已完成'
                or fields.get('产品') not in PRODUCTS or not text(fields.get('Replica任务ID'))
                or (text(fields.get('使用风险')) and text(fields.get('复刻说明')))):
            return
        media = {a.get('file_token'): (a.get('name'), a.get('size')) for a in fields.get('复刻结果') or []}
        work = self.state/'jobs'/rid
        for path in (work/'delivery').glob('*.json'):
            receipt = json.loads(path.read_text())
            file = receipt.get('file') or {}
            token = receipt.get('token')
            if token and receipt.get('stage') == 'complete' and media.get(token) == (file.get('name'), file.get('size')):
                break
        else:
            return
        job_id = text(fields['Replica任务ID'])
        pending = work/'quality-reconciliation.json'

        def readback(patch):
            actual = self.queue.record(POOL, rid)['fields']
            return (text(actual.get('Replica任务ID')) == job_id
                    and all(text(actual.get(key)) == value for key, value in patch.items()))

        if pending.exists():
            original = json.loads(pending.read_text())
            if original.get('job_id') == job_id and readback(original['fields']):
                if original.get('stage') != 'complete':
                    private_save(pending, {**original, 'stage': 'complete'})
            return
        api = self.api_factory()
        api.authenticate()
        job = api.job(job_id)
        require_job_product(job, fields['产品'])
        if job.get('id') != job_id or step_state(job, 'logo') != 'ready':
            return
        current = self.queue.record(POOL, rid)['fields']
        if (text(current.get('Replica任务ID')) != job_id or current.get('产品') != fields['产品']
                or current.get('需求状态') != '已完成' or current.get('复刻结果') != fields.get('复刻结果')):
            return
        patch = {key: val for key, val in quality_fields(fields['产品'], logo_review_fields(job),
                 [name for name in text(current.get('已完成语言')).split('、') if name]).items()
                 if not text(current.get(key))}
        if not patch:
            return
        intent = {'stage': 'intent', 'job_id': job_id, 'fields': patch, 'at': time.time()}
        private_save(pending, intent)
        try:
            self.queue.put(rid, patch)
        except Exception:
            pass
        if readback(patch):
            private_save(pending, {**intent, 'stage': 'complete'})
            print('quality readback', rid, flush=True)

    def quality_tick(self):
        # The quality service only owns completed deliveries recorded locally.
        # Main-table history is mirrored independently and has no such journal.
        jobs = self.state/'jobs'
        for work in jobs.iterdir() if jobs.is_dir() else ():
            if not RECORD.fullmatch(work.name) or not (work/'delivery').is_dir():
                continue
            try:
                self.backfill_confirmed_quality(self.queue.record(POOL, work.name))
            except Exception as exc:
                print('quality pending', work.name, getattr(exc, 'code', type(exc).__name__), flush=True)

    def import_main_requests(self):
        from types import SimpleNamespace
        from ua_workflows.replica_main_table import MainRunner, MainTableFeishu

        reader = SimpleNamespace(route=f'bitable/v1/apps/{APP}/tables/{MAIN}', feishu=MainTableFeishu())
        for row in MainRunner.requested_rows(reader):
            f = row['fields']
            raw = f.get(SOURCE) or []
            product = f.get('产品')
            if (f.get('素材类型') != '视频' or len(raw) != 1 or product not in PRODUCTS
                    or f.get('复刻执行标识') or f.get('复刻附件')):
                continue
            followup = '替换语言' in strings(f.get('复刻需求类型'))
            langs = strings(f.get('复刻目标语言')) if followup else []
            title = text(f.get('广告主')) or row['record_id']
            try:
                self.queue.intake({'_record_id': row['record_id'], '_file_token': raw[0]['file_token'], 'name': title},
                                  [{'product': product, 'action': 'translation' if followup else 'logo', 'languages': langs}],
                                  {'display_name': '主表'}, origin='主表迁移')
            except RequestError as exc:
                print('main intake', row['record_id'], exc.status, flush=True)

    def advance(self, row, generate, sync_mirrors=False):
        from scripts.replica_pool_run import Runner
        from ua_workflows.replica_cli import Checkpoint, download_many, logo_many, upload_many
        from ua_workflows.replica_studio_api import ReplicaError, logo_review_fields, step_state
        from ua_workflows.replica_products import afmuse_logo_options, afmuse_logo_result, require_job_product
        from ua_workflows.replica_translation import language_state, translate_many, translation_input

        q = self.queue
        rid, f = row['record_id'], row['fields']
        source = text(f.get('主表记录ID'))
        product = f.get('产品')
        if product not in PRODUCTS or not RECORD.fullmatch(source) or text(f.get('需求键')) != f'{source}:{product}':
            return
        matching = q.matching(source, product, f'{source}:{product}')
        if not matching or matching['record_id'] != rid:
            raise RuntimeError('同源产品需求归属变化')
        original = q.record(MAIN, source)['fields']
        attachments = original.get(SOURCE) or []
        if len(attachments) != 1:
            raise RuntimeError('原视频附件缺失或不唯一')
        attachment = attachments[0]
        previous = original_owner(q, self.main, source, product, attachment)
        wanted = strings(f.get('目标语言'))
        if any(language not in LANGUAGES for language in wanted):
            raise RuntimeError('目标语言不在配置中')
        if previous and previous.get('stage') in IN_FLIGHT:
            return  # The original watcher retains ownership until completion.
        if (sync_mirrors and not generate and previous and f.get('来源') == '主表迁移'
                and f.get('需求状态') == '沿原任务查询'):
            stage = previous.get('stage')
            tokens = {a['file_token'] for a in original.get('复刻附件') or []}
            expected = ({previous['feishu_token']} if previous.get('feishu_token') else
                        {a['token'] for a in previous.get('attachment_receipts') or [] if a.get('token')})
            if stage == 'verified' and expected and expected <= tokens:
                q.put(rid, {'需求状态': '已完成', 'Replica任务ID': previous.get('job_id') or '',
                            '执行说明': '已按原回执核对成品，原件和成品仍在关联主表记录。'})
            elif stage in {'upload_unknown', 'logo_unknown', 'failed', 'needs_review', 'source_failed'}:
                q.put(rid, {'需求状态': '需核对', '执行说明': '保留主表原回执，暂停新请求。'})
            return
        if previous and previous.get('stage') not in {'verified', 'skipped_existing'}:
            if generate:
                q.put(rid, {'需求状态': '需核对', '执行说明': '主表原任务未确认，保留所有回执。'})
            return
        if not generate:
            return
        if not previous and original.get('复刻附件') and (original.get('产品') or 'afizzy') == product:
            raise RuntimeError('已有成品但缺少可核验的同产品回执')

        work = self.state/'jobs'/rid
        api = self.api_factory()
        auth = api.authenticate()
        engine = Runner(work, q.client, api, auth, False, auth_mode=auth.get('auth_mode'), require_product=True)
        engine.product = product
        expected = (source, product, attachment['file_token'])

        def verify():
            live = q.record(POOL, rid)['fields']
            current = q.record(MAIN, source)['fields'].get(SOURCE) or []
            check = (text(live.get('主表记录ID')), live.get('产品'), current[0]['file_token'] if len(current) == 1 else None)
            if check != expected or live.get('需求状态') not in ('待执行', '执行中', '沿原任务查询'):
                raise RuntimeError('需求或原附件在执行前发生变化')
            return live

        engine.check_claim = verify
        ck = Checkpoint(work/'checkpoint.json', auth['account_id'])
        engine.ck = ck
        verify()
        if previous:
            job = previous.get('job_id')
            if not job:
                raise RuntimeError('已有历史结果但缺少 Replica 原任务号')
        else:
            local = source_file(engine, source, attachment, work)
            verify()
            response = upload_many(lambda: api, [str(local)], ck, product_for_path=lambda _: product)['results'][0]
            if not response.get('ok'):
                raise ReplicaError(response.get('code', 'result_unknown'), '原上传回执尚未确认')
            job, = response['ids']
        live = verify()
        if text(live.get('Replica任务ID')) not in ('', job):
            raise RuntimeError('需求未绑定同一 Replica 任务')
        q.put(rid, {'Replica任务ID': job, '需求状态': '执行中'})
        platform = api.job(job)
        require_job_product(platform, product)
        phase = step_state(platform, 'logo')
        if phase in {'error', 'review'}:
            raise RuntimeError('Replica 换 Logo 未产出可交付结果')
        if phase != 'ready':
            if phase == 'waiting' and step_state(platform, 'analysis') == 'ready' and not previous:
                verify()
                options = afmuse_logo_options(api) if product == 'afmuse' else api.smart_options()
                result = logo_many(api, [job], ck, options=options)['results'][0]
                if not result.get('ok'):
                    raise ReplicaError(result.get('code', 'result_unknown'), '换 Logo 受理回执尚未确认')
            return
        if product == 'afmuse':
            afmuse_logo_result(platform)
        review = logo_review_fields(platform)

        if not wanted:
            result = download_many(api, [job], ck, work/'result')['results'][0]
            if not result.get('ok'):
                raise ReplicaError(result.get('code', 'read_failed'), '暂时无法下载原换 Logo 成片')
            self.deliver(rid, verify, work, engine, 'logo', Path(result['path']), [], review=review, final=True)
            return

        requested = [LANGUAGES[x] for x in wanted]
        if (platform.get('translation') or {}).get('source_language') in requested:
            raise RuntimeError('目标语言包含原视频语言，请调整目标')
        settled = text(verify().get('已完成语言')).split('、')
        waiting = [code for name, code in zip(wanted, requested) if name not in settled]
        if not waiting:
            current = verify()
            if not current.get('复刻结果'):
                raise RuntimeError('没有可核验的原成品附件，保留原语言回执')
            fields = {'需求状态': '已完成', **quality_fields(product, review, wanted)}
            q.put(rid, fields)
            checked = q.record(POOL, rid)['fields']
            if any(text(checked.get(key)) != value for key, value in fields.items()):
                raise RuntimeError('复刻风险或说明未读回')
            return
        present = (platform.get('translation') or {}).get('languages') or {}
        missing = [code for code in waiting if code not in present]
        options = dict(parts=['text', 'voice'], input_mode='original', trim=TRIM)
        if missing and translation_input(platform, input_mode='original')['ready']:
            verify()
            answer = translate_many(api, [job], ck, missing, **options)['results'][0]
            if not answer.get('ok'):
                raise ReplicaError(answer.get('code', 'result_unknown'), '翻译受理回执待核对')
            return
        for name, code in zip(wanted, requested):
            if name in settled or language_state(platform, code, options['parts'], input_mode='original', trim=TRIM) != 'ready':
                continue
            path = work/'prepared'/f'{code}.json'
            progress = json.loads(path.read_text()) if path.exists() else {'job_id': job, 'language': code}
            # Only use a matching paid receipt. Older jobs without per-language proof stay for review.
            final = engine.prepare_pool_translation(row, code, path, progress, resume_only=True, tag=f'{rid}-{code}', announce=False)
            next_done = [x for x in settled if x] + [name]
            self.deliver(rid, verify, work, engine, code, final, next_done,
                         review=review, final=set(wanted) <= set(next_done))
            return

    def deliver(self, rid, verify, work, engine, variant, path, languages, *, review, final):
        q = self.queue
        journal = work/'delivery'/f'{variant}.json'
        stage = json.loads(journal.read_text()) if journal.exists() else {}
        fields = verify()
        tokens = [entry['file_token'] for entry in (fields.get('复刻结果') or [])]

        def complete():
            state = q.record(POOL, rid)['fields']
            actual = {item['file_token']: item for item in (state.get('复刻结果') or [])}
            confirmed = stage.get('token')
            original = stage.get('file') or {}
            matches = (confirmed in actual and set(stage['before']) <= actual.keys()
                       and all(actual[confirmed].get(key) == original[key] for key in ('name', 'size') if key in original)
                       and set(languages) <= set(text(state.get('已完成语言')).split('、'))
                       and all(text(state.get(key)) == value for key, value in stage.get('quality', {}).items()))
            if matches:
                private_save(journal, {**stage, 'stage': 'complete'})
            return matches

        if stage.get('stage') in {'write_intent', 'complete'}:
            if complete():
                return
            raise RuntimeError('原成品写入结果待核对，禁止重放')
        if stage.get('stage') == 'attachment_intent':
            raise RuntimeError('原成品上传结果待核对，禁止重传')
        if stage.get('stage') != 'attached':
            from ua_workflows.replica_studio_api import digest
            stage = {'stage': 'attachment_intent', 'before': tokens,
                     'file': {'path': str(path.resolve()), 'size': path.stat().st_size,
                              'sha256': digest(path), 'name': f'{engine.product}_{variant}.mp4'}}
            private_save(journal, stage)
            token, = engine.attach(path, f'{engine.product}_{variant}.mp4')
            stage.update(stage='attached', token=token['file_token'])
            private_save(journal, stage)
        live = verify()
        if [item['file_token'] for item in (live.get('复刻结果') or [])] != stage['before']:
            raise RuntimeError('原成品附件已变化，保留所有新旧文件')
        # If the operator added languages while this one was rendering, keep the row open.
        wanted_now = set(strings(live.get('目标语言')))
        complete_now = final and wanted_now <= set(languages)
        stage.update(stage='write_intent', quality=quality_fields(engine.product, review, languages))
        private_save(journal, stage)
        try:
            q.put(rid, {'复刻结果': [{'file_token': token} for token in [*stage['before'], stage['token']]],
                        '已完成语言': '、'.join(languages), '需求状态': '已完成' if complete_now else '执行中',
                        **stage['quality']})
        except Exception:
            pass
        if not complete():
            raise RuntimeError('成品未读回，保留上传及写表回执')


def main():
    parser = argparse.ArgumentParser()
    base = Path.home()/'oliver/afizzy-state/data'
    parser.add_argument('--state', type=Path, default=base/'imitator')
    parser.add_argument('--main', type=Path, default=base/'replica-main-table-worker')
    parser.add_argument('--once', action='store_true')
    parser.add_argument('--generate', action='store_true')
    parser.add_argument('--sync-mirrors', action='store_true', help='只更新迁移行的已核对进度，不发起生成')
    parser.add_argument('--quality-only', action='store_true', help='仅核对已完成回执并补写风险和说明')
    args = parser.parse_args()
    if args.quality_only and (args.generate or args.sync_mirrors):
        parser.error('风险回填进程独立运行，不能派发生成或同步旧任务状态')
    from ua_workflows.social_chat_browser_daily import Feishu
    from ua_workflows.replica_studio_api import ReplicaAPI
    os.umask(0o077)
    bound = json.loads((args.main/'cli-state.json').read_text())['account_id']
    with lock(args.state/('quality-worker.lock' if args.quality_only else 'worker.lock')):
        api = lambda: ReplicaAPI.configured(auth_mode='browser', expected_account=bound, confirm_paid=True)
        worker = None if args.quality_only else Worker(Requests(args.state/'queue', Feishu()), args.main, args.state, api)
        while True:
            if args.quality_only:
                try:
                    Worker(Requests(args.state/'queue', Feishu()), args.main, args.state, api).quality_tick()
                except (OSError, ValueError) as exc:
                    if args.once:
                        raise
                    print('quality scan pending', type(exc).__name__, flush=True)
            else:
                worker.tick(generate=args.generate, sync_mirrors=args.sync_mirrors)
            if args.once:
                break
            time.sleep(45)


if __name__ == '__main__':
    main()
