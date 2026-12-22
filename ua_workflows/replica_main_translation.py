"""Main-table video translation and shared attachment-vector delivery journals."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import time
import tempfile

from ua_workflows.replica_cli import download_many
from ua_workflows.replica_recovery import retry_delay
from ua_workflows.replica_request_pool import record
from ua_workflows.replica_studio_api import ReplicaError, digest, logo_review_fields, save_private, step_state
from ua_workflows.replica_products import (
    AFMUSE, afmuse_cta, afmuse_cta_asset, afmuse_logo_result, prepare_afmuse_story, require_job_product,
)
from ua_workflows.replica_translation import (
    FULL_VIDEO_TRIM, VOICE_PARTS, translate_voice_many, translate_many, language_state,
    download_translations, video_duration,
)
from ua_workflows.social_chat_media_orientation import require_non_landscape
from ua_workflows.social_chat_replica import APP, check_record, upload_attachment

TRANSLATION_TRIM = FULL_VIDEO_TRIM
TESTED_TRIM = {'remove_cta': True, 'remove_gameplay': False}


def _same_attachments(row, field, files):
    actual=row['fields'].get(field) or []
    expected={(x['token'],x['name'],x['size']) for x in files if x.get('token')}
    return (len(expected)==len(files)==len(actual) and
            {(x.get('file_token'),x.get('name'),x.get('size')) for x in actual}==expected)


def _merge_attachments(preserved, files):
    merged = {item['token']: item for item in preserved}
    for item in files:
        token = item.get('token')
        if token in merged:
            if any(merged[token][key] != item[key] for key in ('name', 'size')):
                raise ReplicaError('checkpoint_conflict', '复用的附件身份不一致')
        else:
            merged[token] = item
    return list(merged.values())


class MainTranslationMixin:
    def existing_attachment_hashes(self, rid, item):
        from ua_workflows.social_chat_template_fallback import download
        hashes = []
        with tempfile.TemporaryDirectory(dir=self.state.root) as folder:
            for index, attachment in enumerate(item['existing_attachments']):
                path = Path(folder) / (str(index) + '.mp4')
                try:
                    download(self.feishu, {'feishu': {'table_id': self.state.scope['table_id']}},
                             {'field_id': self.settings['fields'][self.state.scope['target_field']]},
                             rid, attachment, path)
                except (OSError, ValueError) as error:
                    raise ReplicaError('read_failed', '无法核验已有附件') from error
                hashes.append({**attachment, 'sha256': digest(path)})
        return hashes

    def translation_parts(self, job_id):
        # In-flight historical tasks must be polled against their submitted parts.
        attempts = (self.checkpoint.get('translations', job_id) or {}).get('attempts') or []
        return list(attempts[-1]['options']['parts']) if attempts else list(VOICE_PARTS)

    def translation_options_for(self, value):
        item = self.state.items[value['record_id']]
        attempts = (self.checkpoint.get('translations', value['job_id']) or {}).get('attempts') or []
        if attempts:
            options = attempts[-1]['options']
            return list(options['parts']), options.get('trim', FULL_VIDEO_TRIM)
        if item.get('translation_policy') == 'text-voice-remove-cta-v1':
            return ['text', 'voice'], TESTED_TRIM
        return list(VOICE_PARTS), FULL_VIDEO_TRIM

    def uses_translation(self,value):
        return (self.state.items[value['record_id']]['action']=='替换语言'
                and value.get('logo_prerequisite_complete') is True)

    def logo_required(self,rid):
        return not self.uses_translation(self.state.get(rid))

    def _finish_logo_prerequisite(self,rid):
        value=self.state.get(rid)
        if self.state.items[rid]['action']!='替换语言' or value.get('logo_prerequisite_complete') or value['stage']!='logo_ready':return
        job=self.api.job(value['job_id']);view=job.get('logo_replace_view') or {}
        if self.state.items[rid].get('product') == AFMUSE:
            afmuse_logo_result(job)
        if job.get('last_action')!='logo_replace' or step_state(job,'logo')!='ready' or not view.get('result_file'):
            raise ReplicaError('read_failed','Logo成品完成证据发生变化，未提交翻译')
        value.update(stage='analysis_ready',logo_prerequisite_complete=True,
                     prerequisite_logo_result_file=view['result_file'],prerequisite_logo_revision=job['revision'],
                     last_message='Logo已完成，正在核验翻译输入', **logo_review_fields(job))
        self.state.put(rid,value)

    def prepare_translation(self,rid,item):
        value=self.state.get(rid)
        if not value.get('logo_prerequisite_complete'):return False
        if self.now()<value.get('translation_input_check_after',0):return False
        try:
            job=self.api.job(value['job_id']);view=job.get('logo_replace_view') or {}
            if item.get('product') == AFMUSE:
                afmuse_logo_result(job)
            if (job.get('last_action') not in {'logo_replace', 'translate'} or step_state(job,'logo')!='ready'
                    or view.get('result_file')!=value['prerequisite_logo_result_file']):
                raise ReplicaError('invalid_media','翻译前的Logo结果或路线已变化，未提交翻译')
            proof=value.get('translation_input_proof') or {}
            selected=job.get('source_file')
            if (proof.get('revision')==job['revision'] and proof.get('matches_logo')
                    and proof.get('input')=='original' and selected==proof.get('selected_video_file')
                    and proof.get('duration_seconds')):
                return self._eligible(rid)
            downloaded=download_many(self.api,[job['id']],self.checkpoint,self.state.root/'translation-inputs')
            files=[v for v in downloaded['results'] if v.get('ok')]
            if len(files)!=1:
                failure=next((v for v in downloaded['results'] if not v.get('ok')), {})
                raise ReplicaError(failure.get('code') or 'invalid_media','Logo中间成品尚未核验',failure.get('http_status'))
            logo=files[0]
            if item.get('existing_logo'):
                hashes = self.existing_attachment_hashes(rid, item)
                fixed = item['existing_logo'].get('fixed_delivery')
                if fixed:
                    matches = [x for x in hashes if x['file_token'] == fixed['file_token'] and x['sha256'] == fixed['sha256']]
                    valid = len(matches) == 1 and logo['sha256'] == fixed['logo_input_sha256']
                else:
                    valid = sum(x['sha256'] == logo['sha256'] for x in hashes) == 1
                if not valid:
                    raise ReplicaError('invalid_media', '表格Logo附件与Replica任务成品不一致或不唯一')
                value['existing_attachment_hashes'] = hashes
            # The translation action's input=original selects the full current
            # source, including Logo replacement. source_video is a different
            # story-only route and must not be selected by this workflow.
            source=job.get('source_file')
            if not isinstance(source,str) or not source:raise ReplicaError('invalid_media','任务未声明原视频文件')
            receipt=self.api.download(job['id'],{'name':Path(source).name,'bytes':logo['size'],
                'url':'/api/jobs/'+job['id']+'/files/'+source},self.state.root/'translation-input-proof'/job['id']/'source.mp4')
            if receipt['sha256']!=logo['sha256']:
                raise ReplicaError('invalid_media','当前翻译源不是换Logo成品，未提交翻译')
            _, trim = self.translation_options_for(value)
            proof={'revision':job['revision'],'selected_video_file':source,'logo_result_file':view['result_file'],
                   'sha256':logo['sha256'],'size':logo['size'],'matches_logo':True,
                   'input':'original','trim':dict(trim),'duration_seconds':video_duration(receipt['path'])}
            if item.get('product') == AFMUSE:
                proof['afmuse_story_seconds'] = view['report']['finish']['story_s']
            value.update(translation_input_proof=proof,logo_intermediate=logo)
            value.pop('error',None);value.pop('translation_input_check_after',None);self.state.put(rid,value)
            return self._eligible(rid)
        except ReplicaError as error:
            temporary=error.code in {'read_failed','rate_limited','result_unknown'} or (error.status or 0)>=500
            value.update(error=str(error))
            if temporary:
                count=value.get('translation_input_attempts',0)+1
                value.update(translation_input_attempts=count,translation_input_check_after=self.now()+retry_delay(count,error.retry_after))
            else:value['stage']='needs_review'
            self.state.put(rid,value)
            return False

    def submit_translation(self, job_id, item):
        value=next(v for v in self.state.all() if v.get('job_id')==job_id)
        prior=self.checkpoint.get('translations',job_id) or {}
        parts, trim = self.translation_options_for(value)
        if prior.get('attempts'):
            covered = {language for attempt in prior['attempts'] for language in attempt['options']['languages']}
            if set(item['languages']) <= covered:
                return translate_many(self.api,[job_id],self.checkpoint,item['languages'],parts=parts,
                                      input_mode='original',trim=trim)
        if not self.uses_translation(value) or not (value.get('translation_input_proof') or {}).get('matches_logo'):
            return {'results':[{'id':job_id,'ok':False,'code':'invalid_translation','message':'必须先核验换Logo成品，再提交翻译'}]}
        job=self.api.job(job_id)
        if item.get('product') == AFMUSE:
            afmuse_logo_result(job)
        proof=value['translation_input_proof'];selected=job.get('source_file')
        if selected!=proof['selected_video_file'] or proof.get('input')!='original' or not proof.get('duration_seconds'):
            return {'results':[{'id':job_id,'ok':False,'code':'invalid_translation','message':'实际翻译输入与已核验Logo成品不匹配，未提交'}]}
        source=(job.get('translation') or {}).get('source_language')
        if source in item['languages']:
            return {'results':[{'id':job_id,'ok':False,'code':'invalid_translation',
                                'message':'目标语言包含原视频语言，请选择不同语言；未提交翻译'}]}
        if item.get('translation_policy') == 'text-voice-remove-cta-v1':
            return translate_many(self.api, [job_id], self.checkpoint, item['languages'], parts=parts,
                                  input_mode='original', trim=trim)
        return translate_voice_many(self.api, [job_id], self.checkpoint, item['languages'])

    def poll(self, record_ids=None):
        for rid in record_ids or list(self.state.items):
            value=self.state.get(rid);item=self.state.items[rid]
            if not self.uses_translation(value) or value['stage']=='uploaded':
                super().poll([rid]);self._finish_logo_prerequisite(rid);continue
            if value['stage'] not in {'logo_accepted','logo_submitting'}:
                continue
            job=self.api.job(value['job_id'])
            if item.get('product') == AFMUSE:
                require_job_product(job, AFMUSE)
            parts, trim = self.translation_options_for(value)
            states={lang:language_state(job,lang,parts,input_mode='original',trim=trim)
                    for lang in item['languages']}
            value.update(last_status=job.get('status'),last_message=job.get('message'),translation_states=states)
            if all(s=='ready' for s in states.values()):
                value['stage']='logo_ready'
            elif any(s in {'error','review'} for s in states.values()) or job.get('status') in {'error','interrupted'}:
                value.update(stage='failed',error=job.get('error') or job.get('message') or '翻译任务没有可用结果')
            elif value['stage']=='logo_submitting':
                value['stage']='logo_unknown'
            self.state.put(rid,value)

    def download_all(self, record_ids=None):
        for rid in record_ids or list(self.state.items):
            item=self.state.items[rid];value=self.state.get(rid)
            if item['action']!='替换语言':
                super().download_all([rid]);continue
            if not self.uses_translation(value) or value['stage']!='logo_ready' or self.now()<value.get('download_check_after',0):continue
            result=download_translations(self.api,[value['job_id']],self.checkpoint,
                                         self.state.root/'results',item['languages'])
            videos=[v for v in result['results'] if v.get('kind')=='video']
            ready=[v for v in videos if v.get('ok')]
            mapping={v.get('language'):v for v in ready}
            if (len(mapping)==len(ready)==len(item['languages']) and set(mapping)==set(item['languages'])
                    and all(v.get('full_decode_passed') for v in ready)):
                expected=(value.get('translation_input_proof') or {}).get('duration_seconds')
                story_seconds = (value.get('translation_input_proof') or {}).get('afmuse_story_seconds')
                durations={}
                try:
                    if not expected:
                        raise ReplicaError('invalid_media','缺少完整翻译输入时长证据，未回填')
                    if item.get('product') == AFMUSE and (not story_seconds or not 0 < story_seconds < expected):
                        raise ReplicaError('invalid_media', '缺少 Afmuse 主体与片尾分界')
                    for lang in item['languages']:
                        actual=video_duration(mapping[lang]['path']);durations[lang]=actual
                        candidates = [expected, story_seconds] if item.get('product') == AFMUSE and story_seconds else [expected]
                        if all(abs(actual - duration) > 0.25 for duration in candidates):
                            raise ReplicaError('translation_duration_mismatch',
                                f'{lang}翻译成片{actual:.3f}秒与完整输入{expected:.3f}秒不符，未回填、不自动重做')
                except ReplicaError as error:
                    value.update(stage='needs_review',error=str(error),translation_durations=durations)
                    self.state.put(rid,value);continue
                outputs=[]
                for lang in item['languages']:
                    receipt={k:mapping[lang][k] for k in ['path','name','size','sha256','full_decode_passed']}
                    receipt['duration_seconds'] = durations[lang]
                    if item.get('product') == AFMUSE:
                        receipt.update(self._finish_afmuse_translation(rid, lang, receipt, durations[lang], story_seconds))
                    receipt.update(language=lang,
                                   name=Path(item['source_name']).stem+'_translation_'+lang+Path(receipt['name']).suffix)
                    outputs.append(receipt)
                value.update(stage='downloaded',outputs=outputs,delivery_kind='translation_multi')
                value.pop('error',None);value.pop('download_check_after',None)
            else:
                failure=next((v for v in videos if not v.get('ok')),None)
                code=failure.get('code') if failure else 'translation_outputs_mismatch'
                if code in {'authentication_required', 'account_changed', 'permission_denied'}:
                    raise ReplicaError(code, 'Replica translation download requires the original account')
                count=value.get('download_attempts',0)+1
                temporary=bool(failure and (code in {'read_failed','rate_limited'} or failure.get('retryable')
                                           or (failure.get('http_status') or 0)>=500))
                value.update(download_attempts=count,error=code)
                if temporary:value['download_check_after']=self.now()+retry_delay(count,failure.get('retry_after'))
                else:value['stage']='needs_review'
            self.state.put(rid,value)

    def _finish_afmuse_translation(self, rid, lang, receipt, seconds, story_seconds):
        from ua_workflows.replica_logo_workflow import PARTIAL_NAME, _compose

        asset, default_ids = afmuse_cta_asset(self.api, lang)
        root = self.state.root / 'results' / 'afmuse-translation' / rid
        root.mkdir(parents=True, exist_ok=True)
        output = root / f'{lang}.mp4'
        with tempfile.TemporaryDirectory(dir=root) as folder:
            work = Path(folder)
            cta_id = asset['id']
            try:
                cta, cta_language = afmuse_cta(self.api, lang, self.state.root / 'cta', asset=asset)
            except ReplicaError as error:
                if error.code not in {'read_failed', 'unsupported_endpoint', 'authentication_required', 'permission_denied'}:
                    raise
                # Use the branded default already included in the authorized
                # job result only when no localized replacement was selected.
                if asset.get('language') not in (None, 'en') or cta_id not in default_ids:
                    raise
                value = self.state.get(rid)
                view = afmuse_logo_result(self.api.job(value['job_id']))
                finish = view['report']['finish']
                logo = value.get('logo_intermediate') or {}
                proof = value.get('translation_input_proof') or {}
                cta_seconds = finish.get('cta_s')
                cta_language = finish.get('cta_language')
                cta_id = finish.get('cta_id')
                if (cta_id not in default_ids or cta_language != 'en'
                        or proof.get('logo_result_file') != view['result_file']
                        or proof.get('afmuse_story_seconds') != story_seconds
                        or finish.get('story_s') != story_seconds
                        or type(cta_seconds) not in (float, int) or not 0 < cta_seconds < 30
                        or not logo.get('full_decode_passed') or not logo.get('sha256')
                        or proof.get('sha256') != logo['sha256']):
                    raise ReplicaError('invalid_media', '原任务成品没有可核验的 Afmuse 默认片尾') from error
                logo_file = Path(logo['path']).resolve()
                if (not logo_file.is_relative_to(self.state.root) or digest(logo_file) != logo['sha256']
                        or abs(video_duration(logo_file) - story_seconds - cta_seconds) > 0.15):
                    raise ReplicaError('invalid_media', 'Afmuse 片尾与换 Logo 成品回执不一致') from error
                cta = prepare_afmuse_story(logo_file, cta_seconds, work / 'cta.mp4', start=story_seconds)
                if abs(video_duration(cta) - cta_seconds) > 0.15:
                    raise ReplicaError('invalid_media', '提取的 Afmuse 片尾长度与平台回执不符')
            story = Path(receipt['path'])
            if abs(seconds - story_seconds) > 0.25:
                story = prepare_afmuse_story(story, story_seconds, work / 'story.mp4')
            result = _compose(story, cta, None, work / 'result.mp4', add_corner=False)
            (work / PARTIAL_NAME).replace(output)
        return {'path': str(output), 'size': result['size'], 'sha256': result['sha256'],
                'duration_seconds': result['duration_s'], 'full_decode_passed': True,
                'cta_id': cta_id, 'cta_language': cta_language}

    def deliver_records(self, values):
        for value in values:
            if self.state.items[value['record_id']]['action']=='替换语言':self._deliver_languages(value)
            else:super().deliver_records([value])

    def _delivery_journal(self,rid):
        folder = 'image-delivery' if self.state.items[rid].get('engine') == 'videolab' else 'translation-delivery'
        if self.state.items[rid].get('existing_logo'):
            return self.state.root/folder/self.state.items[rid]['execution_id']/(rid+'.json')
        return self.state.root/folder/(rid+'.json')

    def check_delivery_record(self,row,item):
        check_record(row,item,self.state.scope)

    def _read_language_write(self,value,journal):
        if not self._eligible(value['record_id']):return
        row=record(self.feishu,self.route,value['record_id'])
        self.check_delivery_record(row,self.state.items[value['record_id']])
        preserved=journal.get('preserved_files', [])
        if _same_attachments(row,self.state.scope['target_field'],_merge_attachments(preserved, journal['files'])):
            value.update(stage='verified',attachment_receipts=journal['files'])
            value.pop('error',None)
        elif not _same_attachments(row,self.state.scope['target_field'],preserved):
            value.update(stage='needs_review',error='本行已有其他附件，未覆盖')
        else:
            value.update(stage='write_unknown',error='成品附件写回回执待核对，不重复发送写表请求',
                         write_check_after=self.now()+self.health.policy['reconcile_interval'])
        self.state.put(value['record_id'],value)

    def _deliver_languages(self,value):
        rid=value['record_id'];self.refresh_feishu()
        outputs=value['outputs'];path=self._delivery_journal(rid)
        signature=hashlib.sha256(json.dumps(outputs,sort_keys=True).encode()).hexdigest()
        if path.exists():
            journal=json.loads(path.read_text())
            if journal['signature']!=signature or journal['job_id']!=value['job_id']:
                raise ReplicaError('checkpoint_conflict','多附件交付断点不匹配')
        else:
            journal={'version':1,'record_id':rid,'job_id':value['job_id'],'signature':signature,
                     'preserved_files':[{'token':x['file_token'],'name':x['name'],'size':x['size']}
                                        for x in self.state.items[rid].get('existing_attachments', [])],
                     'files':[{**v,'upload_stage':'prepared'} for v in outputs],'write_stage':'prepared'}
            save_private(path,journal)
        if journal['write_stage']!='prepared':
            self._read_language_write(value,journal);return
        if not self._eligible(rid):return
        for f in journal['files']:
            local=Path(f['path'])
            if not (f.get('full_decode_passed') and local.is_file() and local.stat().st_size==f['size'] and digest(local)==f['sha256']):
                raise ReplicaError('invalid_media','本地成品校验失败，未上传附件')
            require_non_landscape(local,f['sha256'])
            if f['upload_stage']=='accepted':continue
            matches = [x for x in value.get('existing_attachment_hashes', []) if x['sha256'] == f['sha256']]
            if len(matches) > 1:
                raise ReplicaError('checkpoint_conflict', '多个已有附件与翻译成品相同')
            if matches:
                f.update(upload_stage='accepted', token=matches[0]['file_token'], name=matches[0]['name'])
                save_private(path, journal)
                continue
            if f['upload_stage']!='prepared':
                value.update(stage='attachment_unknown',error='成品附件上传回执未知，不重复上传')
                self.state.put(rid,value);return
            f['upload_stage']='dispatching';save_private(path,journal)
            value.update(stage='feishu_upload_intent',delivery_kind=value.get('delivery_kind','translation_multi'));self.state.put(rid,value)
            try:
                token=upload_attachment(self.feishu,{'feishu':{'app_token':self.state.scope.get('app_token', APP)}},local,f['name'])
                if not isinstance(token,str) or not token:raise ValueError('Empty attachment token')
            except Exception as error:
                f.update(upload_stage='unknown',upload_error=type(error).__name__);save_private(path,journal)
                value.update(stage='attachment_unknown',error='成品附件上传回执未知，保留已核验成品，不自动重传')
                self.state.put(rid,value);return
            f.update(upload_stage='accepted',token=token);save_private(path,journal)
        value.update(stage='feishu_uploaded',attachment_receipts=journal['files']);self.state.put(rid,value)
        if not self._eligible(rid):return
        row=record(self.feishu,self.route,rid)
        self.check_delivery_record(row,self.state.items[rid])
        preserved = journal.get('preserved_files', [])
        merged = _merge_attachments(preserved, journal['files'])
        if _same_attachments(row,self.state.scope['target_field'],merged):
            self._read_language_write(value,journal);return
        if not _same_attachments(row,self.state.scope['target_field'],preserved):
            self._read_language_write(value,journal);return
        journal.update(write_stage='dispatching',dispatched_at=time.time());save_private(path,journal)
        value.update(stage='write_intent');self.state.put(rid,value)
        try:
            self.feishu.call('POST',self.route+'/records/batch_update',json={'records':[
                {'record_id':rid,'fields':{self.state.scope['target_field']:[{'file_token':f['token']} for f in merged]}}]})
        except Exception as error:
            journal.update(write_stage='unknown',write_error=type(error).__name__)
        else:journal['write_stage']='accepted'
        save_private(path,journal);self._read_language_write(value,journal)

    def can_reconcile(self,value):
        if value.get('delivery_kind') in {'translation_multi','image_multi'} and value['stage'] in {'write_intent','write_unknown'}:
            return False  # The legacy writer expects one token; use the vector journal below.
        return super().can_reconcile(value)

    def reconcile_unknown_logos(self):
        super().reconcile_unknown_logos()
        for rid in list(self.state.items):self._finish_logo_prerequisite(rid)

    def reconcile_writes(self):
        for value in self.state.all():
            if value.get('delivery_kind') not in {'translation_multi','image_multi'} or not self.record_available(value['record_id']):continue
            path=self._delivery_journal(value['record_id'])
            if not path.exists():continue
            journal=json.loads(path.read_text())
            if value['stage'] in {'write_intent','write_unknown'} and self.now()>=value.get('write_check_after',0):
                self._read_language_write(value,journal)
            elif value['stage']=='feishu_upload_intent':
                if any(f['upload_stage'] in {'dispatching','unknown'} for f in journal['files']):
                    value.update(stage='attachment_unknown',error='附件派发中断，未重放上传')
                else:value['stage']='downloaded'  # Only accepted/prepared attachment intents can continue.
                self.state.put(value['record_id'],value)
        super().reconcile_writes()
