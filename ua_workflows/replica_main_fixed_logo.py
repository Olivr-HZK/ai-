"""Fixed Logo for new video-only Logo admissions in the main-table listener."""
from pathlib import Path

from ua_workflows.replica_logo_workflow import POLICY, finish_fixed_logo, fixed_submission_options, require_fixed_logo_tools
from ua_workflows.replica_recovery import retry_delay
from ua_workflows.replica_studio_api import FIXED_LOGO_OPTIONS, ReplicaAPI, ReplicaError
from ua_workflows.replica_products import AFMUSE, afmuse_logo_options, afmuse_logo_result, require_job_product


class MainFixedLogoMixin:
    def __init__(self, *args, fixed_logo_api_factory=None, **kwargs):
        self.fixed_logo_api_factory = fixed_logo_api_factory
        super().__init__(*args, **kwargs)

    def _uses_fixed_logo(self, rid):
        return self.state.items[rid].get('video_logo_policy') == POLICY

    def _fixed_logo_api(self):
        expected = self.settings['expected_account']
        api = self.fixed_logo_api_factory() if self.fixed_logo_api_factory else ReplicaAPI.configured(
            auth_mode='device', expected_account=expected, confirm_paid=True)
        identity = api.authenticate()
        if identity['account_id'] != expected or self.checkpoint.account != expected:
            raise ReplicaError('account_changed', '固定换Logo使用的设备账号与主表断点不一致')
        if not {'read', 'run', 'download'} <= set(identity.get('scopes') or []):
            raise ReplicaError('permission_denied', '固定换Logo需要设备授权读取、生成和下载权限')
        return api

    def _record_fixed_logo_error(self, value, error, retry_key):
        value.update(error=str(error), error_code=error.code)
        if self._replica_can_wait(error):
            attempts = value.get('fixed_logo_attempts', 0) + 1
            value.update(fixed_logo_attempts=attempts, **{retry_key: self.now() + retry_delay(attempts, error.retry_after)})
        else:
            value['stage'] = 'needs_review'
        self.state.put(value['record_id'], value)

    @staticmethod
    def _fixed_logo_job(api, job_id):
        job = api.job(job_id)
        if job.get('id') != job_id:
            raise ReplicaError('checkpoint_conflict', '固定换Logo任务身份与主表不一致')
        return job

    def _submit_required_logo(self, rid, claimed):
        if self.state.items[rid].get('product') == AFMUSE:
            if self.now() < claimed.get('fixed_logo_check_after', 0):
                return None
            try:
                job = self.api.job(claimed['job_id'])
                require_job_product(job, AFMUSE)
                options = afmuse_logo_options(self.api)
            except ReplicaError as error:
                self._record_fixed_logo_error(claimed, error, 'fixed_logo_check_after')
                return None
            if self.stop_requested() or not self._eligible(rid):
                return None
            return self.submit_all_logos([rid], options=options, expected_revision=job['revision'])
        if not self._uses_fixed_logo(rid):
            return super()._submit_required_logo(rid, claimed)
        if self.now() < claimed.get('fixed_logo_check_after', 0):
            return None
        try:
            require_fixed_logo_tools()
            api = self._fixed_logo_api()
            job = self._fixed_logo_job(api, claimed['job_id'])
            revision = fixed_submission_options(api, job, self.checkpoint, self.state.root / 'results')
        except ReplicaError as error:
            self._record_fixed_logo_error(claimed, error, 'fixed_logo_check_after')
            return None
        except OSError:
            self._record_fixed_logo_error(claimed, ReplicaError('local_io_failed', '无法保存固定换Logo的本地素材或断点'),
                                          'fixed_logo_check_after')
            return None
        if self.stop_requested() or not self._eligible(rid):
            return None
        for key in ('error', 'error_code', 'fixed_logo_check_after', 'fixed_logo_attempts'):
            claimed.pop(key, None)
        self.state.put(rid, claimed)
        return self.submit_all_logos([rid], options=FIXED_LOGO_OPTIONS, api=api, expected_revision=revision)

    def download_all(self, record_ids=None):
        for rid in record_ids or list(self.state.items):
            if not self._uses_fixed_logo(rid):
                item = self.state.items[rid]
                value = self.state.get(rid)
                if (item.get('product') == AFMUSE and item['action'] == '替换logo'
                        and value['stage'] == 'logo_ready'):
                    try:
                        afmuse_logo_result(self.api.job(value['job_id']))
                    except ReplicaError as error:
                        self._record_fixed_logo_error(value, error, 'download_check_after')
                        continue
                super().download_all([rid])
                continue
            value = self.state.get(rid)
            if value['stage'] != 'logo_ready' or self.now() < value.get('download_check_after', 0):
                continue
            try:
                require_fixed_logo_tools()
                api = self._fixed_logo_api()
                job = self._fixed_logo_job(api, value['job_id'])
                result = finish_fixed_logo(api, job, self.checkpoint, self.state.root / 'results')
                if result is None:
                    raise ReplicaError('read_failed', '设备接口尚未读到已完成的固定换Logo成品')
            except ReplicaError as error:
                self._record_fixed_logo_error(value, error, 'download_check_after')
                continue
            except (OSError, KeyError, ValueError, ZeroDivisionError):
                self._record_fixed_logo_error(value, ReplicaError('invalid_media', '固定换Logo成品本地拼接或校验未通过'),
                                              'download_check_after')
                continue
            stem = Path(self.state.items[rid]['source']['name']).stem
            output = {key: result[key] for key in ('path', 'size', 'sha256', 'full_decode_passed')}
            output['name'] = stem + '_logo_cta.mp4'
            value.update(stage='downloaded', output=output, fixed_logo_input=result['logo_input'],
                         fixed_logo_cta={'id': result['cta_id'], 'language': result['language']},
                         visual_review_flagged=result['visual_review_flagged'],
                         visual_review_message=result['visual_review_message'])
            if 'logo_usage_risk' in result:
                value['logo_usage_risk'] = result['logo_usage_risk']
            for key in ('error', 'error_code', 'download_check_after', 'fixed_logo_attempts'):
                value.pop(key, None)
            self.state.put(rid, value)
