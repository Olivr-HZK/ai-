"""Plan and resume an isolated Afizzy weekly collection."""
import argparse
from collections import Counter, defaultdict
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from zoneinfo import ZoneInfo

from . import social_chat_browser_daily as daily
from .afizzy_table_context import TableContext, digest
from .guangdada_direct import sha, write
from .guangdada_headless_ui import WEEKLY_PRESET
from .shared.config import CONFIG_DIR, DATA_DIR, STATE_ROOT

WORKFLOW = 'afizzy-weekly-tool'
WEEKLY_ROOT = DATA_DIR / 'afizzy_weekly'
PROFILE_ROOT = DATA_DIR / 'afizzy_daily' / 'collector-state'
EXAMPLE = CONFIG_DIR / 'afizzy_weekly.example.json'
TZ = ZoneInfo('Asia/Shanghai')
BASELINE = 'baseline_no_previous_weekly_batch'
PRESET_WINDOW = 'preset_relative_30_days'
CURRENT_CONFIG = CONFIG_DIR / 'social_chat_browser_daily.json'
BATCH_ID = re.compile(r'\d{4}-\d\d-\d\d_\d{4}-\d\d-\d\d')


def load_settings(path):
    settings = daily.load(path)
    if (settings.get('workflow_id') != WORKFLOW or settings.get('version') != 1
            or settings.get('timezone') != TZ.key or settings.get('preset_key') != WEEKLY_PRESET['key']
            or settings.get('window_policy') not in ('previous_complete_calendar_week', PRESET_WINDOW)
            or settings.get('sort_mode', 'newest') not in ('newest', 'estimate-full')
            or settings.get('report_channels') not in ([], ['feishu'], ['wecom'], ['feishu', 'wecom'])):
        raise ValueError('周采集配置身份、窗口或消息渠道不合法')
    if settings['window_policy'] == PRESET_WINDOW and settings.get('sort_mode') != 'estimate-full':
        raise ValueError('按原周预设采集须使用展示估值并扫描到末页')
    times = [time.fromisoformat(settings['scheduled_time']),
             *(time.fromisoformat(value) for value in settings.get('check_times', []))]
    if any(slot.tzinfo for slot in times) or times != sorted(set(times)):
        raise ValueError('周一主触发和检查时刻须使用严格递增的北京时间')
    return settings


def window(scheduled_date, settings):
    day = date.fromisoformat(scheduled_date)
    if day.weekday() != 0 or day.isoformat() != scheduled_date:
        raise ValueError('须提供原定周一的执行日期')
    when = time.fromisoformat(settings['scheduled_time'])
    if when.tzinfo is not None:
        raise ValueError('执行时刻必须使用北京时间')
    scheduled_at = datetime.combine(day, when, TZ).isoformat()
    if settings.get('window_policy') == PRESET_WINDOW:
        return {'batch_id': scheduled_date + '_' + scheduled_date, 'days': [], 'scheduled_at': scheduled_at,
                'collection_label': scheduled_date, 'window_policy': PRESET_WINDOW}
    start = day - timedelta(days=7)
    days = [(start + timedelta(days=offset)).isoformat() for offset in range(7)]
    return {'batch_id': days[0] + '_' + days[-1], 'days': days,
            'scheduled_at': scheduled_at,
            'iso_year': start.isocalendar().year, 'iso_week': start.isocalendar().week}


def current_policy():
    from . import social_chat_content_policy as content
    from .social_chat_content_policy import safety_policy_for
    from .social_chat_plugin_review_plan import POLICY
    from .social_chat_product_identity import load_default_mapping
    from .social_chat_template_history import DELIVERED_CROSS_VERSION, policy_for
    cfg = daily.load(CURRENT_CONFIG)
    plugin = cfg['plugin_handoff']
    if (cfg['ranking']['mode'] != 'all' or plugin['processing_policy_version'] != POLICY['version']
            or plugin['previous_day_template_dedupe'] != policy_for(DELIVERED_CROSS_VERSION)
            or cfg.get('content_safety_policy') != safety_policy_for('usage-risk-label-v2')):
        raise ValueError('日流程规则版本变化，需核对周流程兼容性')
    groups = daily.load(daily.ROOT / cfg['daily_workflow']['completion_broadcast']['product_groups'])
    # The isolated weekly collector still uses its v2 style vocabulary without meme tags.
    review = plugin['content_review_policy']
    if review == content.policy_for(content.PLUGIN_FEEDBACK):
        review = content.policy_for(content.MALE_DISPLAY)
    return {'ranking': cfg['ranking'], 'clip': POLICY, 'content': review,
            'content_safety': cfg['content_safety_policy'], 'style': cfg['style_tagging'],
            'orientation': plugin['media_orientation_policy'],
            'cover_identity': load_default_mapping(), 'report_products': groups,
            'history': 'previous_verified_weekly_originals', 'daily_policy_sha256': sha(CURRENT_CONFIG)}


def batch_path(root, batch_id):
    if not BATCH_ID.fullmatch(batch_id):
        raise ValueError('周批次 ID 不合法')
    root = Path(root).absolute()
    if root.resolve() != root:
        raise ValueError('周工作流目录不得指向其他数据目录')
    folder = root / 'batches' / batch_id
    if folder.resolve() != folder:
        raise ValueError('周批次目录不能转向其他运行路径')
    return folder


def read_batch(folder):
    ledger = daily.load(folder / 'ledger.json')
    scope = ledger['scope']
    if (scope.get('workflow_id') != WORKFLOW or scope.get('preset') != WEEKLY_PRESET
            or scope.get('batch_id') != folder.name or digest(scope) != ledger['scope_sha256']):
        raise ValueError('周批次身份或 scope 哈希变化')
    scope_path = folder / 'scope.json'
    if scope_path.exists() and daily.load(scope_path) != scope:
        raise ValueError('周批次 scope 文件变化')
    return ledger


def batch_dates(ledger):
    scope = ledger['scope']
    if scope.get('window_policy') == PRESET_WINDOW:
        return sorted(ledger.get('preset_collection', {}).get('counts_by_date', {}))
    return scope['days']


def verified_predecessor_copy(folder, prior, target, expected_sha256):
    """Bind a copied baseline to its original delivery and the new table."""
    from .afizzy_weekly_delivery import load_delivery, verify

    path = folder / 'official-table-copy' / 'final-verification.json'
    verify(path.resolve() == path and sha(path) == expected_sha256, '周表迁移核验回执变化')
    proof = daily.load(path)
    source = TableContext.weekly(prior['scope']['feishu'])
    synced = load_delivery(folder, prior)
    verify(proof['status'] == 'passed' and proof['base'] == source.app_token == target.app_token
           and proof['source_table'] == source.table_id and proof['table_id'] == target.table_id
           and proof['scope_sha256'] == prior['scope_sha256'] and synced['route'] == source.route,
           '周表迁移回执与原批次或新表不符')
    original = {row['key']: row for day in synced['days'] for row in
                daily.load(folder / 'days' / day['date'] / 'independent-readback.json')['files']}
    copied = defaultdict(list)
    for item in proof['verified_files']:
        verify(re.fullmatch(r'rec[A-Za-z0-9]+', item['record_id']), '新周表记录标识无效')
        copied[item['key']].append(item)
    verify(len(original) == len(copied) == proof['verified_records'] == synced['verified_records']
           and len(proof['verified_files']) == proof['verified_attachments'] and copied.keys() == original.keys(),
           '新周表迁移记录覆盖不全或存在重复')
    new_ids = {}
    for key, row in original.items():
        matches = copied[key]
        ids = {item['record_id'] for item in matches}
        before = Counter((item['name'], item['size'], item['local_source_sha256']) for item in row['attachments'])
        after = Counter((item['name'], item['bytes'], item['sha256']) for item in matches)
        verify(len(ids) == 1 and before == after, '新周表迁移原附件不一致')
        new_ids[row['id']], = ids
    verify(len(set(new_ids.values())) == len(original), '新周表记录 ID 重复')
    return new_ids


def predecessor(root, scope, *, checked_copy=None):
    choices = []
    for folder in sorted((Path(root) / 'batches').glob('*')):
        if not BATCH_ID.fullmatch(folder.name) or folder.name == scope['batch_id']:
            continue
        prior = read_batch(batch_path(root, folder.name))
        if (prior['actual_started'] and prior['scope']['scheduled_at'] < scope['scheduled_at']
                and prior['scope'].get('window_policy') == scope.get('window_policy')):
            choices.append(prior)
    if not choices:
        return {'status': BASELINE}
    prior = max(choices, key=lambda entry: entry['scope']['scheduled_at'])
    old_table = TableContext.weekly(prior['scope']['feishu'])
    new_table = TableContext.weekly(scope['feishu'])
    result = {'batch_id': prior['scope']['batch_id'], 'scope_sha256': prior['scope_sha256'],
              'status': prior['phase'], 'days': batch_dates(prior), 'verified_days': prior.get('verified_days', {}),
              'collection_verified': (prior['scope'].get('window_policy') != PRESET_WINDOW
                                      or bool(prior.get('preset_collection')))}
    if (old_table.route, old_table.schema_sha256) != (new_table.route, new_table.schema_sha256):
        if (old_table.route == new_table.route or not checked_copy
                or checked_copy.get('batch_id') != result['batch_id']
                or checked_copy.get('scope_sha256') != result['scope_sha256']
                or checked_copy.get('target_table_id') != new_table.table_id):
            raise ValueError('上一次实际周批次绑定了不同的周表身份')
        verified_predecessor_copy(batch_path(root, result['batch_id']), prior, new_table, checked_copy['receipt_sha256'])
        result['table_copy_sha256'] = checked_copy['receipt_sha256']
    return result


def plan(root, scheduled_date, settings):
    span = window(scheduled_date, settings)
    folder = batch_path(root, span['batch_id'])
    if (folder / 'ledger.json').is_file():
        entry = read_batch(folder)
        if entry['scope']['scheduled_at'] != span['scheduled_at']:
            raise ValueError('已有批次的原定执行时间不同')
        return entry['scope']
    scope = {**span, 'workflow_id': WORKFLOW, 'preset': dict(WEEKLY_PRESET), 'policy': current_policy(),
             'feishu': settings.get('feishu'), 'report_channels': settings['report_channels'],
             'report_destination_sha256': settings.get('report_destination_sha256', {}),
             'check_times': settings.get('check_times', []),
             'sort_mode': settings.get('sort_mode', 'newest'),
             'preset_filter_sha256': settings.get('preset_filter_sha256'),
             'clip_model_fingerprint': settings.get('clip_model_fingerprint')}
    if scope.get('window_policy') == PRESET_WINDOW:
        scope['allow_verified_gaps_for_review'] = True
        if settings.get('preset_filter_order_invariant') is True:
            scope['preset_filter_order_invariant'] = True
        for setting in ('retain_originals_only', 'batch_scoped_record_keys'):
            if settings.get(setting) is True:
                scope[setting] = True
    if settings.get('approved_baseline_batch') == span['batch_id'] and settings.get('first_execution_date') == scheduled_date:
        scope['previous'] = {'status': BASELINE}
    else:
        scope['previous'] = predecessor(root, scope, checked_copy=settings.get('verified_predecessor_copy'))
    return scope


@contextmanager
def batch_lock(folder, name='batch.lock'):
    folder.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (folder / name).open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ValueError('批次已有执行进程，保留原执行') from error
        yield


def publish(folder, ledger):
    write(folder / 'ledger.json', ledger)


def open_batch(root, settings, scheduled_date):
    scope = plan(root, scheduled_date, settings)
    folder = batch_path(root, scope['batch_id'])
    try:
        ledger = read_batch(folder)
    except FileNotFoundError:
        ledger = {'scope': scope, 'scope_sha256': digest(scope), 'actual_started': False,
                  'phase': 'SCHEDULED', 'collected_days': {}, 'verified_days': {}}
        publish(folder, ledger)
    if not (folder / 'scope.json').exists():
        write(folder / 'scope.json', scope)
    return ledger


def authorize(settings, scope):
    if settings.get('enabled') is not True or not settings.get('first_execution_date'):
        raise ValueError('周采集尚未启用')
    first = date.fromisoformat(settings['first_execution_date'])
    if first.weekday() != 0 or date.fromisoformat(scope['scheduled_at'][:10]) < first:
        raise ValueError('未授权补跑启用前的周批次')
    table = TableContext.weekly(scope['feishu'] or {})
    approvals = scope['report_destination_sha256']
    if set(approvals) != set(scope['report_channels']) or any(not re.fullmatch(r'[a-f0-9]{64}', v) for v in approvals.values()):
        raise ValueError('启用周采集前须固定已授权的报告目的地')
    if approvals != settings.get('report_destination_sha256', {}):
        raise ValueError('当前周报目标与冻结 scope 不一致')
    if any(settings.get(key) != scope.get(key) for key in ('feishu', 'preset_filter_sha256', 'clip_model_fingerprint', 'report_channels')):
        raise ValueError('当前目的地、预设授权或报告渠道与冻结 scope 不一致')
    if bool(settings.get('preset_filter_order_invariant')) != bool(scope.get('preset_filter_order_invariant')):
        raise ValueError('恢复筛选顺序规则与冻结 scope 不一致')
    if (scope.get('window_policy', 'previous_complete_calendar_week') != settings['window_policy']
            or scope.get('sort_mode', 'newest') != settings.get('sort_mode', 'newest')):
        raise ValueError('恢复排序与冻结 scope 不一致')
    if not re.fullmatch(r'[a-f0-9]{64}', scope.get('preset_filter_sha256') or ''):
        raise ValueError('还未核准广大大预设筛选指纹')
    if not re.fullmatch(r'[a-f0-9]{64}', scope.get('clip_model_fingerprint') or ''):
        raise ValueError('须固定当前生产 CLIP 模型指纹')
    baseline = settings.get('approved_baseline_batch') == scope['batch_id']
    if (scope['previous']['status'] == BASELINE) != baseline:
        raise ValueError('首批基线授权与冻结 scope 不一致')
    for setting in ('retain_originals_only', 'batch_scoped_record_keys'):
        if bool(settings.get(setting)) != bool(scope.get(setting)):
            raise ValueError('原件封账或唯一键格式与冻结 scope 不一致')
    return table


def collector_paths(root, target, *, sample_limit=None, use_preset_dates=False):
    suffix = f'{target}_{WEEKLY_PRESET["key"]}' + (f'_sample{sample_limit}' if sample_limit else '')
    if use_preset_dates:
        suffix += '_preset_dates'
    return (root / 'collector-state' / 'runs' / suffix / 'weekly_tool.json',
            root / 'raw' / suffix)


def collect_week(root, folder, ledger, *, collector=subprocess.run, profile_root=PROFILE_ROOT):
    scope = ledger['scope']
    root = Path(root).absolute()
    if any((root / name).resolve() != root / name for name in ('collector-state', 'raw')):
        raise ValueError('周采集断点和原包路径必须与日流程隔离')
    if not profile_root.is_dir() or not (profile_root / 'profile').is_dir():
        raise ValueError('缺少现行日采集的共享浏览器目录')
    previously_started = ledger['actual_started']
    ledger.update(actual_started=True, phase='CRAWLING')
    publish(folder, ledger)
    keep_dates = scope.get('window_policy') == PRESET_WINDOW
    targets = [scope['collection_label']] if keep_dates else scope['days']
    for target in targets:
        state, output = collector_paths(root, target, use_preset_dates=keep_dates)
        if keep_dates:
            from .afizzy_weekly_review import collected_day
            previous = ledger.get('preset_collection')
            if previous:
                if collected_day(root, target, scope) != previous:
                    raise ValueError('预设日期原包封账证据变化')
                continue
        if target in ledger['collected_days']:
            from .afizzy_weekly_review import collected_day
            evidence = collected_day(root, target, scope)
            if evidence != ledger['collected_days'][target]:
                raise ValueError('已封账采集证据变化')
            continue
        summary_path = output / 'summary.json'
        summary = daily.load(summary_path) if summary_path.exists() else {}
        allow_gaps = keep_dates and scope.get('allow_verified_gaps_for_review') is True
        if not (summary.get('full_day_complete') is True or allow_gaps and summary.get('collection_complete') is True):
            command = ('retry-failed' if summary.get('collection_complete') and summary.get('media_failed')
                       else 'resume' if state.is_file() else 'run')
            result = collector([sys.executable, '-m', 'ua_workflows.guangdada_direct', command,
                                '--only', 'weekly_tool', '--date', target,
                                '--state-dir', str(root / 'collector-state'), '--output', str(root / 'raw'),
                                '--profile-root', str(profile_root),
                                '--approved-preset-sha256', scope['preset_filter_sha256'],
                                '--weekly-sort-mode', scope.get('sort_mode', 'newest'),
                                *(['--weekly-use-preset-dates'] if keep_dates else []),
                                *(['--weekly-filter-order-invariant'] if scope.get('preset_filter_order_invariant') else []),
                                *(['--weekly-retain-originals-only'] if scope.get('retain_originals_only') else [])],
                               cwd=daily.ROOT)
            summary = daily.load(summary_path) if summary_path.exists() else {}
            sealed_with_gaps = (result.returncode == 2 and allow_gaps and summary.get('collection_complete') is True)
            if result.returncode and not sealed_with_gaps:
                ledger['phase'] = 'WAIT_RESOURCE' if result.returncode == 3 else 'MANUAL_REVIEW'
                if result.returncode == 3 and not (previously_started or ledger['collected_days']):
                    ledger['actual_started'] = False
                publish(folder, ledger)
                return ledger
        from .afizzy_weekly_review import collected_day
        evidence = collected_day(root, target, scope)
        if keep_dates:
            ledger['preset_collection'] = evidence
        else:
            ledger['collected_days'][target] = evidence
        publish(folder, ledger)
    ledger['phase'] = 'WEEKLY_REVIEW_PENDING'
    publish(folder, ledger)
    return ledger


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['doctor', 'plan', 'run', 'resume', 'status', 'media-index', 'embed', 'pre-review', 'selection', 'sync', 'verify-attachments', 'report'])
    parser.add_argument('--config', type=Path, default=EXAMPLE)
    date_args = parser.add_mutually_exclusive_group()
    date_args.add_argument('--scheduled-date')
    date_args.add_argument('--batch-id')
    parser.add_argument('--embedding-cache', type=Path)
    args = parser.parse_args(argv)
    settings = load_settings(args.config)
    if args.action == 'doctor':
        result = {'workflow': WORKFLOW, 'enabled': settings['enabled'], 'state_root': str(STATE_ROOT),
                  'interpreter': sys.executable, 'collector_module': str(daily.ROOT / 'ua_workflows/guangdada_direct.py'),
                  'shared_profile_directory': str(PROFILE_ROOT), 'shared_profile_present': (PROFILE_ROOT / 'profile').is_dir(),
                  'weekly_root': str(WEEKLY_ROOT), 'approved_table': bool(settings.get('feishu')),
                  'approved_preset': bool(settings.get('preset_filter_sha256')),
                  'business_requests_sent': False}
    elif args.action == 'plan' and args.scheduled_date:
        result = plan(WEEKLY_ROOT, args.scheduled_date, settings)
    else:
        scheduled = args.scheduled_date
        if args.batch_id:
            folder = batch_path(WEEKLY_ROOT, args.batch_id)
            if (folder / 'ledger.json').exists():
                scheduled = read_batch(folder)['scope']['scheduled_at'][:10]
            elif args.action == 'run':
                scheduled = (args.batch_id[:10] if settings['window_policy'] == PRESET_WINDOW else
                             (date.fromisoformat(args.batch_id[11:]) + timedelta(days=1)).isoformat())
        if not scheduled:
            parser.error('需要原定执行日期或已有周批次 ID')
        scope = plan(WEEKLY_ROOT, scheduled, settings)
        folder = batch_path(WEEKLY_ROOT, scope['batch_id'])
        if args.batch_id and args.batch_id != folder.name:
            parser.error('批次 ID 与冻结窗口不同')
        if args.action == 'status':
            result = read_batch(folder)
        else:
            table = authorize(settings, scope)
            if not (folder / 'ledger.json').exists() and args.action != 'run':
                parser.error('仅 run 可创建新批次')
            now = datetime.now(TZ)
            if not (folder / 'ledger.json').exists() and (
                    scheduled != now.date().isoformat() or now < datetime.fromisoformat(scope['scheduled_at'])):
                parser.error('只允许在原定当日触发时刻之后自动创建批次')
            with batch_lock(WEEKLY_ROOT, 'workflow.lock'), batch_lock(folder):
                ledger = open_batch(WEEKLY_ROOT, settings, scheduled)
                authorize(settings, ledger['scope'])
                if args.action in ('run', 'resume'):
                    phase = ledger['phase']
                    if phase in ('SCHEDULED', 'WAIT_RESOURCE', 'CRAWLING', 'MANUAL_REVIEW'):
                        result = collect_week(WEEKLY_ROOT, folder, ledger)
                    elif phase in ('SYNC_PENDING', 'VERIFY_PENDING', 'REPORT_PENDING'):
                        from . import afizzy_weekly_delivery as delivery
                        result = (delivery.report(folder, ledger, table, settings) if phase == 'REPORT_PENDING'
                                  else delivery.sync(folder, ledger, table))
                    else:
                        result = ledger
                elif args.action == 'embed':
                    if not args.embedding_cache or not (folder / 'weekly-media-index.json').is_file():
                        parser.error('embed 需要周原件索引及 CLIP 缓存路径')
                    worker = Path(settings['clip_python'])
                    if not worker.is_absolute() or not worker.is_file() or not os.access(worker, os.X_OK):
                        raise ValueError('已验收的 CLIP 独立解释器不可用')
                    command = [str(worker), str(daily.ROOT / 'acceptance/embed.py'), scope['batch_id'],
                               '--fingerprint', scope['clip_model_fingerprint'],
                               '--embedding-cache', str(args.embedding_cache.absolute())]
                    env = {**os.environ, 'PYTHONPATH': str(daily.ROOT),
                           'HF_HUB_OFFLINE': '1', 'TRANSFORMERS_OFFLINE': '1'}
                    if subprocess.run(command, cwd=daily.ROOT, env=env).returncode:
                        raise ValueError('CLIP 向量生成失败，保留已核验缓存')
                    result = {'embedding_cache': str(args.embedding_cache.absolute()), 'status': 'complete'}
                elif args.action in ('media-index', 'pre-review', 'selection'):
                    from . import afizzy_weekly_review as review
                    if args.action == 'media-index':
                        result = review.prepare_media_index(WEEKLY_ROOT, folder, ledger)
                    elif args.action == 'pre-review':
                        if not args.embedding_cache:
                            parser.error('pre-review 需要绑定 CLIP 缓存路径')
                        result = review.prepare(WEEKLY_ROOT, folder, ledger, args.embedding_cache)
                    else:
                        result = review.finalize(folder, ledger)
                else:
                    from . import afizzy_weekly_delivery as delivery
                    if args.action == 'sync':
                        result = delivery.sync(folder, ledger, table)
                    elif args.action == 'verify-attachments':
                        result = delivery.verify_remote_attachments(folder, ledger, table)
                    else:
                        result = delivery.report(folder, ledger, table, settings)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (KeyError, OSError, ValueError) as error:
        print('周流程未继续：' + str(error), file=sys.stderr)
        raise SystemExit(2)
