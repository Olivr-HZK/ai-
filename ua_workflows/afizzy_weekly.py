"""Plan and resume an isolated Afizzy weekly collection."""
import argparse
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta
import fcntl
import json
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
    return {'ranking': cfg['ranking'], 'clip': POLICY, 'content': plugin['content_review_policy'],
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


def predecessor(root, scope):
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
    if prior['scope']['feishu'] != scope['feishu']:
        raise ValueError('上一次实际周批次绑定了不同的周表身份')
    coverage = prior.get('verified_days', {})
    return {'batch_id': prior['scope']['batch_id'], 'scope_sha256': prior['scope_sha256'],
            'status': prior['phase'], 'days': batch_dates(prior), 'verified_days': coverage,
            'collection_verified': (prior['scope'].get('window_policy') != PRESET_WINDOW
                                    or bool(prior.get('preset_collection')))}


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
    scope['previous'] = predecessor(root, scope)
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
    if any(settings.get(key) != scope.get(key) for key in ('feishu', 'preset_filter_sha256', 'clip_model_fingerprint', 'report_channels')):
        raise ValueError('当前目的地、预设授权或报告渠道与冻结 scope 不一致')
    if (scope.get('window_policy', 'previous_complete_calendar_week') != settings['window_policy']
            or scope.get('sort_mode', 'newest') != settings.get('sort_mode', 'newest')):
        raise ValueError('恢复排序与冻结 scope 不一致')
    if not re.fullmatch(r'[a-f0-9]{64}', scope.get('preset_filter_sha256') or ''):
        raise ValueError('还未核准广大大预设筛选指纹')
    if not re.fullmatch(r'[a-f0-9]{64}', scope.get('clip_model_fingerprint') or ''):
        raise ValueError('须固定当前生产 CLIP 模型指纹')
    if scope['previous']['status'] == BASELINE and settings.get('approved_baseline_batch') != scope['batch_id']:
        raise ValueError('首批基线尚未确认')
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
        summary = daily.load(output / 'summary.json') if (output / 'summary.json').exists() else {}
        if summary.get('full_day_complete') is not True:
            command = ('retry-failed' if summary.get('collection_complete') and summary.get('media_failed')
                       else 'resume' if state.is_file() else 'run')
            result = collector([sys.executable, '-m', 'ua_workflows.guangdada_direct', command,
                                '--only', 'weekly_tool', '--date', target,
                                '--state-dir', str(root / 'collector-state'), '--output', str(root / 'raw'),
                                '--profile-root', str(profile_root),
                                '--approved-preset-sha256', scope['preset_filter_sha256'],
                                '--weekly-sort-mode', scope.get('sort_mode', 'newest'),
                                *(['--weekly-use-preset-dates', '--weekly-headless-shell'] if keep_dates else [])],
                               cwd=daily.ROOT)
            if result.returncode:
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
    parser.add_argument('action', choices=['doctor', 'plan', 'run', 'resume', 'status', 'media-index', 'pre-review', 'selection', 'sync', 'report'])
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
                    result = (delivery.sync(folder, ledger, table) if args.action == 'sync'
                              else delivery.report(folder, ledger, table, settings))
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (KeyError, OSError, ValueError) as error:
        print('周流程未继续：' + str(error), file=sys.stderr)
        raise SystemExit(2)
