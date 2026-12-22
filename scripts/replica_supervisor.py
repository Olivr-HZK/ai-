"""User-session supervisor with separate code and persistent state roots.

Uses the existing dedicated login bridge and original checkpoints. It never
retries failed rows or creates a new business request itself.
"""
from pathlib import Path
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ua_workflows.shared.config import PROJECT_ROOT, DATA_DIR
from ua_workflows.replica_auth_bridge import SOCKET, bridge_status, rpc, start_login
from ua_workflows.replica_studio_api import save_private


def main(role):
    if role not in ('bridge', 'watcher', 'weekly-watcher', 'afmuse-watcher', 'weekly-afmuse-watcher'):
        raise ValueError('Unknown service role')
    dep = DATA_DIR / 'deployment'
    run = DATA_DIR / 'replica-main-table-worker'
    setting = dep / 'replica-main-table.json'
    if role == 'weekly-watcher':
        run = DATA_DIR / 'replica-weekly-table-worker'
        setting = dep / 'replica-weekly-table.json'
        from ua_workflows.replica_main_table import WEEKLY_TABLE, config, weekly_context
        weekly = config(setting)
        if (weekly.get('watcher_enabled') is not True
                or (not weekly_context(weekly) and weekly['table_id'] != WEEKLY_TABLE)):
            raise ValueError('Weekly watcher requires independent approved settings')
        shared = json.loads((dep / 'replica-main-table.json').read_text())
        if weekly['expected_account'] != shared.get('expected_account'):
            raise ValueError('Weekly watcher must use the existing authorized bridge account')
    if role in ('afmuse-watcher', 'weekly-afmuse-watcher'):
        from ua_workflows.replica_main_table import TABLE, WEEKLY_TABLE, config
        purpose = 'weekly' if role == 'weekly-afmuse-watcher' else 'main'
        run = DATA_DIR / f'replica-{purpose}-table-afmuse-worker'
        setting = dep / f'replica-{purpose}-table-afmuse.json'
        afmuse = config(setting)
        shared = json.loads((dep / f'replica-{purpose}-table.json').read_text())
        if (afmuse.get('watcher_enabled') is not True or not afmuse.get('afmuse_fields')
                or afmuse.get('table_id') != (WEEKLY_TABLE if purpose == 'weekly' else TABLE)
                or afmuse.get('expected_account') != shared.get('expected_account')):
            raise ValueError('Afmuse requires the original product watcher account and a dedicated field mapping')
    expected = json.loads(setting.read_text()).get('expected_account')
    if not expected:
        raise ValueError('An explicit expected account is required')
    status_file = dep / (role + '-supervisor.json')
    login_attempted = False
    while True:
        try:
            if role != 'bridge':
                if not (run / 'pause-requested').exists():
                    save_private(status_file, {'phase': 'watching', 'pid': os.getpid(), 'at': time.time()})
                    result = subprocess.run([sys.executable, '-u', '-m', 'ua_workflows.replica_main_table', 'watch',
                                             '--config', str(setting), '--run-dir', str(run), '--poll-interval', '15'],
                                            cwd=PROJECT_ROOT)
                    save_private(status_file, {'phase': 'watcher_exited', 'exit_code': result.returncode,
                                              'pid': os.getpid(), 'at': time.time()})
                    time.sleep(60)
                    continue
                phase = 'paused'
            else:
                status = bridge_status()
                if status is None and not SOCKET.exists():
                    save_private(status_file, {'phase': 'starting_owned_bridge', 'pid': os.getpid(), 'at': time.time()})
                    login_attempted = True  # A newly opened bridge already begins normal login.
                    status = start_login(timeout=60)
                if status is None:
                    phase = 'bridge_unreachable'
                elif status.get('authenticated'):
                    phase = 'authenticated' if status.get('account_id') == expected else 'account_mismatch'
                    login_attempted = False
                else:
                    phase = 'waiting_for_normal_login'
                    if not login_attempted:
                        # Leave the login page alone while SSO or a person completes it.
                        login_attempted = True
                        rpc({'action': 'begin_login'}, timeout=60)
            save_private(status_file, {'phase': phase, 'pid': os.getpid(), 'at': time.time()})
        except Exception as error:
            save_private(status_file, {'phase': 'waiting_after_error', 'error': getattr(error, 'code', type(error).__name__),
                                      'pid': os.getpid(), 'at': time.time()})
        time.sleep(30)


if __name__ == '__main__':
    main(sys.argv[1])
