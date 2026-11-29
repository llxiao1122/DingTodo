from datetime import datetime, timezone, timedelta
from pathlib import Path
import shlex

from deploy.release_command import UNITS
from event_worker import within_execution_window
from listener_engine import safe_log


ROOT = Path(__file__).resolve().parents[1]
SERVICE_PATH = ROOT / 'deploy' / 'dws-history-shadow-listener.service.example'
TIMER_PATH = ROOT / 'deploy' / 'dws-history-shadow-listener.timer.example'
CHINA_TZ = timezone(timedelta(hours=8))


def _unit_properties(path):
    properties = {}
    section = None
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        if line.startswith('[') and line.endswith(']'):
            section = line[1:-1]
            continue
        key, separator, value = line.partition('=')
        if separator:
            properties[(section, key)] = value
    return properties


def test_shadow_service_uses_release_placeholder_and_isolated_private_state():
    properties = _unit_properties(SERVICE_PATH)
    command = shlex.split(properties[('Service', 'ExecStart')])

    assert command == [
        '/usr/bin/python3',
        '@RELEASE_CODE_DIR@/listener_engine.py',
        '--state-dir',
        '$STATE_DIRECTORY',
        '--mode',
        'shadow',
    ]
    assert properties[('Service', 'StateDirectory')] == 'dingtodo-dws-history-shadow'
    assert properties[('Service', 'StateDirectory')] != 'dingtalk-listener-state'
    assert properties[('Service', 'StateDirectoryMode')] == '0700'
    assert properties[('Service', 'User')] == 'root'
    assert properties[('Service', 'Environment')] == 'DWS_PARITY_STATE_DIR='
    assert '/root/.hermes/dingtalk-listener-state' not in properties[('Service', 'ExecStart')]
    assert '@RELEASE_CODE_DIR@' in properties[('Service', 'WorkingDirectory')]


def test_shadow_service_has_no_write_or_model_flags_and_logs_only_safe_status():
    properties = _unit_properties(SERVICE_PATH)
    command = properties[('Service', 'ExecStart')]
    forbidden = (
        '--write-ledger',
        '--allow-external-writes',
        '--enable-todo-events',
        '--llm-jev',
        '--jev-v2-policy',
        '--semantic-fallback',
        '--title-fields',
        '--date-role-fallback',
        '--supervised-rollout',
    )

    assert all(flag not in command for flag in forbidden)
    assert properties[('Service', 'Restart')] == 'no'
    assert properties[('Service', 'RuntimeMaxSec')] == '7h'
    assert properties[('Service', 'TimeoutStopSec')] == '90s'
    assert properties[('Service', 'KillMode')] == 'mixed'
    assert properties[('Service', 'SendSIGKILL')] == 'yes'
    assert properties[('Service', 'StandardOutput')] == 'journal'
    assert properties[('Service', 'StandardError')] == 'null'
    assert '[Install]' not in SERVICE_PATH.read_text()


def test_listener_status_logs_drop_message_identity_and_credential_fields(capsys):
    safe_log({
        'status': 'listener_ready',
        'configured_groups': 1,
        'message': 'synthetic private source text',
        'conversation_id': 'synthetic-conversation',
        'access_token': 'synthetic-token',
    })

    output = capsys.readouterr().out

    assert output == '{"configured_groups": 1, "status": "listener_ready"}\n'
    assert 'synthetic' not in output


def test_shadow_timer_can_be_explicitly_enabled_without_missed_run():
    properties = _unit_properties(TIMER_PATH)

    assert properties[('Timer', 'OnCalendar')] == '*-*-* 09:30:00 Asia/Shanghai'
    assert properties[('Timer', 'AccuracySec')] == '1s'
    assert properties[('Timer', 'RandomizedDelaySec')] == '0'
    assert properties[('Timer', 'Persistent')] == 'no'
    assert properties[('Timer', 'Unit')] == 'dws-history-shadow-listener.service'
    assert properties[('Install', 'WantedBy')] == 'timers.target'
    assert '[Install]' not in SERVICE_PATH.read_text()
    assert 'WantedBy=' not in SERVICE_PATH.read_text()
    assert 'dws-history-shadow-listener' not in UNITS


def test_shadow_listener_matches_china_history_execution_window():
    boundaries = (
        ('2026-11-07T09:29:59+08:00', False),
        ('2026-11-07T09:30:00+08:00', True),
        ('2026-11-07T16:29:59+08:00', True),
        ('2026-11-07T16:30:00+08:00', False),
    )

    for value, expected in boundaries:
        moment = datetime.fromisoformat(value).astimezone(CHINA_TZ)
        assert within_execution_window(moment) is expected
