import os
import subprocess
from unittest.mock import patch

import pytest

from deploy.switch_transaction import STREAM_SERVICES, TIMERS
from deploy.systemd_platform import (
    SYSTEMD_TIMER_STOP_COMMAND_TIMEOUT_SECONDS,
    SystemdPlatform,
    _systemd_timeout_seconds,
    work_lock,
)


def test_atomic_override_restore_and_unit_allowlist(tmp_path):
    path = tmp_path / 'override.conf'
    platform = SystemdPlatform({str(path)})
    assert platform.read_override(str(path)) is None
    platform.write_override(str(path), '[Service]\n')
    assert platform.read_override(str(path)) == '[Service]\n'
    platform.restore_override(str(path), None)
    assert not path.exists()
    with pytest.raises(ValueError):
        platform.stop('unrelated.service')
    with patch('deploy.systemd_platform.subprocess.run', return_value=subprocess.CompletedProcess([], 0, 'failed\n', '')):
        with pytest.raises(RuntimeError, match='unit_state_uncertain'):
            platform.is_active('cifra-review-inbox.service')


def test_work_lock_is_exclusive(tmp_path):
    path = tmp_path / 'work.lock'
    path.touch()
    path.chmod(0o600)
    with work_lock(path):
        with pytest.raises(BlockingIOError):
            with work_lock(path):
                pass


def test_work_lock_rejects_missing_symlink_and_unsafe_mode_without_creating_lock(tmp_path):
    missing = tmp_path / 'missing.lock'
    with pytest.raises(FileNotFoundError):
        with work_lock(missing):
            pass
    assert not missing.exists()

    target = tmp_path / 'target.lock'
    target.touch()
    target.chmod(0o600)
    link = tmp_path / 'linked.lock'
    link.symlink_to(target)
    with pytest.raises(RuntimeError, match='resident_work_lock_permissions_unsafe'):
        with work_lock(link):
            pass

    unsafe = tmp_path / 'unsafe.lock'
    unsafe.touch()
    unsafe.chmod(0o640)
    with pytest.raises(RuntimeError, match='resident_work_lock_permissions_unsafe'):
        with work_lock(unsafe):
            pass


def test_resident_work_lock_path_uses_live_state_dir_and_requires_existing_private_lock(tmp_path):
    proc_root = tmp_path / 'proc'
    process_dir = proc_root / '501'
    process_dir.mkdir(parents=True)
    state_dir = tmp_path / 'private-state'
    state_dir.mkdir(mode=0o700)
    state_dir.chmod(0o700)
    lock_path = state_dir / 'work.lock'
    lock_path.touch(mode=0o600)
    lock_path.chmod(0o600)
    argv = [
        '/usr/bin/python3',
        '/opt/dingtodo/polling_resident.py',
        '--state-dir',
        str(state_dir),
    ]
    (process_dir / 'cmdline').write_bytes(b'\0'.join(os.fsencode(value) for value in argv) + b'\0')
    platform = SystemdPlatform(set(), proc_root=proc_root)
    snapshot = {
        'ActiveState': 'active',
        'SubState': 'running',
        'Result': 'success',
        'MainPID': '501',
        'InvocationID': 'a' * 32,
    }
    platform._resident_health_snapshot = lambda: snapshot

    assert platform.resolve_resident_work_lock() == (lock_path, (501, 'a' * 32))


def test_resident_work_lock_path_does_not_create_missing_lock(tmp_path):
    proc_root = tmp_path / 'proc'
    process_dir = proc_root / '502'
    process_dir.mkdir(parents=True)
    state_dir = tmp_path / 'private-state'
    state_dir.mkdir(mode=0o700)
    state_dir.chmod(0o700)
    (process_dir / 'cmdline').write_bytes(
        b'\0'.join(os.fsencode(value) for value in [
            '/usr/bin/python3', '/opt/dingtodo/polling_resident.py',
            '--state-dir=' + str(state_dir),
        ]) + b'\0'
    )
    platform = SystemdPlatform(set(), proc_root=proc_root)
    platform._resident_health_snapshot = lambda: {
        'ActiveState': 'active',
        'SubState': 'running',
        'Result': 'success',
        'MainPID': '502',
        'InvocationID': 'b' * 32,
    }

    with pytest.raises(RuntimeError, match='resident_work_lock_missing'):
        platform.resident_work_lock_path()

    assert not (state_dir / 'work.lock').exists()


def test_resident_work_lock_resolution_rejects_mainpid_or_invocation_change(tmp_path):
    proc_root = tmp_path / 'proc'
    process_dir = proc_root / '503'
    process_dir.mkdir(parents=True)
    state_dir = tmp_path / 'private-state'
    state_dir.mkdir(mode=0o700)
    state_dir.chmod(0o700)
    lock_path = state_dir / 'work.lock'
    lock_path.touch(mode=0o600)
    lock_path.chmod(0o600)
    argv = ['/usr/bin/python3', '/opt/dingtodo/polling_resident.py',
            '--state-dir', str(state_dir)]
    (process_dir / 'cmdline').write_bytes(b'\0'.join(os.fsencode(value) for value in argv) + b'\0')
    snapshots = iter([
        {'ActiveState': 'active', 'SubState': 'running', 'Result': 'success',
         'MainPID': '503', 'InvocationID': 'c' * 32},
        {'ActiveState': 'active', 'SubState': 'running', 'Result': 'success',
         'MainPID': '503', 'InvocationID': 'd' * 32},
    ])
    platform = SystemdPlatform(set(), proc_root=proc_root)
    platform._resident_health_snapshot = lambda: next(snapshots)

    with pytest.raises(RuntimeError, match='resident_work_lock_process_changed'):
        platform.resolve_resident_work_lock()


@pytest.mark.parametrize('argv', [
    ['/usr/bin/python3', '/opt/dingtodo/polling_resident.py'],
    ['/usr/bin/python3', '/opt/dingtodo/polling_resident.py', '--state-dir'],
    ['/usr/bin/python3', '/opt/dingtodo/polling_resident.py', '--state-dir', 'relative'],
    ['/usr/bin/python3', '/opt/dingtodo/polling_resident.py', '--state-dir', '/first',
     '--state-dir=/second'],
])
def test_resident_work_lock_path_fails_closed_for_ambiguous_or_invalid_state_dir(tmp_path, argv):
    proc_root = tmp_path / 'proc'
    process_dir = proc_root / '501'
    process_dir.mkdir(parents=True)
    (process_dir / 'cmdline').write_bytes(b'\0'.join(os.fsencode(value) for value in argv) + b'\0')
    platform = SystemdPlatform(set(), proc_root=proc_root)
    platform._resident_health_snapshot = lambda: {
        'ActiveState': 'active',
        'SubState': 'running',
        'Result': 'success',
        'MainPID': '501',
        'InvocationID': 'a' * 32,
    }

    with pytest.raises(RuntimeError, match='resident_work_lock_(state_dir|missing)'):
        platform.resident_work_lock_path()


def test_resident_health_rejects_restart_during_stability_window():
    outputs = [
        'ActiveState=active\nSubState=running\nResult=success\nMainPID=101\n'
        'InvocationID=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n',
        'ActiveState=active\nSubState=running\nResult=success\nMainPID=101\n'
        'InvocationID=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n',
        'ActiveState=active\nSubState=running\nResult=success\nMainPID=102\n'
        'InvocationID=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n',
    ]
    platform = SystemdPlatform(set())
    platform._command = lambda *args: subprocess.CompletedProcess(args, 0, outputs.pop(0), '')

    class Clock:
        now = 0.0

    clock = Clock()
    platform._monotonic = lambda: clock.now
    platform._sleep = lambda seconds: setattr(clock, 'now', clock.now + seconds)

    with pytest.raises(RuntimeError, match='resident_health_unstable'):
        platform.wait_for_resident_health(stability_seconds=2, poll_interval_seconds=1)
    assert clock.now == 2
    assert outputs == []


def test_stream_unit_is_allowlisted_and_health_requires_stable_running_process():
    unit = STREAM_SERVICES[0]
    platform = SystemdPlatform(set())
    commands = []

    def command(*args, **kwargs):
        commands.append((args, kwargs))
        if args[0] == 'show' and '--property=ActiveState' in args:
            return subprocess.CompletedProcess(args, 0, 'active\n', '')
        if args[0] == 'show' and '--property=TimeoutStopUSec' in args:
            return subprocess.CompletedProcess(args, 0, '3min\n', '')
        return subprocess.CompletedProcess(args, 0, '', '')

    platform._command = command
    assert platform.is_active(unit)
    platform.stop(unit)
    platform.start(unit)
    assert commands == [
        (('show', unit, '--property=ActiveState', '--value'), {}),
        (('show', unit, '--property=TimeoutStopUSec', '--value'), {}),
        (('stop', unit), {'timeout': 240.0}),
        (('start', unit), {}),
    ]

    health = {
        'ActiveState': 'active',
        'SubState': 'running',
        'Result': 'success',
        'MainPID': '2024',
        'InvocationID': 'c' * 32,
    }
    snapshots = []
    platform._service_health_snapshot = lambda selected: snapshots.append(selected) or health

    class Clock:
        now = 0.0

    clock = Clock()
    platform._monotonic = lambda: clock.now
    platform._sleep = lambda seconds: setattr(clock, 'now', clock.now + seconds)
    platform.wait_for_stream_health(unit, stability_seconds=1, poll_interval_seconds=1)
    assert snapshots == [unit, unit]
    assert clock.now == 1

    with pytest.raises(ValueError, match='unit_not_allowed'):
        platform.start('unrelated.service')


@pytest.mark.parametrize('unit', TIMERS)
def test_timer_stop_uses_bounded_cli_timeout_when_stop_property_is_empty(unit):
    platform = SystemdPlatform(set())
    commands = []

    def command(*args, **kwargs):
        commands.append((args, kwargs))
        return subprocess.CompletedProcess(args, 0, '', '')

    platform._command = command
    platform.stop(unit)

    assert commands == [
        (('show', unit, '--property=TimeoutStopUSec', '--value'), {}),
        (('stop', unit), {'timeout': SYSTEMD_TIMER_STOP_COMMAND_TIMEOUT_SECONDS}),
    ]


@pytest.mark.parametrize('unit', [
    'hermes-dingtalk-history-resident.service',
    'cifra-review-stream.service',
])
@pytest.mark.parametrize('timeout_value', ['', 'infinity', '0', '3601s'])
def test_service_stop_rejects_missing_unbounded_or_invalid_timeout(unit, timeout_value):
    platform = SystemdPlatform(set())
    commands = []

    def command(*args, **kwargs):
        commands.append((args, kwargs))
        return subprocess.CompletedProcess(args, 0, timeout_value + '\n', '')

    platform._command = command

    with pytest.raises(ValueError, match='unit_stop_timeout_invalid'):
        platform.stop(unit)

    assert commands == [(('show', unit, '--property=TimeoutStopUSec', '--value'), {})]


@pytest.mark.parametrize('timeout_value', ['infinity', '0', '3601s', 'invalid'])
def test_timer_stop_does_not_fallback_for_nonempty_invalid_timeout(timeout_value):
    unit = TIMERS[0]
    platform = SystemdPlatform(set())
    commands = []

    def command(*args, **kwargs):
        commands.append((args, kwargs))
        return subprocess.CompletedProcess(args, 0, timeout_value + '\n', '')

    platform._command = command

    with pytest.raises(ValueError, match='unit_stop_timeout_invalid'):
        platform.stop(unit)

    assert commands == [(('show', unit, '--property=TimeoutStopUSec', '--value'), {})]


def test_systemd_timeout_parser_accepts_normalized_compound_values_and_rejects_unbounded():
    assert _systemd_timeout_seconds('1min 30s') == 90
    assert _systemd_timeout_seconds('180s') == 180
    for invalid in ('', 'infinity', '0', 'n/a', '3601s'):
        with pytest.raises(ValueError, match='unit_stop_timeout_invalid'):
            _systemd_timeout_seconds(invalid)
