from __future__ import annotations

import json
import os
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

import pytest

import deploy.shadow_listener_transaction as shadow
from deploy.release_command import DEFAULT_UNITS
from deploy.systemd_platform import work_lock


METADATA = {
    'commit': 'a' * 40,
    'code_manifest_sha256': 'b' * 64,
    'runtime_manifest_sha256': 'c' * 64,
}


class FakeSystemd:
    def __init__(self, systemd_root: Path, lock_path: Path, *, failure: str | None = None):
        self.systemd_root = systemd_root
        self.lock_path = lock_path
        self.failure = failure
        self.loaded = False
        self.timer_active = False
        self.lock_held = False
        self.operations = []
        self.reload_count = 0
        self.resolve_count = 0
        self.change_identity_at = None

    def resolve_resident_work_lock(self):
        self.resolve_count += 1
        if self.change_identity_at is not None and self.resolve_count >= self.change_identity_at:
            return self.lock_path, (4322, 'changed-invocation')
        return self.lock_path, (4321, 'synthetic-invocation')

    def _assert_locked(self):
        assert self.lock_held

    def inspect(self, unit):
        if unit == shadow.SERVICE_NAME:
            path = self.systemd_root / shadow.SERVICE_NAME
            exists = path.exists()
            return {
                'load_state': 'loaded' if exists and self.loaded else 'not-found',
                'active_state': 'inactive',
                'sub_state': 'dead',
                'unit_file_state': 'static' if exists else 'not-found',
            }
        if unit == shadow.TIMER_NAME:
            path = self.systemd_root / shadow.TIMER_NAME
            enabled = (self.systemd_root / 'timers.target.wants' / shadow.TIMER_NAME).is_symlink()
            exists = path.exists()
            return {
                'load_state': 'loaded' if exists and self.loaded else 'not-found',
                'active_state': 'active' if self.timer_active else 'inactive',
                'sub_state': 'waiting' if self.timer_active else 'dead',
                'unit_file_state': 'enabled' if enabled else ('disabled' if exists else 'not-found'),
                'next_run': shadow._next_daily_trigger(datetime.now(shadow.SHANGHAI))
                if self.timer_active else None,
            }
        raise AssertionError(f'unexpected unit: {unit}')

    def daemon_reload(self):
        self._assert_locked()
        self.operations.append('daemon-reload')
        self.reload_count += 1
        if self.failure == 'reload' and self.reload_count == 1:
            raise RuntimeError('synthetic reload failure')
        self.loaded = (self.systemd_root / shadow.SERVICE_NAME).exists()

    def enable_timer(self):
        self._assert_locked()
        self.operations.append('enable')
        link = self.systemd_root / 'timers.target.wants' / shadow.TIMER_NAME
        link.symlink_to(self.systemd_root / shadow.TIMER_NAME)
        if self.failure == 'enable':
            raise RuntimeError('synthetic enable failure')

    def start_timer(self):
        self._assert_locked()
        self.operations.append('start')
        self.timer_active = True
        if self.failure == 'start':
            raise RuntimeError('synthetic start failure')

    def stop_timer(self):
        self._assert_locked()
        self.operations.append('stop')
        self.timer_active = False


@pytest.fixture
def setup_shadow(tmp_path, monkeypatch):
    systemd_root = tmp_path / 'etc' / 'systemd' / 'system'
    wants = systemd_root / 'timers.target.wants'
    wants.mkdir(parents=True, mode=0o755)
    systemd_root.chmod(0o755)
    monkeypatch.setattr(shadow, 'SYSTEMD_ROOT', systemd_root)

    releases_root = tmp_path / 'releases'
    bundle = releases_root / 'candidate'
    code = bundle / 'code'
    code.mkdir(parents=True, mode=0o755)
    releases_root.chmod(0o700)
    bundle.chmod(0o700)
    code.chmod(0o755)
    (code / 'listener_engine.py').write_text('# immutable synthetic release\n')
    monkeypatch.setattr(shadow, 'RELEASES_ROOT', releases_root)

    state_dir = tmp_path / 'resident-state'
    state_dir.mkdir(mode=0o700)
    lock_path = state_dir / 'work.lock'
    lock_path.touch(mode=0o600)
    lock_path.chmod(0o600)
    journal_dir = tmp_path / 'journal'
    journal_dir.mkdir(mode=0o700)
    journal_path = journal_dir / 'shadow-install.json'

    verify_calls = []

    def verify_bundle(bundle_path, metadata):
        verify_calls.append((bundle_path, metadata))
        assert bundle_path == bundle
        assert metadata == METADATA

    plan = shadow.plan_shadow_listener(
        bundle,
        METADATA,
        systemd_root=systemd_root,
        releases_root=releases_root,
        verify_bundle_fn=verify_bundle,
    )
    return {
        'systemd_root': systemd_root,
        'wants': wants,
        'bundle': bundle,
        'releases_root': releases_root,
        'lock_path': lock_path,
        'journal_path': journal_path,
        'plan': plan,
        'verify_calls': verify_calls,
        'verify_bundle': verify_bundle,
    }


def _tracking_lock(platform):
    @contextmanager
    def acquire(path):
        assert path == platform.lock_path
        with work_lock(path):
            platform.lock_held = True
            try:
                yield
            finally:
                platform.lock_held = False
    return acquire


def _apply(setup_shadow, *, failure=None):
    platform = FakeSystemd(setup_shadow['systemd_root'], setup_shadow['lock_path'], failure=failure)
    record = shadow.apply_shadow_listener(
        setup_shadow['plan'],
        setup_shadow['journal_path'],
        platform=platform,
        lock_factory=_tracking_lock(platform),
        verify_bundle_fn=setup_shadow['verify_bundle'],
        bundle_metadata=METADATA,
    )
    return record, platform


def test_plan_renders_only_shadow_units_without_writing_files(setup_shadow):
    systemd_root = setup_shadow['systemd_root']
    assert set(setup_shadow['plan']['files']) == {
        shadow.SERVICE_FILENAME, shadow.TIMER_FILENAME,
    }
    assert '@RELEASE_CODE_DIR@' not in setup_shadow['plan']['files'][shadow.SERVICE_FILENAME]['content']
    assert '--mode shadow' in setup_shadow['plan']['files'][shadow.SERVICE_FILENAME]['content']
    assert not (systemd_root / shadow.SERVICE_NAME).exists()
    assert not (systemd_root / shadow.TIMER_NAME).exists()
    assert not (setup_shadow['wants'] / shadow.TIMER_NAME).exists()
    assert not setup_shadow['journal_path'].exists()
    assert 'dws-history-shadow-listener' not in DEFAULT_UNITS
    assert len(DEFAULT_UNITS) == 3


def test_explicit_cli_requires_shadow_opt_in_and_journal_path():
    with pytest.raises(SystemExit):
        shadow.build_parser().parse_args([
            'plan', '--bundle', '/release/bundle', '--trusted-metadata', '/release/meta',
            '--journal', '/var/lib/shadow/journal.json',
        ])

    args = shadow.build_parser().parse_args([
        'plan', '--with-shadow-listener', '--bundle', '/release/bundle',
        '--trusted-metadata', '/release/meta', '--journal', '/var/lib/shadow/journal.json',
    ])
    assert args.command == 'plan'
    assert args.with_shadow_listener is True


def test_evening_install_plan_targets_next_morning_not_a_catchup_run():
    evening = datetime.fromisoformat('2026-11-07T16:47:00+08:00')
    assert shadow._next_daily_trigger(evening).isoformat() == '2026-11-08T09:30:00+08:00'


def test_apply_installs_files_enables_timer_only_and_writes_private_journal(setup_shadow):
    record, platform = _apply(setup_shadow)

    assert record['status'] == 'installed'
    assert record['created_files'] == [shadow.SERVICE_FILENAME, shadow.TIMER_FILENAME]
    assert record['timer_link_created'] is True
    assert platform.inspect(shadow.TIMER_NAME)['active_state'] == 'active'
    assert platform.inspect(shadow.TIMER_NAME)['sub_state'] == 'waiting'
    assert platform.inspect(shadow.SERVICE_NAME)['active_state'] == 'inactive'
    assert platform.operations == ['daemon-reload', 'enable', 'start']
    journal = setup_shadow['journal_path']
    assert journal.stat().st_uid == 0
    assert journal.stat().st_mode & 0o777 == 0o600
    assert json.loads(journal.read_text())['status'] == 'installed'


@pytest.mark.parametrize('conflict', [
    'service_file', 'timer_file', 'service_symlink', 'timer_symlink', 'enable_link',
])
def test_apply_fails_closed_on_preexisting_unit_or_link(setup_shadow, conflict):
    if conflict == 'service_file':
        (setup_shadow['systemd_root'] / shadow.SERVICE_NAME).write_text('administrator unit\n')
    elif conflict == 'timer_file':
        (setup_shadow['systemd_root'] / shadow.TIMER_NAME).write_text('administrator timer\n')
    elif conflict in {'service_symlink', 'timer_symlink'}:
        target = setup_shadow['systemd_root'] / 'administrator-unit'
        target.write_text('administrator unit\n')
        name = shadow.SERVICE_NAME if conflict == 'service_symlink' else shadow.TIMER_NAME
        (setup_shadow['systemd_root'] / name).symlink_to(target)
    else:
        (setup_shadow['wants'] / shadow.TIMER_NAME).symlink_to(
            setup_shadow['systemd_root'] / shadow.TIMER_NAME
        )
    platform = FakeSystemd(setup_shadow['systemd_root'], setup_shadow['lock_path'])

    with pytest.raises(shadow.ShadowTransactionError, match='unit_preexisting|timer_link_preexisting'):
        shadow.apply_shadow_listener(
            setup_shadow['plan'], setup_shadow['journal_path'], platform=platform,
            lock_factory=_tracking_lock(platform), verify_bundle_fn=setup_shadow['verify_bundle'],
            bundle_metadata=METADATA,
        )

    assert platform.operations == []
    assert not setup_shadow['journal_path'].exists()


@pytest.mark.parametrize('failure,reason', [
    ('reload', 'daemon_reload_failed'),
    ('enable', 'enable_failed'),
    ('start', 'start_failed'),
])
def test_apply_failure_removes_only_its_files_and_link(setup_shadow, failure, reason):
    platform = FakeSystemd(setup_shadow['systemd_root'], setup_shadow['lock_path'], failure=failure)

    with pytest.raises(shadow.ShadowTransactionError, match=reason):
        shadow.apply_shadow_listener(
            setup_shadow['plan'], setup_shadow['journal_path'], platform=platform,
            lock_factory=_tracking_lock(platform), verify_bundle_fn=setup_shadow['verify_bundle'],
            bundle_metadata=METADATA,
        )

    assert not (setup_shadow['systemd_root'] / shadow.SERVICE_NAME).exists()
    assert not (setup_shadow['systemd_root'] / shadow.TIMER_NAME).exists()
    assert not (setup_shadow['wants'] / shadow.TIMER_NAME).exists()
    assert not platform.timer_active
    assert json.loads(setup_shadow['journal_path'].read_text())['status'] == 'rolled_back'


def test_rollback_refuses_replaced_unit_content_without_stopping_timer(setup_shadow):
    record, platform = _apply(setup_shadow)
    service_path = setup_shadow['systemd_root'] / shadow.SERVICE_NAME
    service_path.write_text('replacement content\n')

    with pytest.raises(shadow.ShadowTransactionError, match='unit_file_changed'):
        shadow.rollback_shadow_listener(
            setup_shadow['journal_path'], platform=platform,
            lock_factory=_tracking_lock(platform),
        )

    assert platform.timer_active
    assert service_path.read_text() == 'replacement content\n'
    assert record['status'] == 'installed'


def test_rollback_rejects_journal_path_mismatch(setup_shadow):
    _, platform = _apply(setup_shadow)
    journal_path = setup_shadow['journal_path']
    record = json.loads(journal_path.read_text())
    record['files'][shadow.SERVICE_NAME]['path'] = str(setup_shadow['journal_path'])
    journal_path.write_text(json.dumps(record))
    journal_path.chmod(0o600)

    with pytest.raises(shadow.ShadowTransactionError, match='journal_invalid'):
        shadow.rollback_shadow_listener(
            journal_path, platform=platform, lock_factory=_tracking_lock(platform),
        )

    assert platform.timer_active


def test_resident_identity_change_refuses_before_any_installation(setup_shadow):
    platform = FakeSystemd(setup_shadow['systemd_root'], setup_shadow['lock_path'])
    platform.change_identity_at = 2

    with pytest.raises(shadow.ShadowTransactionError, match='resident_identity_changed'):
        shadow.apply_shadow_listener(
            setup_shadow['plan'], setup_shadow['journal_path'], platform=platform,
            lock_factory=_tracking_lock(platform), verify_bundle_fn=setup_shadow['verify_bundle'],
            bundle_metadata=METADATA,
        )

    assert platform.operations == []
    assert not setup_shadow['journal_path'].exists()
    assert not (setup_shadow['systemd_root'] / shadow.SERVICE_NAME).exists()


def test_rollback_succeeds_and_repeated_rollback_is_safe(setup_shadow):
    _, platform = _apply(setup_shadow)

    record = shadow.rollback_shadow_listener(
        setup_shadow['journal_path'], platform=platform,
        lock_factory=_tracking_lock(platform),
    )
    first_operation_count = len(platform.operations)
    repeated = shadow.rollback_shadow_listener(
        setup_shadow['journal_path'], platform=platform,
        lock_factory=_tracking_lock(platform),
    )

    assert record['status'] == 'rolled_back'
    assert repeated['status'] == 'rolled_back'
    assert len(platform.operations) == first_operation_count
    assert not platform.timer_active
    assert not (setup_shadow['systemd_root'] / shadow.SERVICE_NAME).exists()
    assert not (setup_shadow['systemd_root'] / shadow.TIMER_NAME).exists()


@pytest.mark.parametrize('damage', ['mode', 'owner'])
def test_rollback_rejects_journal_permission_damage(setup_shadow, damage):
    _, platform = _apply(setup_shadow)
    journal = setup_shadow['journal_path']
    if damage == 'mode':
        journal.chmod(0o640)
    else:
        os.chown(journal, 65534, 65534)

    with pytest.raises(shadow.ShadowTransactionError, match='journal_invalid'):
        shadow.rollback_shadow_listener(
            journal, platform=platform, lock_factory=_tracking_lock(platform),
        )

    assert platform.timer_active


def test_plan_rejects_bundle_outside_verified_release_root(setup_shadow, tmp_path):
    outside = tmp_path / 'outside'
    (outside / 'code').mkdir(parents=True)

    with pytest.raises(shadow.ShadowTransactionError, match='bundle_path_invalid'):
        shadow.plan_shadow_listener(
            outside, METADATA, systemd_root=setup_shadow['systemd_root'],
            releases_root=setup_shadow['releases_root'], verify_bundle_fn=setup_shadow['verify_bundle'],
        )
