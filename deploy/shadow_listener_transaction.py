"""Opt-in, isolated installation transaction for the read-only history listener."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import stat
import subprocess
import tempfile
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from deploy.build_bundle import verify_bundle
from deploy.systemd_platform import SystemdPlatform, work_lock


SERVICE_NAME = 'dws-history-shadow-listener.service'
TIMER_NAME = 'dws-history-shadow-listener.timer'
SERVICE_FILENAME = SERVICE_NAME
TIMER_FILENAME = TIMER_NAME
SYSTEMD_ROOT = Path('/etc/systemd/system')
RELEASES_ROOT = Path('/root/.hermes/releases')
SERVICE_TEMPLATE = Path(__file__).with_name('dws-history-shadow-listener.service.example')
TIMER_TEMPLATE = Path(__file__).with_name('dws-history-shadow-listener.timer.example')
JOURNAL_VERSION = 1
JOURNAL_KIND = 'dws-shadow-listener-install'
_SHA256_RE = re.compile(r'[0-9a-f]{64}')
_REASON_CODES = frozenset({
    'bundle_invalid', 'bundle_changed', 'bundle_path_invalid', 'template_invalid',
    'systemd_path_unsafe', 'journal_path_unsafe', 'journal_exists', 'journal_invalid',
    'unit_preexisting', 'timer_link_preexisting', 'resident_lock_unavailable',
    'resident_identity_changed', 'unit_file_changed', 'timer_link_changed',
    'daemon_reload_failed', 'enable_failed', 'start_failed', 'timer_not_waiting',
    'service_unexpectedly_active', 'rollback_failed', 'rollback_state_uncertain',
    'next_run_mismatch', 'install_failed',
})

SHANGHAI = ZoneInfo('Asia/Shanghai')
TIMER_HOUR = 9
TIMER_MINUTE = 30


class ShadowTransactionError(RuntimeError):
    """An operation failed with a deliberately low-detail reason code."""

    def __init__(self, reason: str, *, stage: str = 'preflight'):
        safe_reason = reason if reason in _REASON_CODES else 'install_failed'
        super().__init__(safe_reason)
        self.reason = safe_reason
        self.stage = stage if stage in {
            'preflight', 'journal', 'install_files', 'daemon_reload', 'enable_timer',
            'start_timer', 'verify', 'rollback', 'complete',
        } else 'transaction'


def _sha256(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _next_daily_trigger(now: datetime) -> datetime:
    local_now = now.astimezone(SHANGHAI)
    target = local_now.replace(hour=TIMER_HOUR, minute=TIMER_MINUTE,
                               second=0, microsecond=0)
    if local_now >= target:
        target += timedelta(days=1)
    return target


def _parse_systemd_realtime(value: str) -> datetime | None:
    if not isinstance(value, str) or not value or value.lower() == 'n/a':
        return None
    if value.isdigit():
        # systemd's USec property is an absolute Unix timestamp in microseconds.
        return datetime.fromtimestamp(int(value) / 1_000_000, tz=SHANGHAI)
    match = re.search(r'(?P<date>\d{4}-\d{2}-\d{2})\s+(?P<time>\d{2}:\d{2}:\d{2})', value)
    if match is None:
        return None
    try:
        return datetime.fromisoformat(
            f"{match.group('date')}T{match.group('time')}+08:00"
        )
    except ValueError:
        return None


def _root_owned_private_directory(path: Path, *, writable: bool = False) -> os.stat_result:
    if not path.is_absolute() or '..' in path.parts:
        raise ShadowTransactionError('systemd_path_unsafe')
    current = Path('/')
    for part in path.parts[1:]:
        current = current / part
        try:
            info = current.lstat()
        except OSError as exc:
            raise ShadowTransactionError('systemd_path_unsafe') from exc
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            raise ShadowTransactionError('systemd_path_unsafe')
    info = path.lstat()
    if (info.st_uid != 0 or (stat.S_IMODE(info.st_mode) & 0o022)
            or (writable and not stat.S_IMODE(info.st_mode) & 0o200)):
        raise ShadowTransactionError('systemd_path_unsafe')
    return info


def _private_journal_parent(path: Path) -> os.stat_result:
    if not path.is_absolute() or '..' in path.parts:
        raise ShadowTransactionError('journal_path_unsafe')
    current = Path('/')
    for part in path.parent.parts[1:]:
        current = current / part
        try:
            info = current.lstat()
        except OSError as exc:
            raise ShadowTransactionError('journal_path_unsafe') from exc
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            raise ShadowTransactionError('journal_path_unsafe')
    info = path.parent.lstat()
    if info.st_uid != 0 or stat.S_IMODE(info.st_mode) & 0o077:
        raise ShadowTransactionError('journal_path_unsafe')
    return info


def _verify_journal_file(path: Path) -> dict[str, Any]:
    _private_journal_parent(path)
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except OSError as exc:
        raise ShadowTransactionError('journal_invalid') from exc
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0
                or stat.S_IMODE(info.st_mode) != 0o600):
            raise ShadowTransactionError('journal_invalid')
        with os.fdopen(fd, 'r', closefd=False, encoding='utf-8') as stream:
            value = json.load(stream)
    except (OSError, ValueError, TypeError) as exc:
        raise ShadowTransactionError('journal_invalid') from exc
    finally:
        os.close(fd)
    _validate_journal(value, path)
    return value


def _validate_journal(record: Any, path: Path) -> None:
    if (not isinstance(record, dict) or record.get('kind') != JOURNAL_KIND
            or record.get('version') != JOURNAL_VERSION
            or record.get('journal_path') != str(path)
            or record.get('systemd_root') != str(SYSTEMD_ROOT)
            or record.get('status') not in {'installing', 'installed', 'rolled_back', 'rollback_failed'}):
        raise ShadowTransactionError('journal_invalid')
    files = record.get('files')
    if (not isinstance(files, dict) or set(files) != {SERVICE_FILENAME, TIMER_FILENAME}
            or any(not isinstance(entry, dict)
                   or set(entry) != {'path', 'sha256', 'mode'}
                   or not _SHA256_RE.fullmatch(str(entry.get('sha256', '')))
                   or entry.get('mode') != 0o644
                   or entry.get('path') != str(SYSTEMD_ROOT / name)
                   for name, entry in files.items())):
        raise ShadowTransactionError('journal_invalid')
    created_files = record.get('created_files')
    if (not isinstance(created_files, list) or len(created_files) != len(set(created_files))
            or not set(created_files) <= {SERVICE_FILENAME, TIMER_FILENAME}
            or type(record.get('timer_link_created')) is not bool
            or type(record.get('timer_link_attempted')) is not bool):
        raise ShadowTransactionError('journal_invalid')
    if (record['timer_link_created'] and not record['timer_link_attempted']
            or record['status'] == 'installed'
            and (set(created_files) != {SERVICE_FILENAME, TIMER_FILENAME}
                 or not record['timer_link_created'])
            or record['status'] == 'rolled_back'
            and (created_files or record['timer_link_created'] or record['timer_link_attempted'])):
        raise ShadowTransactionError('journal_invalid')
    link = record.get('timer_link')
    expected_link = str(SYSTEMD_ROOT / 'timers.target.wants' / TIMER_NAME)
    if (not isinstance(link, dict) or link.get('path') != expected_link
            or link.get('target') != str(SYSTEMD_ROOT / TIMER_NAME)):
        raise ShadowTransactionError('journal_invalid')
    if record.get('reason') is not None and record.get('reason') not in _REASON_CODES:
        raise ShadowTransactionError('journal_invalid')


def _write_json_atomic(path: Path, value: dict[str, Any], *, create: bool = False) -> None:
    _private_journal_parent(path)
    encoded = (json.dumps(value, sort_keys=True, separators=(',', ':')) + '\n').encode()
    flags = os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC
    if create:
        flags |= os.O_EXCL
    else:
        existing = _verify_journal_file(path)
        if existing.get('kind') != JOURNAL_KIND:
            raise ShadowTransactionError('journal_invalid')
    fd = -1
    temporary = None
    try:
        fd, temporary_name = tempfile.mkstemp(prefix='.shadow-journal-', dir=path.parent)
        temporary = Path(temporary_name)
        os.fchmod(fd, 0o600)
        os.fchown(fd, 0, 0)
        with os.fdopen(fd, 'wb', closefd=True) as stream:
            fd = -1
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        if create:
            os.link(temporary, path, follow_symlinks=False)
            temporary.unlink()
        else:
            before = path.lstat()
            if not stat.S_ISREG(before.st_mode) or before.st_uid != 0 or stat.S_IMODE(before.st_mode) != 0o600:
                raise ShadowTransactionError('journal_invalid')
            os.replace(temporary, path)
            temporary = None
        directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    except ShadowTransactionError:
        raise
    except OSError as exc:
        reason = 'journal_exists' if create and isinstance(exc, FileExistsError) else 'journal_path_unsafe'
        raise ShadowTransactionError(reason) from exc
    finally:
        if fd >= 0:
            os.close(fd)
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _bundle_code_path(bundle: Path, releases_root: Path) -> Path:
    if (not bundle.is_absolute() or '..' in bundle.parts or bundle.is_symlink()
            or not releases_root.is_absolute() or releases_root.is_symlink()):
        raise ShadowTransactionError('bundle_path_invalid')
    try:
        for candidate in (releases_root, bundle, bundle / 'code'):
            current = Path('/')
            for part in candidate.parts[1:]:
                current = current / part
                if stat.S_ISLNK(current.lstat().st_mode):
                    raise ShadowTransactionError('bundle_path_invalid')
        release_root = releases_root.resolve(strict=True)
        resolved_bundle = bundle.resolve(strict=True)
        if resolved_bundle.parent != release_root:
            raise ShadowTransactionError('bundle_path_invalid')
        for path in (release_root, resolved_bundle, resolved_bundle / 'code'):
            if path.is_symlink() or not path.is_dir():
                raise ShadowTransactionError('bundle_path_invalid')
            info = path.stat()
            if info.st_uid != 0 or stat.S_IMODE(info.st_mode) & 0o022:
                raise ShadowTransactionError('bundle_path_invalid')
        code_dir = resolved_bundle / 'code'
        if not re.fullmatch(r'/[A-Za-z0-9_./-]+', str(code_dir)) or '..' in code_dir.parts:
            raise ShadowTransactionError('bundle_path_invalid')
        return code_dir
    except OSError as exc:
        raise ShadowTransactionError('bundle_path_invalid') from exc


def _validate_templates(service_template: str, timer_template: str, code_dir: Path) -> tuple[str, str]:
    if (service_template.count('@RELEASE_CODE_DIR@') < 2
            or '@RELEASE_CODE_DIR@' in timer_template
            or '--mode shadow' not in service_template
            or 'Restart=no' not in service_template
            or 'Persistent=no' not in timer_template
            or 'OnCalendar=*-*-* 09:30:00 Asia/Shanghai' not in timer_template
            or '[Install]' in service_template
            or 'WantedBy=' in service_template):
        raise ShadowTransactionError('template_invalid')
    forbidden = ('--write-ledger', '--allow-external-writes', '--enable-todo-events',
                 '--semantic-fallback', '--jev-v2-policy', '--supervised-rollout')
    if any(flag in service_template for flag in forbidden):
        raise ShadowTransactionError('template_invalid')
    rendered_service = service_template.replace('@RELEASE_CODE_DIR@', str(code_dir))
    rendered_timer = timer_template
    if '@RELEASE_CODE_DIR@' in rendered_service or not rendered_service.endswith('\n'):
        raise ShadowTransactionError('template_invalid')
    if not rendered_timer.endswith('\n'):
        rendered_timer += '\n'
    return rendered_service, rendered_timer


def plan_shadow_listener(
    bundle: Path,
    metadata: dict[str, Any],
    *,
    systemd_root: Path = SYSTEMD_ROOT,
    releases_root: Path = RELEASES_ROOT,
    service_template: Path = SERVICE_TEMPLATE,
    timer_template: Path = TIMER_TEMPLATE,
    verify_bundle_fn=verify_bundle,
) -> dict[str, Any]:
    """Validate and render a shadow-only unit plan without touching systemd."""
    if os.geteuid() != 0:
        raise ShadowTransactionError('bundle_invalid')
    code_dir = _bundle_code_path(bundle, releases_root)
    try:
        verify_bundle_fn(bundle, metadata)
        rendered = _validate_templates(service_template.read_text(), timer_template.read_text(), code_dir)
    except ShadowTransactionError:
        raise
    except Exception as exc:
        raise ShadowTransactionError('bundle_invalid') from exc
    if (not isinstance(metadata, dict) or not isinstance(metadata.get('commit'), str)
            or not _SHA256_RE.fullmatch(str(metadata.get('code_manifest_sha256', '')))
            or not _SHA256_RE.fullmatch(str(metadata.get('runtime_manifest_sha256', '')))):
        raise ShadowTransactionError('bundle_invalid')
    _root_owned_private_directory(systemd_root, writable=True)
    wants = systemd_root / 'timers.target.wants'
    _root_owned_private_directory(wants, writable=True)
    filenames = (SERVICE_FILENAME, TIMER_FILENAME)
    file_entries = {}
    for filename, content in zip(filenames, rendered, strict=True):
        file_entries[filename] = {
            'path': str(systemd_root / filename),
            'sha256': _sha256(content.encode()),
            'mode': 0o644,
            'content': content,
        }
    return {
        'bundle': str(bundle.resolve(strict=True)),
        'code_dir': str(code_dir),
        'commit': metadata['commit'],
        'code_manifest_sha256': metadata['code_manifest_sha256'],
        'runtime_manifest_sha256': metadata['runtime_manifest_sha256'],
        'systemd_root': str(systemd_root),
        'files': file_entries,
        'timer_link': {
            'path': str(wants / TIMER_NAME),
            'target': str(systemd_root / TIMER_NAME),
        },
    }


def _validate_plan(plan: Any, bundle_metadata: dict[str, Any]) -> None:
    if (not isinstance(plan, dict) or plan.get('systemd_root') != str(SYSTEMD_ROOT)
            or not isinstance(plan.get('bundle'), str)
            or not isinstance(bundle_metadata, dict)
            or plan.get('commit') != bundle_metadata.get('commit')
            or plan.get('code_manifest_sha256') != bundle_metadata.get('code_manifest_sha256')
            or plan.get('runtime_manifest_sha256') != bundle_metadata.get('runtime_manifest_sha256')):
        raise ShadowTransactionError('journal_invalid')
    bundle = Path(plan['bundle'])
    expected_code_dir = _bundle_code_path(bundle, RELEASES_ROOT)
    if plan.get('code_dir') != str(expected_code_dir):
        raise ShadowTransactionError('bundle_path_invalid')
    _root_owned_private_directory(SYSTEMD_ROOT, writable=True)
    _root_owned_private_directory(SYSTEMD_ROOT / 'timers.target.wants', writable=True)
    expected_service, expected_timer = _validate_templates(
        SERVICE_TEMPLATE.read_text(), TIMER_TEMPLATE.read_text(), expected_code_dir
    )
    expected_contents = {SERVICE_FILENAME: expected_service, TIMER_FILENAME: expected_timer}
    files = plan.get('files')
    if not isinstance(files, dict) or set(files) != {SERVICE_FILENAME, TIMER_FILENAME}:
        raise ShadowTransactionError('journal_invalid')
    for name, entry in files.items():
        if (not isinstance(entry, dict) or entry.get('path') != str(SYSTEMD_ROOT / name)
                or entry.get('mode') != 0o644 or not isinstance(entry.get('content'), str)
                or entry.get('content') != expected_contents[name]
                or entry.get('sha256') != _sha256(entry['content'].encode())):
            raise ShadowTransactionError('journal_invalid')
    expected_link = {
        'path': str(SYSTEMD_ROOT / 'timers.target.wants' / TIMER_NAME),
        'target': str(SYSTEMD_ROOT / TIMER_NAME),
    }
    if plan.get('timer_link') != expected_link:
        raise ShadowTransactionError('journal_invalid')


def _read_owned_file(path: Path, expected_hash: str, expected_mode: int) -> tuple[int, int]:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except OSError as exc:
        raise ShadowTransactionError('unit_file_changed') from exc
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0
                or stat.S_IMODE(info.st_mode) != expected_mode):
            raise ShadowTransactionError('unit_file_changed')
        digest = hashlib.sha256()
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            digest.update(chunk)
        if digest.hexdigest() != expected_hash:
            raise ShadowTransactionError('unit_file_changed')
        return info.st_dev, info.st_ino
    finally:
        os.close(fd)


def _target_file_state(path: Path) -> tuple[bool, os.stat_result | None]:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False, None
    return True, info


def _preflight_units(plan: dict[str, Any], platform: Any) -> dict[str, Any]:
    _root_owned_private_directory(Path(plan['systemd_root']), writable=True)
    _root_owned_private_directory(Path(plan['timer_link']['path']).parent, writable=True)
    for entry in plan['files'].values():
        exists, _ = _target_file_state(Path(entry['path']))
        if exists:
            raise ShadowTransactionError('unit_preexisting')
    link = Path(plan['timer_link']['path'])
    exists, _ = _target_file_state(link)
    if exists:
        raise ShadowTransactionError('timer_link_preexisting')
    states = {}
    for name in (SERVICE_NAME, TIMER_NAME):
        state = platform.inspect(name)
        if (state.get('load_state') != 'not-found'
                or state.get('active_state') != 'inactive'
                or state.get('unit_file_state') not in ('', 'not-found', 'disabled')):
            raise ShadowTransactionError('unit_preexisting')
        states[name] = {
            'load_state': state['load_state'],
            'active_state': state['active_state'],
            'unit_file_state': state.get('unit_file_state', ''),
            'enabled': False,
            'active': False,
        }
    return states


def _install_file(path: Path, content: str, expected_hash: str) -> None:
    _root_owned_private_directory(path.parent, writable=True)
    fd = -1
    temporary: Path | None = None
    try:
        fd, temporary_name = tempfile.mkstemp(prefix='.dws-shadow-', dir=path.parent)
        temporary = Path(temporary_name)
        os.fchown(fd, 0, 0)
        os.fchmod(fd, 0o644)
        with os.fdopen(fd, 'wb', closefd=True) as stream:
            fd = -1
            data = content.encode()
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        if _sha256(temporary.read_bytes()) != expected_hash:
            raise ShadowTransactionError('unit_file_changed')
        os.link(temporary, path, follow_symlinks=False)
        temporary.unlink()
        temporary = None
        directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    except ShadowTransactionError:
        raise
    except OSError as exc:
        reason = 'unit_preexisting' if isinstance(exc, FileExistsError) else 'install_failed'
        raise ShadowTransactionError(reason) from exc
    finally:
        if fd >= 0:
            os.close(fd)
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _atomic_remove_link(plan: dict[str, Any], before_mutation=None) -> bool:
    link = Path(plan['timer_link']['path'])
    try:
        info = link.lstat()
    except FileNotFoundError:
        return False
    if not stat.S_ISLNK(info.st_mode) or os.readlink(link) != plan['timer_link']['target']:
        raise ShadowTransactionError('timer_link_changed')
    current = link.lstat()
    if (not stat.S_ISLNK(current.st_mode)
            or (current.st_dev, current.st_ino) != (info.st_dev, info.st_ino)
            or os.readlink(link) != plan['timer_link']['target']):
        raise ShadowTransactionError('timer_link_changed')
    if before_mutation is not None:
        before_mutation()
    link.unlink()
    directory_fd = os.open(link.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)
    return True


def _remove_owned_files(record: dict[str, Any], before_mutation=None) -> bool:
    plan = _make_plan_from_record(record)
    changed = False
    for name, entry in plan['files'].items():
        path = Path(entry['path'])
        try:
            current = path.lstat()
        except FileNotFoundError:
            continue
        if name not in record['created_files']:
            raise ShadowTransactionError('unit_file_changed')
        device, inode = _read_owned_file(path, entry['sha256'], entry['mode'])
        if (device, inode) != (current.st_dev, current.st_ino):
            raise ShadowTransactionError('unit_file_changed')
        if before_mutation is not None:
            before_mutation()
        path.unlink()
        changed = True
        directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    return changed


def _make_plan_from_record(record: dict[str, Any]) -> dict[str, Any]:
    return {
        'systemd_root': record['systemd_root'],
        'files': record['files'],
        'timer_link': record['timer_link'],
    }


def _write_record(path: Path, record: dict[str, Any], *, create: bool = False) -> None:
    try:
        _write_json_atomic(path, record, create=create)
    except ShadowTransactionError:
        raise


def _lock_resident(platform: Any):
    try:
        path, identity = platform.resolve_resident_work_lock()
        return path, identity, work_lock(path)
    except Exception as exc:
        raise ShadowTransactionError('resident_lock_unavailable') from exc


def _verify_lock_identity(platform: Any, path: Path, identity: Any) -> None:
    try:
        if platform.resolve_resident_work_lock() != (path, identity):
            raise ShadowTransactionError('resident_identity_changed')
    except ShadowTransactionError:
        raise
    except Exception as exc:
        raise ShadowTransactionError('resident_identity_changed') from exc


def _rollback_mutations(record: dict[str, Any], platform: Any, before_mutation=None) -> None:
    plan = _make_plan_from_record(record)
    _root_owned_private_directory(Path(plan['systemd_root']), writable=True)
    _root_owned_private_directory(Path(plan['timer_link']['path']).parent, writable=True)
    for name, entry in plan['files'].items():
        path = Path(entry['path'])
        exists, _ = _target_file_state(path)
        if exists:
            if name not in record['created_files']:
                raise ShadowTransactionError('unit_file_changed')
            _read_owned_file(path, entry['sha256'], entry['mode'])
    link_path = Path(plan['timer_link']['path'])
    link_exists, _ = _target_file_state(link_path)
    if link_exists and (not record['timer_link_attempted'] or not link_path.is_symlink()
                        or os.readlink(link_path) != plan['timer_link']['target']):
        raise ShadowTransactionError('timer_link_changed')
    timer_state = platform.inspect(TIMER_NAME)
    service_state = platform.inspect(SERVICE_NAME)
    if timer_state.get('active_state') == 'active':
        if not record['timer_link_attempted']:
            raise ShadowTransactionError('rollback_state_uncertain')
        if before_mutation is not None:
            before_mutation()
        platform.stop_timer()
        timer_state = platform.inspect(TIMER_NAME)
        if timer_state.get('active_state') != 'inactive':
            raise ShadowTransactionError('rollback_state_uncertain')
    if service_state.get('active_state') == 'active':
        raise ShadowTransactionError('rollback_state_uncertain')
    link_changed = _atomic_remove_link(plan, before_mutation) if record['timer_link_attempted'] else False
    files_changed = _remove_owned_files(record, before_mutation)
    if files_changed:
        if before_mutation is not None:
            before_mutation()
        platform.daemon_reload()
    final_timer = platform.inspect(TIMER_NAME)
    final_service = platform.inspect(SERVICE_NAME)
    if (final_timer.get('active_state') != 'inactive'
            or final_service.get('active_state') != 'inactive'
            or final_timer.get('load_state') != 'not-found'
            or final_service.get('load_state') != 'not-found'
            or Path(plan['timer_link']['path']).exists()
            or Path(plan['files'][SERVICE_FILENAME]['path']).exists()
            or Path(plan['files'][TIMER_FILENAME]['path']).exists()):
        raise ShadowTransactionError('rollback_state_uncertain')
    record['status'] = 'rolled_back'
    record['stage'] = 'rollback_complete'
    record['reason'] = None
    record['timer_link_removed'] = bool(link_changed)
    record['created_files'] = []
    record['timer_link_created'] = False
    record['timer_link_attempted'] = False


def apply_shadow_listener(
    plan: dict[str, Any],
    journal_path: Path,
    *,
    platform: Any,
    lock_factory=work_lock,
    verify_bundle_fn=verify_bundle,
    bundle_metadata: dict[str, Any],
) -> dict[str, Any]:
    """Install two private units and enable only their daily shadow timer."""
    if os.geteuid() != 0:
        raise ShadowTransactionError('journal_path_unsafe')
    try:
        _validate_plan(plan, bundle_metadata)
        _private_journal_parent(journal_path)
        if journal_path.exists() or journal_path.is_symlink():
            raise ShadowTransactionError('journal_exists')
        verify_bundle_fn(Path(plan['bundle']), bundle_metadata)
    except ShadowTransactionError:
        raise
    except Exception as exc:
        raise ShadowTransactionError('bundle_changed') from exc

    try:
        lock_path, identity = platform.resolve_resident_work_lock()
        lock_context = lock_factory(lock_path)
    except Exception as exc:
        raise ShadowTransactionError('resident_lock_unavailable') from exc
    try:
        with lock_context:
            _verify_lock_identity(platform, lock_path, identity)
            pre_state = _preflight_units(plan, platform)
            record = {
                'kind': JOURNAL_KIND,
                'version': JOURNAL_VERSION,
                'journal_path': str(journal_path),
                'systemd_root': plan['systemd_root'],
                'status': 'installing',
                'stage': 'preflight_complete',
                'reason': None,
                'bundle': plan['bundle'],
                'code_dir': plan['code_dir'],
                'commit': plan['commit'],
                'code_manifest_sha256': plan['code_manifest_sha256'],
                'runtime_manifest_sha256': plan['runtime_manifest_sha256'],
                'pre_state': pre_state,
                'files': {
                    name: {key: value for key, value in entry.items() if key != 'content'}
                    for name, entry in plan['files'].items()
                },
                'created_files': [],
                'timer_link_created': False,
                'timer_link_attempted': False,
                'timer_link': plan['timer_link'],
            }
            _write_record(journal_path, record, create=True)
            try:
                _verify_lock_identity(platform, lock_path, identity)
                verify_bundle_fn(Path(plan['bundle']), bundle_metadata)
                record['stage'] = 'install_files'
                _write_record(journal_path, record)
                for name in (SERVICE_FILENAME, TIMER_FILENAME):
                    _verify_lock_identity(platform, lock_path, identity)
                    entry = plan['files'][name]
                    _install_file(Path(entry['path']), entry['content'], entry['sha256'])
                    record['created_files'].append(name)
                    _write_record(journal_path, record)
                record['stage'] = 'daemon_reload'
                _write_record(journal_path, record)
                _verify_lock_identity(platform, lock_path, identity)
                try:
                    platform.daemon_reload()
                except Exception as exc:
                    raise ShadowTransactionError('daemon_reload_failed') from exc
                _verify_lock_identity(platform, lock_path, identity)
                if platform.inspect(SERVICE_NAME).get('active_state') != 'inactive':
                    raise ShadowTransactionError('service_unexpectedly_active')
                record['stage'] = 'enable_timer'
                record['timer_link_attempted'] = True
                _write_record(journal_path, record)
                _verify_lock_identity(platform, lock_path, identity)
                try:
                    platform.enable_timer()
                except Exception as exc:
                    raise ShadowTransactionError('enable_failed') from exc
                link = Path(plan['timer_link']['path'])
                if (not link.is_symlink()
                        or os.readlink(link) != plan['timer_link']['target']):
                    raise ShadowTransactionError('timer_link_changed')
                record['timer_link_created'] = True
                _write_record(journal_path, record)
                record['stage'] = 'start_timer'
                _write_record(journal_path, record)
                _verify_lock_identity(platform, lock_path, identity)
                try:
                    platform.start_timer()
                except Exception as exc:
                    raise ShadowTransactionError('start_failed') from exc
                timer_state = platform.inspect(TIMER_NAME)
                service_state = platform.inspect(SERVICE_NAME)
                if (timer_state.get('active_state') != 'active'
                        or timer_state.get('sub_state') != 'waiting'):
                    raise ShadowTransactionError('timer_not_waiting')
                if service_state.get('active_state') != 'inactive':
                    raise ShadowTransactionError('service_unexpectedly_active')
                next_run = timer_state.get('next_run')
                expected_next_run = _next_daily_trigger(datetime.now(SHANGHAI))
                if (not isinstance(next_run, datetime)
                        or abs((next_run.astimezone(SHANGHAI) - expected_next_run).total_seconds()) > 2):
                    raise ShadowTransactionError('next_run_mismatch')
                _verify_lock_identity(platform, lock_path, identity)
                record['status'] = 'installed'
                record['stage'] = 'complete'
                _write_record(journal_path, record)
                return record
            except BaseException as exc:
                reason = exc.reason if isinstance(exc, ShadowTransactionError) else 'install_failed'
                failure_stage = record['stage']
                record['stage'] = 'rollback'
                record['reason'] = reason
                try:
                    try:
                        _write_record(journal_path, record)
                    except ShadowTransactionError:
                        pass
                    _rollback_mutations(
                        record,
                        platform,
                        lambda: _verify_lock_identity(platform, lock_path, identity),
                    )
                    _write_record(journal_path, record)
                except BaseException:
                    record['status'] = 'rollback_failed'
                    record['stage'] = 'rollback_failed'
                    record['reason'] = 'rollback_failed'
                    try:
                        _write_record(journal_path, record)
                    except BaseException:
                        pass
                    raise ShadowTransactionError('rollback_failed', stage='rollback') from None
                raise ShadowTransactionError(reason, stage=failure_stage) from None
    except ShadowTransactionError:
        raise
    except Exception as exc:
        raise ShadowTransactionError('install_failed') from exc


def rollback_shadow_listener(
    journal_path: Path,
    *,
    platform: Any,
    lock_factory=work_lock,
) -> dict[str, Any]:
    """Remove only the exact files and timer link recorded by this transaction."""
    if os.geteuid() != 0:
        raise ShadowTransactionError('journal_path_unsafe')
    record = _verify_journal_file(journal_path)
    if record['status'] == 'rolled_back':
        plan = _make_plan_from_record(record)
        if (any(Path(entry['path']).exists() or Path(entry['path']).is_symlink()
                for entry in plan['files'].values())
                or Path(plan['timer_link']['path']).exists()
                or Path(plan['timer_link']['path']).is_symlink()):
            raise ShadowTransactionError('rollback_state_uncertain')
        if (platform.inspect(TIMER_NAME).get('active_state') != 'inactive'
                or platform.inspect(SERVICE_NAME).get('active_state') != 'inactive'):
            raise ShadowTransactionError('rollback_state_uncertain')
        return record
    if record['status'] not in {'installed', 'installing', 'rollback_failed'}:
        raise ShadowTransactionError('journal_invalid')
    plan = _make_plan_from_record(record)
    # Validate every mutable artifact before stopping the timer.
    link_path = Path(plan['timer_link']['path'])
    if link_path.is_symlink() and os.readlink(link_path) != plan['timer_link']['target']:
        raise ShadowTransactionError('timer_link_changed')
    for name, entry in plan['files'].items():
        path = Path(entry['path'])
        if path.exists() or path.is_symlink():
            if name not in record['created_files']:
                raise ShadowTransactionError('unit_file_changed')
            _read_owned_file(path, entry['sha256'], entry['mode'])
    try:
        lock_path, identity = platform.resolve_resident_work_lock()
        lock_context = lock_factory(lock_path)
    except Exception as exc:
        raise ShadowTransactionError('resident_lock_unavailable') from exc
    try:
        with lock_context:
            _verify_lock_identity(platform, lock_path, identity)
            _rollback_mutations(
                record,
                platform,
                lambda: _verify_lock_identity(platform, lock_path, identity),
            )
            _write_record(journal_path, record)
            return record
    except ShadowTransactionError:
        raise
    except Exception as exc:
        raise ShadowTransactionError('rollback_failed') from exc


class ShadowSystemdPlatform:
    """Small systemd adapter with an allowlist limited to the two shadow units."""

    def __init__(self, systemd_root: Path = SYSTEMD_ROOT):
        self.systemd_root = systemd_root
        self._resident_lock_platform = SystemdPlatform(set())

    def resolve_resident_work_lock(self):
        return self._resident_lock_platform.resolve_resident_work_lock()

    @staticmethod
    def _command(*args: str) -> subprocess.CompletedProcess:
        return subprocess.run(['systemctl', *args], capture_output=True, text=True,
                              timeout=30, check=False)

    def inspect(self, unit: str) -> dict[str, str]:
        if unit not in (SERVICE_NAME, TIMER_NAME):
            raise ShadowTransactionError('unit_preexisting')
        names = ('LoadState', 'ActiveState', 'SubState', 'UnitFileState')
        requested = (*names, 'NextElapseUSecRealtime') if unit == TIMER_NAME else names
        result = self._command('show', unit, *(f'--property={name}' for name in requested))
        if result.returncode != 0:
            raise ShadowTransactionError('rollback_state_uncertain')
        values = {}
        for line in result.stdout.splitlines():
            key, sep, value = line.partition('=')
            if sep:
                values[key] = value
        if any(name not in values for name in names):
            raise ShadowTransactionError('rollback_state_uncertain')
        state = {
            'load_state': values['LoadState'],
            'active_state': values['ActiveState'],
            'sub_state': values['SubState'],
            'unit_file_state': values['UnitFileState'],
        }
        if unit == TIMER_NAME:
            state['next_run'] = _parse_systemd_realtime(values.get('NextElapseUSecRealtime', ''))
        return state

    def daemon_reload(self) -> None:
        if self._command('daemon-reload').returncode != 0:
            raise ShadowTransactionError('daemon_reload_failed')

    def enable_timer(self) -> None:
        if self._command('enable', TIMER_NAME).returncode != 0:
            raise ShadowTransactionError('enable_failed')

    def start_timer(self) -> None:
        if self._command('start', TIMER_NAME).returncode != 0:
            raise ShadowTransactionError('start_failed')

    def stop_timer(self) -> None:
        if self._command('stop', TIMER_NAME).returncode != 0:
            raise ShadowTransactionError('rollback_state_uncertain')


def _read_trusted_metadata(path: Path) -> dict[str, Any]:
    try:
        if not path.is_absolute() or '..' in path.parts:
            raise ShadowTransactionError('bundle_invalid')
        _private_journal_parent(path)
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except ShadowTransactionError:
        raise
    except OSError as exc:
        raise ShadowTransactionError('bundle_invalid') from None
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0
                or stat.S_IMODE(info.st_mode) != 0o600):
            raise ShadowTransactionError('bundle_invalid')
        with os.fdopen(fd, 'r', closefd=False, encoding='utf-8') as stream:
            metadata = json.load(stream)
    except (OSError, ValueError, TypeError):
        raise ShadowTransactionError('bundle_invalid') from None
    finally:
        os.close(fd)
    if not isinstance(metadata, dict):
        raise ShadowTransactionError('bundle_invalid')
    return metadata


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='Manage only the isolated DWS history shadow timer and units.'
    )
    commands = parser.add_subparsers(dest='command', required=True)
    for command in ('plan', 'apply'):
        child = commands.add_parser(command)
        child.add_argument('--with-shadow-listener', action='store_true', required=True)
        child.add_argument('--bundle', type=Path, required=True)
        child.add_argument('--trusted-metadata', type=Path, required=True)
        child.add_argument('--journal', type=Path, required=True)
    rollback_parser = commands.add_parser('rollback')
    rollback_parser.add_argument('--with-shadow-listener', action='store_true', required=True)
    rollback_parser.add_argument('--journal', type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == 'rollback':
            record = rollback_shadow_listener(args.journal, platform=ShadowSystemdPlatform())
            print(json.dumps({'status': record['status'], 'stage': 'complete'}))
            return 0
        metadata = _read_trusted_metadata(args.trusted_metadata)
        plan = plan_shadow_listener(args.bundle, metadata)
        _private_journal_parent(args.journal)
        if args.journal.exists() or args.journal.is_symlink():
            raise ShadowTransactionError('journal_exists')
        if args.command == 'plan':
            print(json.dumps({
                'status': 'preview',
                'stage': 'preflight',
                'commit': plan['commit'],
                'timer_next_run': _next_daily_trigger(datetime.now(SHANGHAI)).isoformat(),
                'units': [SERVICE_NAME, TIMER_NAME],
                'service_started': False,
            }))
            return 0
        record = apply_shadow_listener(
            plan,
            args.journal,
            platform=ShadowSystemdPlatform(),
            bundle_metadata=metadata,
        )
        print(json.dumps({
            'status': record['status'],
            'stage': record['stage'],
            'commit': record['commit'],
            'units': [SERVICE_NAME, TIMER_NAME],
            'service_started': False,
        }))
        return 0
    except ShadowTransactionError as exc:
        stage = 'rollback' if args.command == 'rollback' else exc.stage
        print(json.dumps({'status': 'error', 'stage': stage, 'reason': exc.reason}))
        return 2
    except Exception:
        print(json.dumps({'status': 'error', 'stage': 'transaction', 'reason': 'install_failed'}))
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
