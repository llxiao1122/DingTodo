#!/usr/bin/env python3
"""Shared durable polling state and the one-shot daily recovery entry point."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
import hashlib
import importlib.util
import fcntl
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Iterable

try:
    from event_lifecycle import validate_queued_todo_event
except ModuleNotFoundError as exc:
    # ``python -I listener_engine.py`` deliberately omits the script directory
    # from sys.path. Load only the adjacent, workspace-owned lifecycle module.
    if exc.name != "event_lifecycle":
        raise
    _lifecycle_path = Path(__file__).resolve().with_name("event_lifecycle.py")
    _lifecycle_spec = importlib.util.spec_from_file_location("_dingtodo_event_lifecycle", _lifecycle_path)
    if _lifecycle_spec is None or _lifecycle_spec.loader is None:
        raise RuntimeError("event_lifecycle_module_unavailable") from None
    _lifecycle_module = importlib.util.module_from_spec(_lifecycle_spec)
    _lifecycle_spec.loader.exec_module(_lifecycle_module)
    validate_queued_todo_event = _lifecycle_module.validate_queued_todo_event


try:
    from event_cli_contract import pi_startup_contract
except ModuleNotFoundError as exc:
    if exc.name != "event_cli_contract":
        raise
    _contract_path = Path(__file__).resolve().with_name("event_cli_contract.py")
    _contract_spec = importlib.util.spec_from_file_location("_dingtodo_event_cli_contract", _contract_path)
    if _contract_spec is None or _contract_spec.loader is None:
        raise RuntimeError("event_cli_contract_module_unavailable") from None
    _contract_module = importlib.util.module_from_spec(_contract_spec)
    _contract_spec.loader.exec_module(_contract_module)
    pi_startup_contract = _contract_module.pi_startup_contract


CHINA_TZ = timezone(timedelta(hours=8))
MAX_PENDING_HISTORY_EVENTS_PER_GROUP = 2000
HISTORY_EVENT_ID_RE = re.compile(r"[a-f0-9]{64}\Z")
HISTORY_EVENT_ERROR_CODES = frozenset({
    "history_event_message_id_missing",
    "history_event_time_missing",
    "history_event_time_invalid",
    "history_event_identity_mismatch",
    "history_event_queue_capacity_exceeded",
})
POLARDB_ROOT = Path(os.environ.get("HERMES_POLARDB_RUNTIME", "/PATH/TO/CONFIGURE/runtime/polardb"))
if str(POLARDB_ROOT) not in sys.path:
    sys.path.insert(0, str(POLARDB_ROOT))


class ScopeError(ValueError):
    """Authoritative configured group scope is missing or ambiguous."""


def _validate_group_ids(group_ids: Iterable[str]) -> tuple[str, ...]:
    try:
        values = tuple(group_ids)
    except TypeError:
        raise ScopeError("configured_group_scope_invalid") from None
    if (
        not values
        or any(not isinstance(value, str) or not value.strip() for value in values)
        or len(values) != len(set(values))
    ):
        raise ScopeError("configured_group_scope_invalid")
    return values


class StateError(RuntimeError):
    """Durable listener state is unreadable or unsafe; fail closed."""


_SAFE_LOG_STATS_COUNT_KEYS = frozenset({
    "received", "target_messages", "ignored", "review", "create", "errors",
    "external_todos_created", "ledger_writes", "unmatched_events",
    "semantic_fallback_calls", "semantic_fallback_succeeded", "semantic_fallback_failed",
})
_SAFE_LOG_RESOLVER_CODES = frozenset({
    'codex_invalid_response',
    'codex_missing_response_text',
    'codex_returned_non_json',
    'codex_runtime_failed',
    'codex_runtime_incomplete',
    'codex_runtime_initialization_failed',
    'date_role_candidate_invalid',
    'date_role_candidate_set_too_large',
    'date_role_candidates_invalid',
    'date_role_fallback_evidence_invalid',
    'date_role_fallback_identifiers_invalid',
    'date_role_fallback_keys_invalid',
    'date_role_fallback_schema_invalid',
    'date_role_invalid_response',
    'date_role_redaction_incomplete',
    'date_role_resolver_contract_only',
    'date_role_returned_non_json',
    'date_role_runtime_failed',
    'date_role_runtime_incomplete',
    'date_role_source_evidence_incomplete',
    'date_role_source_incomplete',
    'deepseek_invalid_response',
    'deepseek_transport_failed',
    'jev_api_key_unavailable',
    'jev_date_candidate_invalid',
    'jev_invalid_response',
    'jev_redaction_incomplete',
    'jev_transport_failed',
    'jev_v2_answer_schema_invalid',
    'jev_v2_candidate_invalid',
    'jev_v2_ineligible_plan',
    'jev_v2_policy_context_invalid',
    'jev_v2_probability_invalid',
    'jev_v2_source_incomplete',
    'jev_v2_source_invalid',
    'llm_cannot_override',
    'llm_command_failed',
    'llm_result_has_no_completion',
    'llm_result_must_be_object',
    'llm_returned_non_json',
    'semantic_fallback_business_candidate_incomplete',
    'semantic_fallback_business_candidate_invalid',
    'semantic_fallback_date_candidate_invalid',
    'semantic_fallback_due_candidate_missing',
    'semantic_fallback_due_key_invalid',
    'semantic_fallback_enum_invalid',
    'semantic_fallback_evidence_invalid',
    'semantic_fallback_match_invalid',
    'semantic_fallback_policy_context_invalid',
    'semantic_fallback_redaction_incomplete',
    'semantic_fallback_schema_invalid',
    'semantic_fallback_source_incomplete',
    'semantic_fallback_source_invalid',
    'semantic_fallback_title_incomplete',
    'semantic_fallback_title_invalid',
    'title_compiler_invalid_title',
    'title_compiler_replan_incomplete',
    'title_field_evidence_invalid',
    'title_field_invalid',
    'title_field_schema_invalid',
    'title_field_unredacted_or_placeholder',
    'title_redaction_incomplete',
    'title_returned_non_json',
    'title_runtime_failed',
    'title_runtime_incomplete',
    'title_source_incomplete',
})
_SAFE_LOG_RESOLVER_STAGES = frozenset({"transport", "schema", "validation"})
_SAFE_LOG_JEV_TRANSPORT_CATEGORIES = frozenset({
    "connection", "dns", "http_status", "network", "other", "timeout", "tls",
})

def safe_log(record: dict[str, Any]) -> None:
    """Emit only caller-constructed status fields; never serialize event/provider data."""
    safe: dict[str, Any] = {}
    statuses = {"listener_started", "listener_starting", "listener_ready", "subscriber_unavailable",
                "SMOKE_COMPLETE", "COMPLETED", "REVIEW", "SKIPPED", "IDLE", "DEFERRED",
                "UNKNOWN", "BLOCKED", "PARITY_UNAVAILABLE", "shadow_replay_gates_validated"}
    status = record.get("status")
    if isinstance(status, str) and status in statuses:
        safe["status"] = status
    for key in (
        "configured_groups", "ready_consumers", "blocked_consumers", "event_count", "pending_groups",
        "attempted_groups", "ready_markers", "failed_groups", "canceled_groups", "cleanup_pending",
    ):
        value = record.get(key)
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            safe[key] = value
    if isinstance(record.get("parity_observer_enabled"), bool):
        safe["parity_observer_enabled"] = record["parity_observer_enabled"]
    for key in (
        "shadow_read_only", "ledger_disabled", "external_writes_disabled",
        "todo_events_disabled", "judgment_enabled",
    ):
        if isinstance(record.get(key), bool):
            safe[key] = record[key]
    if isinstance(record.get("delivery_coverage"), str) and record.get("delivery_coverage") in {
        "unverified_by_ready_marker", "observed_events_only",
    }:
        safe["delivery_coverage"] = record["delivery_coverage"]
    reason = record.get("reason")
    if isinstance(reason, str) and re.fullmatch(r"[A-Za-z0-9_]{1,80}", reason):
        safe["reason"] = reason
    stats = record.get("stats")
    if isinstance(stats, dict):
        safe_stats: dict[str, Any] = {}
        for key in _SAFE_LOG_STATS_COUNT_KEYS:
            value = stats.get(key)
            if type(value) is int and value >= 0:
                safe_stats[key] = value
        raw_jev_errors = stats.get("jev_error_counts")
        if isinstance(raw_jev_errors, dict):
            safe_jev_errors: dict[str, dict[str, int]] = {}
            for code, stage_counts in raw_jev_errors.items():
                if code not in _SAFE_LOG_RESOLVER_CODES or not isinstance(stage_counts, dict):
                    continue
                safe_stages: dict[str, int] = {}
                for stage, count in stage_counts.items():
                    if stage in _SAFE_LOG_RESOLVER_STAGES and type(count) is int and count > 0:
                        safe_stages[stage] = count
                if safe_stages:
                    safe_jev_errors[code] = safe_stages
            if safe_jev_errors:
                safe_stats["jev_error_counts"] = safe_jev_errors
        raw_transport_counts = stats.get("jev_transport_error_counts")
        if isinstance(raw_transport_counts, dict):
            safe_transport_counts = {
                category: count
                for category, count in raw_transport_counts.items()
                if category in _SAFE_LOG_JEV_TRANSPORT_CATEGORIES and type(count) is int and count > 0
            }
            if safe_transport_counts:
                safe_stats["jev_transport_error_counts"] = safe_transport_counts
        if safe_stats:
            safe["stats"] = safe_stats
    print(json.dumps(safe, ensure_ascii=True, sort_keys=True), flush=True)


def _normalize_history_event_time(value: Any) -> str | None:
    if isinstance(value, bool) or value in (None, ""):
        return None
    try:
        if isinstance(value, (int, float)):
            timestamp = float(value)
            if not math.isfinite(timestamp) or timestamp <= 0:
                return None
            if timestamp > 100_000_000_000:
                timestamp /= 1000
            parsed = datetime.fromtimestamp(timestamp, tz=CHINA_TZ)
        elif isinstance(value, str):
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=CHINA_TZ)
            parsed = parsed.astimezone(CHINA_TZ)
        else:
            return None
    except (OverflowError, OSError, TypeError, ValueError):
        return None
    return parsed.isoformat()


def _history_event_hash(group_id: str, message_id: str) -> str:
    return hashlib.sha256(f"{group_id}\0{message_id}".encode("utf-8")).hexdigest()


def configured_group_ids(runtime: Any) -> tuple[str, ...]:
    """Return only authoritative ``todo_scan`` IDs; any scope defect blocks all."""
    if not isinstance(runtime, dict):
        raise ScopeError("runtime_config_unavailable")
    config = runtime.get("config") if isinstance(runtime.get("config"), dict) else runtime
    rows = config.get("config_group") if isinstance(config, dict) else None
    if not isinstance(rows, list):
        raise ScopeError("configured_group_scope_unavailable")
    if any(not isinstance(row, dict) for row in rows):
        raise ScopeError("configured_group_row_invalid")
    scoped = [row for row in rows if str(row.get("purpose") or "") == "todo_scan"]
    if not scoped:
        raise ScopeError("configured_group_scope_empty")
    ids: list[str] = []
    for row in scoped:
        value = row.get("conversation_id")
        if not isinstance(value, str) or not value.strip():
            raise ScopeError("configured_conversation_ids_missing")
        ids.append(value)
    if len(ids) != len(set(ids)):
        raise ScopeError("configured_conversation_ids_ambiguous")
    return tuple(ids)


def load_configured_group_ids(adapter: Any) -> tuple[str, ...]:
    """Read the authoritative config once, failing closed on adapter errors."""
    try:
        runtime = adapter.query({"view": "runtime_config"})
    except Exception:
        raise ScopeError("runtime_config_unavailable") from None
    return configured_group_ids(runtime)


def _secure_state_dir(path: Path) -> Path:
    if path.is_symlink():
        raise StateError("state_directory_invalid")
    try:
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
    except OSError:
        raise StateError("state_directory_unavailable") from None
    if path.is_symlink():
        raise StateError("state_directory_invalid")
    try:
        path.chmod(0o700)
    except OSError:
        raise StateError("state_directory_permissions_unavailable") from None
    if not path.is_dir() or path.is_symlink():
        raise StateError("state_directory_invalid")
    return path


def _read_json_file(path: Path, empty: dict[str, Any]) -> dict[str, Any]:
    try:
        if path.is_symlink():
            raise StateError("state_file_symlink_rejected")
        with path.open("r", encoding="utf-8") as stream:
            payload = json.load(stream)
    except FileNotFoundError:
        return empty
    except StateError:
        raise
    except (OSError, UnicodeError, json.JSONDecodeError):
        raise StateError("state_file_unreadable") from None
    if not isinstance(payload, dict):
        raise StateError("state_file_invalid")
    return payload


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    tmp_path: str | None = None
    try:
        fd, tmp_path = tempfile.mkstemp(prefix=".listener-state-", dir=path.parent)
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(payload, stream, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp_path, path)
        tmp_path = None
        dir_fd = os.open(path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except OSError:
        raise StateError("state_write_failed") from None
    finally:
        if tmp_path:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass


@contextmanager
def _file_lock(path: Path):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        fd = os.open(path, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
        os.fchmod(fd, 0o600)
    except OSError:
        raise StateError("lock_file_unavailable") from None
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


class AtomicPendingState:
    """0600 atomic pending generations under an explicitly supplied 0700 dir."""

    MAX_COMPLETED_TODO_EVENTS = 2000

    def __init__(self, state_dir: str | Path):
        self.state_dir = _secure_state_dir(Path(state_dir))
        self.path = self.state_dir / "pending.json"
        self.history_path = self.state_dir / "history-event-replay.json"
        self.lock_path = self.state_dir / "pending.lock"
        with _file_lock(self.lock_path):
            self._load_unlocked()

    def _load_unlocked(self) -> tuple[int, dict[str, int]]:
        payload = _read_json_file(self.path, {"version": 1, "generation": 0, "pending": {}})
        pending = payload.get("pending")
        generation = payload.get("generation")
        if (
            payload.get("version") != 1
            or isinstance(generation, bool)
            or not isinstance(generation, int)
            or generation < 0
            or not isinstance(pending, dict)
        ):
            raise StateError("state_file_invalid")
        normalized: dict[str, int] = {}
        for group_id, value in pending.items():
            if (
                not isinstance(group_id, str)
                or not group_id
                or isinstance(value, bool)
                or not isinstance(value, int)
                or value < 1
                or value > generation
            ):
                raise StateError("state_file_invalid")
            normalized[group_id] = value
        self._load_todo_events_unlocked(payload)
        return generation, normalized

    @staticmethod
    def _load_todo_events_unlocked(
        payload: dict[str, Any],
    ) -> tuple[dict[str, dict[str, str]], dict[str, dict[str, str]]]:
        pending = payload.get("pending_todo_events", {})
        completed = payload.get("completed_todo_events", {})
        if not isinstance(pending, dict) or not isinstance(completed, dict):
            raise StateError("todo_event_state_invalid")
        result: list[dict[str, dict[str, str]]] = []
        for section in (pending, completed):
            normalized: dict[str, dict[str, str]] = {}
            for event_id, value in section.items():
                try:
                    event = validate_queued_todo_event(value)
                except (TypeError, ValueError):
                    raise StateError("todo_event_state_invalid") from None
                if not isinstance(event_id, str) or event_id != event["event_id"]:
                    raise StateError("todo_event_state_invalid")
                normalized[event_id] = event
            result.append(normalized)
        if set(result[0]).intersection(result[1]):
            raise StateError("todo_event_state_invalid")
        return result[0], result[1]

    def _todo_event_sections_unlocked(self) -> tuple[dict[str, dict[str, str]], dict[str, dict[str, str]]]:
        payload = _read_json_file(self.path, {"version": 1, "generation": 0, "pending": {}})
        if payload.get("version") != 1:
            raise StateError("todo_event_state_invalid")
        return self._load_todo_events_unlocked(payload)

    @staticmethod
    def _load_history_event_sections_unlocked(
        payload: dict[str, Any],
    ) -> tuple[dict[str, dict[str, dict[str, str]]], dict[str, list[str]]]:
        pending = payload.get("pending_history_events", {})
        errors = payload.get("pending_history_event_errors", {})
        if not isinstance(pending, dict) or not isinstance(errors, dict):
            raise StateError("history_event_state_invalid")
        normalized_pending: dict[str, dict[str, dict[str, str]]] = {}
        for group_id, events in pending.items():
            if not isinstance(group_id, str) or not group_id or not isinstance(events, dict):
                raise StateError("history_event_state_invalid")
            if len(events) > MAX_PENDING_HISTORY_EVENTS_PER_GROUP:
                raise StateError("history_event_state_invalid")
            normalized_events: dict[str, dict[str, str]] = {}
            for event_hash, event in events.items():
                event_time = event.get("event_time") if isinstance(event, dict) else None
                normalized_time = _normalize_history_event_time(event_time)
                if (
                    not isinstance(event_hash, str)
                    or not HISTORY_EVENT_ID_RE.fullmatch(event_hash)
                    or normalized_time is None
                    or normalized_time != event_time
                    or set(event) != {"event_time"}
                ):
                    raise StateError("history_event_state_invalid")
                normalized_events[event_hash] = {"event_time": normalized_time}
            normalized_pending[group_id] = normalized_events
        normalized_errors: dict[str, list[str]] = {}
        for group_id, reasons in errors.items():
            if (
                not isinstance(group_id, str)
                or not group_id
                or not isinstance(reasons, list)
                or len(reasons) > len(HISTORY_EVENT_ERROR_CODES)
                or any(not isinstance(reason, str) or reason not in HISTORY_EVENT_ERROR_CODES for reason in reasons)
                or len(set(reasons)) != len(reasons)
            ):
                raise StateError("history_event_state_invalid")
            normalized_errors[group_id] = list(reasons)
        return normalized_pending, normalized_errors

    def _history_event_sections_unlocked(
        self,
    ) -> tuple[dict[str, dict[str, dict[str, str]]], dict[str, list[str]]]:
        if self.history_path.exists():
            if self.history_path.is_symlink():
                raise StateError("history_event_state_symlink_rejected")
            try:
                self.history_path.chmod(0o600)
            except OSError:
                raise StateError("history_event_state_permissions_unavailable") from None
        payload = _read_json_file(
            self.history_path,
            {"version": 1, "pending": {}, "errors": {}},
        )
        if payload.get("version") != 1 or set(payload) != {"version", "pending", "errors"}:
            raise StateError("history_event_state_invalid")
        return self._load_history_event_sections_unlocked({
            "pending_history_events": payload.get("pending"),
            "pending_history_event_errors": payload.get("errors"),
        })

    def _save_history_event_sections_unlocked(
        self,
        pending: dict[str, dict[str, dict[str, str]]],
        errors: dict[str, list[str]],
    ) -> None:
        _atomic_write_json(self.history_path, {
            "version": 1,
            "pending": pending,
            "errors": errors,
        })

    def _save_unlocked(
        self,
        generation: int,
        pending: dict[str, int],
        pending_todo_events: dict[str, dict[str, str]] | None = None,
        completed_todo_events: dict[str, dict[str, str]] | None = None,
    ) -> None:
        if pending_todo_events is None or completed_todo_events is None:
            old_pending, old_completed = self._todo_event_sections_unlocked()
            pending_todo_events = old_pending if pending_todo_events is None else pending_todo_events
            completed_todo_events = old_completed if completed_todo_events is None else completed_todo_events
        payload: dict[str, Any] = {"version": 1, "generation": generation, "pending": pending}
        if pending_todo_events:
            payload["pending_todo_events"] = pending_todo_events
        if completed_todo_events:
            payload["completed_todo_events"] = completed_todo_events
        _atomic_write_json(self.path, payload)

    def snapshot(self) -> dict[str, int]:
        with _file_lock(self.lock_path):
            return self._load_unlocked()[1]

    def notify(self, group_id: str) -> int:
        if not isinstance(group_id, str) or not group_id:
            raise ValueError("group_id_required")
        with _file_lock(self.lock_path):
            generation, pending = self._load_unlocked()
            generation += 1
            pending[group_id] = generation
            self._save_unlocked(generation, pending)
            return generation

    def notify_history_event(self, group_id: str, message_id: str, event_time: Any) -> int:
        if not isinstance(group_id, str) or not group_id:
            raise ValueError("group_id_required")
        if not isinstance(message_id, str) or not message_id.strip():
            raise ValueError("message_id_required")
        normalized_time = _normalize_history_event_time(event_time)
        if normalized_time is None:
            raise ValueError("event_time_invalid")
        event_hash = _history_event_hash(group_id, message_id.strip())
        with _file_lock(self.lock_path):
            generation, pending = self._load_unlocked()
            pending_events, pending_errors = self._history_event_sections_unlocked()
            group_events = pending_events.setdefault(group_id, {})
            prior = group_events.get(event_hash)
            event = {"event_time": normalized_time}
            if prior is not None and prior != event:
                raise StateError("history_event_identity_conflict")
            if prior is None and len(group_events) >= MAX_PENDING_HISTORY_EVENTS_PER_GROUP:
                pending_errors[group_id] = sorted(
                    set(pending_errors.get(group_id, [])) | {"history_event_queue_capacity_exceeded"}
                )
            else:
                group_events[event_hash] = event
            self._save_history_event_sections_unlocked(pending_events, pending_errors)
            generation += 1
            pending[group_id] = generation
            self._save_unlocked(generation, pending)
            return generation

    def notify_history_event_error(self, group_id: str, reason: str) -> int:
        if not isinstance(group_id, str) or not group_id:
            raise ValueError("group_id_required")
        if reason not in HISTORY_EVENT_ERROR_CODES:
            raise ValueError("history_event_error_invalid")
        with _file_lock(self.lock_path):
            generation, pending = self._load_unlocked()
            pending_events, pending_errors = self._history_event_sections_unlocked()
            pending_errors[group_id] = sorted(set(pending_errors.get(group_id, [])) | {reason})
            self._save_history_event_sections_unlocked(pending_events, pending_errors)
            generation += 1
            pending[group_id] = generation
            self._save_unlocked(generation, pending)
            return generation

    def history_event_snapshot(self) -> dict[str, dict[str, dict[str, str]]]:
        with _file_lock(self.lock_path):
            pending, _errors = self._history_event_sections_unlocked()
            return {group: {key: dict(value) for key, value in events.items()} for group, events in pending.items()}

    def history_event_errors_snapshot(self) -> dict[str, list[str]]:
        with _file_lock(self.lock_path):
            _pending, errors = self._history_event_sections_unlocked()
            return {group: list(reasons) for group, reasons in errors.items()}

    def acknowledge_history_events(
        self,
        snapshot: dict[str, dict[str, dict[str, str]]],
        error_snapshot: dict[str, list[str]],
    ) -> None:
        with _file_lock(self.lock_path):
            self._load_unlocked()
            pending, errors = self._history_event_sections_unlocked()
            changed = False
            for group_id, events in snapshot.items():
                current = pending.get(group_id, {})
                for event_hash, event in events.items():
                    if current.get(event_hash) == event:
                        del current[event_hash]
                        changed = True
                if not current and group_id in pending:
                    del pending[group_id]
            for group_id, reasons in error_snapshot.items():
                current_reasons = errors.get(group_id, [])
                retained = [reason for reason in current_reasons if reason not in reasons]
                if retained != current_reasons:
                    changed = True
                    if retained:
                        errors[group_id] = retained
                    else:
                        errors.pop(group_id, None)
            if changed:
                self._save_history_event_sections_unlocked(pending, errors)

    def ensure_pending(self, group_ids: Iterable[str]) -> None:
        with _file_lock(self.lock_path):
            generation, pending = self._load_unlocked()
            changed = False
            for group_id in group_ids:
                if group_id not in pending:
                    generation += 1
                    pending[group_id] = generation
                    changed = True
            if changed:
                self._save_unlocked(generation, pending)

    def force_pending(self, group_ids: Iterable[str]) -> None:
        """Create a fresh durable generation for each group at recovery boundaries."""
        with _file_lock(self.lock_path):
            generation, pending = self._load_unlocked()
            for group_id in group_ids:
                generation += 1
                pending[group_id] = generation
            self._save_unlocked(generation, pending)

    def retain_scope(self, group_ids: Iterable[str]) -> None:
        allowed = set(group_ids)
        with _file_lock(self.lock_path):
            generation, pending = self._load_unlocked()
            pending_history, history_errors = self._history_event_sections_unlocked()
            scoped = {key: value for key, value in pending.items() if key in allowed}
            scoped_history = {key: value for key, value in pending_history.items() if key in allowed}
            scoped_errors = {key: value for key, value in history_errors.items() if key in allowed}
            if scoped_history != pending_history or scoped_errors != history_errors:
                self._save_history_event_sections_unlocked(scoped_history, scoped_errors)
            if scoped != pending:
                self._save_unlocked(generation, scoped)

    def acknowledge(self, snapshot: dict[str, int]) -> None:
        with _file_lock(self.lock_path):
            generation, pending = self._load_unlocked()
            for group_id, seen_generation in snapshot.items():
                if pending.get(group_id) == seen_generation:
                    del pending[group_id]
            self._save_unlocked(generation, pending)

    def enqueue_todo_event(self, event: dict[str, Any]) -> bool:
        normalized = validate_queued_todo_event(event)
        with _file_lock(self.lock_path):
            generation, pending_groups = self._load_unlocked()
            pending_events, completed_events = self._todo_event_sections_unlocked()
            event_id = normalized["event_id"]
            if event_id in completed_events:
                if completed_events[event_id] != normalized:
                    raise StateError("todo_event_identity_conflict")
                return False
            prior = pending_events.get(event_id)
            if prior is not None:
                if prior != normalized:
                    raise StateError("todo_event_identity_conflict")
                return False
            pending_events[event_id] = normalized
            self._save_unlocked(generation + 1, pending_groups, pending_events, completed_events)
            return True

    def task_event_snapshot(self) -> dict[str, dict[str, str]]:
        with _file_lock(self.lock_path):
            pending, _completed = self._todo_event_sections_unlocked()
            return {key: dict(value) for key, value in pending.items()}

    def acknowledge_task_events(self, snapshot: dict[str, dict[str, str]]) -> None:
        with _file_lock(self.lock_path):
            generation, pending_groups = self._load_unlocked()
            pending, completed = self._todo_event_sections_unlocked()
            changed = False
            for event_id, event in snapshot.items():
                if pending.get(event_id) == event:
                    del pending[event_id]
                    completed[event_id] = dict(event)
                    changed = True
            if changed:
                while len(completed) > self.MAX_COMPLETED_TODO_EVENTS:
                    completed.pop(next(iter(completed)))
                self._save_unlocked(generation, pending_groups, pending, completed)

    def completed_task_event(self, event_id: str) -> bool:
        with _file_lock(self.lock_path):
            _pending, completed = self._todo_event_sections_unlocked()
            return event_id in completed


class WorkLock:
    """Exclusive advisory lock shared by listener, opening wake and recovery."""

    def __init__(self, path: str | Path, *, cancel_event: threading.Event | None = None,
                 retry_interval: float = 0.1):
        self.path = Path(path)
        self.cancel_event = cancel_event
        self.retry_interval = max(0.01, float(retry_interval))
        self._context: Any = None
        self._fd: int | None = None

    def __enter__(self) -> "WorkLock":
        if self.cancel_event is None:
            self._context = _file_lock(self.path)
            self._context.__enter__()
            return self

        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            fd = os.open(
                self.path,
                os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0),
                0o600,
            )
            os.fchmod(fd, 0o600)
        except OSError:
            raise StateError("lock_file_unavailable") from None
        try:
            while True:
                if self.cancel_event.is_set():
                    raise WorkLockCancelled("work_lock_canceled")
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    self._fd = fd
                    break
                except BlockingIOError:
                    self.cancel_event.wait(self.retry_interval)
        except BaseException:
            os.close(fd)
            raise
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        if self._context is not None:
            self._context.__exit__(exc_type, exc, traceback)
            self._context = None
        elif self._fd is not None:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
            finally:
                os.close(self._fd)
                self._fd = None


class WorkLockCancelled(RuntimeError):
    """A stop request arrived while waiting for the shared work lock."""


def validate_replay_completion(status: Any, reason: Any, history_pending: bool, replay_complete: Any) -> tuple[Any, Any]:
    """Do not acknowledge pending history unless completion was explicitly verified."""
    if status == "COMPLETED" and history_pending and replay_complete is not True:
        return "REVIEW", "history_replay_unverified"
    return status, reason


class CatchupCoordinator:
    """Serialize history work and acknowledge replay hints only for ledger-backed production."""

    def __init__(self, state: AtomicPendingState, runner: Callable[[], Any], lock_path: str | Path,
                 now: Callable[[], float] | None = None, *, mode: str = "shadow",
                 write_ledger: bool = False):
        self.state = state
        self.runner = runner
        self.lock_path = Path(lock_path)
        self.now = now or time.time
        self.ack_replay_hints = mode == "production" and bool(write_ledger)
        self.failures = 0
        self.retry_not_before = 0.0

    def run_once(self, *, force: bool = False) -> dict[str, Any]:
        with WorkLock(self.lock_path):
            worker_guard = self.state.state_dir / "worker-outcome-unverified.json"
            if worker_guard.exists():
                return {"status": "REVIEW", "reason": "worker_outcome_unverified", "superseded": False,
                        "pending_groups": len(self.state.snapshot())}
            snapshot = self.state.snapshot()
            todo_snapshot = self.state.task_event_snapshot()
            history_snapshot = self.state.history_event_snapshot()
            history_error_snapshot = self.state.history_event_errors_snapshot()
            history_pending = any(history_snapshot.values()) or any(history_error_snapshot.values())
            if not snapshot and not todo_snapshot and not history_pending:
                return {"status": "IDLE", "superseded": False}
            current_time = self.now()
            if not force and current_time < self.retry_not_before:
                return {"status": "DEFERRED", "reason": "worker_backoff", "superseded": False,
                        "pending_groups": len(snapshot)}
            raw_result = None
            _atomic_write_json(worker_guard, {"version": 1, "state": "running"})
            try:
                raw_result = None
                raw_result = self.runner()
            except Exception as exc:
                result_status = "REVIEW"
                result_code = "worker_error_" + type(exc).__name__
            else:
                result_status = (
                    str(raw_result.get("status") or "UNKNOWN")
                    if isinstance(raw_result, dict) else "UNKNOWN"
                )
                result_code = str(raw_result.get("reason") or "") if isinstance(raw_result, dict) else ""
            history_replay_complete = (
                isinstance(raw_result, dict)
                and raw_result.get("history_replay_complete") is True
            )
            result_status, result_code = validate_replay_completion(
                result_status, result_code, history_pending, history_replay_complete,
            )
            worker_safely_finished = isinstance(raw_result, dict) and (
                result_status in {"COMPLETED", "SKIPPED", "IDLE", "DEFERRED"}
                or (result_status == "REVIEW" and result_code == "history_not_complete_or_valid")
            )
            if result_status == "COMPLETED":
                self.state.acknowledge(snapshot)
                self.state.acknowledge_task_events(todo_snapshot)
                if history_pending and self.ack_replay_hints:
                    self.state.acknowledge_history_events(history_snapshot, history_error_snapshot)
                self.failures = 0
                self.retry_not_before = 0.0
            elif result_status not in {"SKIPPED", "IDLE", "DEFERRED"}:
                self.failures += 1
                self.retry_not_before = self.now() + min(60 * (2 ** min(self.failures - 1, 4)), 900)
            latest = self.state.snapshot()
            latest_todo = self.state.task_event_snapshot()
            latest_history = self.state.history_event_snapshot()
            latest_history_errors = self.state.history_event_errors_snapshot()
            superseded = (
                any(latest.get(key, 0) > value for key, value in snapshot.items())
                or any(latest_todo.get(key) != value for key, value in todo_snapshot.items())
                or any(key not in todo_snapshot for key in latest_todo)
                or any(
                    key in latest_history and latest_history[key] != value
                    for key, value in history_snapshot.items()
                )
                or any(key not in history_snapshot for key in latest_history)
                or any(
                    key in latest_history_errors and latest_history_errors[key] != value
                    for key, value in history_error_snapshot.items()
                )
                or any(key not in history_error_snapshot for key in latest_history_errors)
            )
            safe_reason = ""
            if re.fullmatch(r"[A-Za-z0-9_]{1,80}", result_code):
                safe_reason = result_code
            if worker_safely_finished:
                worker_guard.unlink()
            return {
                "status": result_status,
                "reason": safe_reason,
                "superseded": superseded,
                "pending_groups": len(latest),
            }

    def run_burst(self, max_passes: int = 2) -> list[dict[str, Any]]:
        """Run immediate follow-up passes only when a newer durable trigger arrived."""
        results = []
        force = False
        for _ in range(max(1, int(max_passes))):
            result = self.run_once(force=force)
            results.append(result)
            if result["status"] != "COMPLETED" or not result["superseded"]:
                break
            force = True
        return results


def run_worker_subprocess(argv: list[str], *, timeout: float = 1800.0,
                          cancel_event: threading.Event | None = None) -> dict[str, Any]:
    """Capture worker output and expose only a small result; never log its payload."""
    try:
        process = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                   text=True, close_fds=True, start_new_session=True)
    except OSError as exc:
        return {"status": "REVIEW", "reason": "worker_start_failed_" + type(exc).__name__}
    deadline = time.monotonic() + timeout
    cancelled = False
    stdout = None
    finished = False
    while True:
        if cancel_event is not None and cancel_event.is_set():
            cancelled = True
            break
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            stdout, _stderr = process.communicate(timeout=min(0.25, remaining))
            finished = True
            break
        except subprocess.TimeoutExpired:
            continue
    if not finished:
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            process.communicate(timeout=5.0)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                process.communicate(timeout=5.0)
            except subprocess.TimeoutExpired:
                for pipe in (process.stdout, process.stderr):
                    if pipe is not None:
                        pipe.close()
                return {"status": "REVIEW", "reason": "worker_cleanup_unverified"}
        return {"status": "REVIEW", "reason": "worker_cancelled" if cancelled else "worker_timeout"}
    try:
        payload = json.loads(stdout or "")
    except (json.JSONDecodeError, TypeError):
        return {"status": "REVIEW", "reason": "worker_result_invalid"}
    if not isinstance(payload, dict):
        return {"status": "REVIEW", "reason": "worker_result_invalid"}
    allowed = {"status", "reason", "messages", "writes", "groups_attempted", "groups_complete",
               "external_todos_created", "group_messages_sent", "history_replay_complete"}
    result = {key: payload[key] for key in allowed if key in payload}
    if "history_replay_complete" in result and not isinstance(result["history_replay_complete"], bool):
        result.pop("history_replay_complete", None)
    if process.returncode != 0 and result.get("status") != "REVIEW":
        result["status"] = "REVIEW"
        result["reason"] = "worker_exit_status_nonzero"
    return result


def run_daily_recovery(*, state: AtomicPendingState, scope_loader: Callable[[], Iterable[str]],
                       coordinator: CatchupCoordinator, force: bool = False,
                       recovery_date: date | None = None) -> dict[str, Any]:
    """Record successful recovery separately from attempts with uncertain effects."""
    group_ids = _validate_group_ids(scope_loader())
    run_date = recovery_date or datetime.now(CHINA_TZ).date()
    today = run_date.isoformat()
    recovery_lock = state.state_dir / "daily-recovery.lock"
    recovery_record = state.state_dir / "daily-recovery.json"
    with _file_lock(recovery_lock):
        payload = _read_json_file(recovery_record, {"version": 2, "date": "", "state": ""})
        if payload.get("version") == 1 and isinstance(payload.get("last_run_date"), str):
            old_date = payload["last_run_date"]
            payload = {"version": 2, "date": old_date, "state": "uncertain" if old_date == today else ""}
        if (payload.get("version") != 2 or not isinstance(payload.get("date"), str)
                or payload.get("state") not in {"", "running", "complete", "retry_safe", "uncertain"}):
            raise StateError("daily_recovery_state_invalid")
        if not force and payload["state"] in {"running", "uncertain"}:
            return {"status": "REVIEW", "reason": "daily_recovery_outcome_unverified", "recovery_date": today,
                    "pending_groups": len(state.snapshot())}
        if not force and payload["date"] == today and payload["state"] == "complete":
            return {"status": "SKIPPED", "reason": "daily_recovery_already_run", "recovery_date": today,
                    "pending_groups": len(state.snapshot())}
        state.force_pending(group_ids)
        _atomic_write_json(recovery_record, {"version": 2, "date": today, "state": "running"})
        results = coordinator.run_burst()
        result = results[-1] if results else {"status": "IDLE", "pending_groups": len(state.snapshot())}
        if ((result.get("status") == "COMPLETED" and not result.get("superseded"))
                or (result.get("status") == "SKIPPED" and result.get("reason") == "calendar_gate_closed")):
            final_state = "complete"
        elif (len(results) == 1 and result.get("status") == "REVIEW"
              and result.get("reason") == "history_not_complete_or_valid"):
            # Business processing has not started; parity observation may have been updated.
            final_state = "retry_safe"
        else:
            final_state = "uncertain"
        if result.get("status") == "SKIPPED" and result.get("reason") == "outside_execution_window":
            final_state = "retry_safe"
            result = {**result, "status": "REVIEW", "reason": "daily_recovery_window_missed"}
        _atomic_write_json(recovery_record, {"version": 2, "date": today, "state": final_state})
        return {**result, "recovery_date": today}


def _argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Daily history recovery; history stays in the scan runtime")
    parser.add_argument("--state-dir", required=True, help="private durable state directory")
    parser.add_argument("--recover-once", action="store_true", help="perform one daily recovery catchup")
    parser.add_argument("--force-recovery", action="store_true", help="explicitly rerun today's recovery")
    parser.add_argument("--mode", choices=("shadow", "test", "production"), default="shadow")
    parser.add_argument("--write-ledger", action="store_true")
    parser.add_argument("--allow-external-writes", action="store_true")
    parser.add_argument("--llm-jev", action="store_true")
    parser.add_argument("--jev-v2-policy", action="store_true")
    parser.add_argument("--terra-v2-policy", action="store_true")
    parser.add_argument("--pi-judgment", action="store_true")
    parser.add_argument("--semantic-fallback", action="store_true")
    parser.add_argument("--title-fields", action="store_true")
    parser.add_argument("--date-role-fallback", action="store_true")
    parser.add_argument("--supervised-rollout", action="store_true")
    parser.add_argument("--not-before", metavar="RFC3339+08:00")
    parser.add_argument("--resource-dir", default="/PATH/TO/CONFIGURE/resources/events")
    return parser


def _worker_argv(args: argparse.Namespace, pending_event_state_dir: str | Path | None = None) -> list[str]:
    script = Path(__file__).resolve().with_name("event_scan_runtime.py")
    argv = [sys.executable, str(script), "--once", "--summary-only", "--mode", args.mode]
    for flag, enabled in (
        ("--write-ledger", args.write_ledger), ("--allow-external-writes", args.allow_external_writes),
        ("--llm-jev", args.llm_jev), ("--jev-v2-policy", args.jev_v2_policy),
        ("--terra-v2-policy", getattr(args, "terra_v2_policy", False)),
        ("--pi-judgment", getattr(args, "pi_judgment", False)),
        ("--semantic-fallback", args.semantic_fallback), ("--title-fields", args.title_fields),
        ("--date-role-fallback", args.date_role_fallback), ("--supervised-rollout", args.supervised_rollout),
    ):
        if enabled:
            argv.append(flag)
    if args.not_before:
        argv.extend(("--not-before", args.not_before))
    if pending_event_state_dir is not None:
        argv.extend(("--pending-event-state-dir", str(pending_event_state_dir)))
    argv.extend(("--resource-dir", args.resource_dir))
    if args.recover_once:
        argv.append("--daily-recovery")
    return argv


def main(argv: list[str] | None = None) -> int:
    args = _argument_parser().parse_args(argv)
    if args.allow_external_writes and (args.mode != "production" or not args.write_ledger):
        _argument_parser().error("external writes require production mode and --write-ledger")
    policy_resolvers = sum(bool(value) for value in (
        args.llm_jev, args.jev_v2_policy, getattr(args, "terra_v2_policy", False),
    ))
    if policy_resolvers > 1:
        _argument_parser().error(
            "--llm-jev, --jev-v2-policy, and --terra-v2-policy are mutually exclusive"
        )
    policy_enabled = bool(args.jev_v2_policy or getattr(args, "terra_v2_policy", False))
    native_fallbacks = any((args.semantic_fallback, args.title_fields, args.date_role_fallback))
    resolver_flags = any((args.llm_jev, policy_enabled, native_fallbacks))
    if args.pi_judgment and (not pi_startup_contract(
        production=args.mode == 'production', write_ledger=bool(args.write_ledger),
        external_writes=bool(args.allow_external_writes), has_cutoff=bool(args.not_before),
        legacy_semantics=bool(resolver_flags or args.supervised_rollout),
    )):
        _argument_parser().error('--pi-judgment requires a fresh cutoff and durable execution without legacy semantics')
    if native_fallbacks and not policy_enabled:
        _argument_parser().error("native fallback flags require --jev-v2-policy or --terra-v2-policy")
    if args.supervised_rollout and (args.mode != "production" or not policy_enabled or not native_fallbacks):
        _argument_parser().error("--supervised-rollout requires production policy resolver and a native fallback")
    if args.mode == "production" and native_fallbacks and not args.supervised_rollout:
        _argument_parser().error("production native fallbacks require --supervised-rollout")
    if args.mode == "shadow" and resolver_flags:
        _argument_parser().error("shadow recovery does not enable resolvers")
    if args.mode != "shadow" and resolver_flags and not args.write_ledger:
        _argument_parser().error("non-shadow resolver flags require --write-ledger")
    if args.force_recovery and not args.recover_once:
        _argument_parser().error("--force-recovery requires --recover-once")
    if not args.recover_once:
        _argument_parser().error("--recover-once is required; use polling_resident.py for polling")

    # Runtime adapters are imported only in the explicitly invoked operational CLI.
    from workflows.polardb_work_adapter.query import WorkQueryAdapter

    state = AtomicPendingState(args.state_dir)
    adapter = WorkQueryAdapter()
    scope_loader = lambda: load_configured_group_ids(adapter)
    if args.recover_once:
        cancel = threading.Event()
        previous_handlers: dict[int, Any] = {}
        for sig in (signal.SIGTERM, signal.SIGINT):
            previous_handlers[sig] = signal.signal(sig, lambda _signum, _frame: cancel.set())
        runner = lambda: run_worker_subprocess(
            _worker_argv(args, pending_event_state_dir=args.state_dir), cancel_event=cancel
        )
        coordinator = CatchupCoordinator(
            state, runner, Path(args.state_dir) / "work.lock",
            mode=args.mode, write_ledger=args.write_ledger,
        )
        try:
            safe = run_daily_recovery(
                state=state, scope_loader=scope_loader, coordinator=coordinator,
                force=args.force_recovery,
            )
        except (ScopeError, StateError) as exc:
            safe_log({"status": "BLOCKED", "reason": str(exc)})
            return 2
        finally:
            for sig, handler in previous_handlers.items():
                signal.signal(sig, handler)
        safe_log({"status": str(safe.get("status") or "UNKNOWN"),
                  "reason": str(safe.get("reason") or ""),
                  "pending_groups": len(state.snapshot())})
        return 0 if safe.get("status") in {"COMPLETED", "SKIPPED"} else 2



if __name__ == "__main__":
    raise SystemExit(main())
