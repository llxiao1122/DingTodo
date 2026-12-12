#!/usr/bin/env python3
"""Single-shot historical poller for the local DingTalk auto-todo workflow.

The default mode is shadow and reads configured group history once per run.
Ledger writes and external todo writes require separate explicit flags.
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import math
import os
import re
import stat
import unicodedata
from pathlib import Path
import sys
from typing import Any, Callable, Iterable, Sequence

SCRIPT_DIRECTORY = Path(__file__).resolve().parent
if str(SCRIPT_DIRECTORY) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIRECTORY))

POLARDB_ROOT = Path(os.environ.get("HERMES_POLARDB_RUNTIME", "/PATH/TO/CONFIGURE/runtime/polardb"))
if str(POLARDB_ROOT) not in sys.path:
    sys.path.insert(0, str(POLARDB_ROOT))

from workflows.polardb_work_adapter.query import WorkQueryAdapter  # noqa: E402
sys.path.insert(0, str(SCRIPT_DIRECTORY / 'writer_candidate'))
from polardb_work_writer.writer import WorkWriter  # noqa: E402

from dingtalk_reader import DingTalkReader, parse_not_before  # noqa: E402
from assignment_policy import persistable_assignment_audit  # noqa: E402
from business_dedupe import BusinessCandidateError, candidate_matches_business  # noqa: E402
from composite_tasks import (  # noqa: E402
    CONTRACT_VERSION as CHILD_ACTION_CONTRACT_VERSION,
    detect_composite_candidate,
    prepare_child_components,
    run_durable_child_actions,
)
from event_summary import _SAFE_JEV_TRANSPORT_CATEGORIES, _SAFE_RESOLVER_CODES, summary_result
from event_lifecycle import sync_todo_lifecycle_events, validate_queued_todo_event  # noqa: E402
from event_cli_contract import pi_startup_contract, validate_history_options  # noqa: E402
from event_scan_helpers import (  # noqa: E402
    should_process_group, _local_datetime, _possible_cross_group_repeat, _max_cursor,
)
from event_normalization import (  # noqa: E402
    EventFormatError, _as_text, _strip_untrusted_private_flags,
    _sender_name, _find_message_object, normalize_event, dedupe_events,
)
from deadline_clarifications import DeadlineClarification, load_deadline_clarification  # noqa: E402
from dws_adapter import DwsClient, DwsError, verify_todo  # noqa: E402
from dws_parity import DwsParityError, DwsParityLedger  # noqa: E402
from todo_execution import (  # noqa: E402
    add_verified_source_comment,
    create_claimed_task,
)
from live_runner import (  # noqa: E402
    calendar_gate,
    build_planner_config,
    group_specs,
    read_all,
    within_execution_window,
)
from runner import plan_batch  # noqa: E402
from review_wakeup import is_new_review, wake_review_scheduler  # noqa: E402
from routing import (  # noqa: E402
    ACTION_TERMS,
    CONTEXTUAL_FOLLOWUP_VERIFIED_TOKEN,
    LOCAL_WORKGROUP_SOURCE_GROUPS,
    WORKGROUP_COVERAGE_TERMS,
    _at_names,
    _has_all_scope_mention,
    _self_assignment,
    build_source_comment,
    extract_due_candidates,
    has_competing_assessment_cutoff,
    infer_semantic_context,
    parse_due_date,
)


CHINA_TZ = timezone(timedelta(hours=8))
def configure_writer_environment() -> None:
    os.environ.setdefault("HERMES_WORK_WRITER_ENV", "/PATH/TO/CONFIGURE/config/work.env")


COMPLETE_DWS_PAGE_ORDER = "complete_dws_chronological_page"


# This rescue is deliberately narrower than semantic fallback.  It is only
# used after the normal resolver has produced REVIEW, and only for an exact,
# current-source, self-only clause whose title can be copied from that clause.


def load_existing_actions(
    adapter: WorkQueryAdapter,
    runtime_config: dict[str, Any],
) -> list[dict[str, Any]]:
    """Load only action identity metadata for currently enabled scan groups."""
    actions: list[dict[str, Any]] = []
    seen_conversations: set[str] = set()
    for row in runtime_config.get("config_group", []):
        if _as_text(row.get("purpose")) != "todo_scan":
            continue
        conversation_id = _as_text(row.get("conversation_id"))
        if not conversation_id or conversation_id in seen_conversations:
            continue
        seen_conversations.add(conversation_id)
        actions.extend(read_all(adapter, "actions", conversation_id=conversation_id))
    return actions


class OneShotHistoryPoller:
    """Read configured group history once; process only after complete reads."""

    def __init__(
        self,
        *,
        adapter: WorkQueryAdapter,
        reader: DingTalkReader,
        dws: DwsClient,
        writer: WorkWriter | None = None,
        resolver: Any = None,
        mode: str = "shadow",
        write_ledger: bool = False,
        allow_external_writes: bool = False,
        processor_factory: Callable[..., Any] | None = None,
        now_factory: Callable[[], datetime] | None = None,
        semantic_fallback: Any = None,
        date_role_fallback_resolver: Any = None,
        title_resolver: Any = None,
        supervised_rollout: bool = False,
        not_before: datetime | None = None,
        daily_recovery: bool = False,
        todo_lifecycle_events: Iterable[dict[str, Any]] = (),
        history_replay_state: Any = None,
        shadow_judgment: bool = False,
        shadow_replay_outside_window_once: bool = False,
    ):
        todo_lifecycle_events = list(todo_lifecycle_events)
        configured_resolver = any((
            resolver,
            semantic_fallback,
            date_role_fallback_resolver,
            title_resolver,
        ))
        if shadow_judgment and (
            mode != "shadow" or write_ledger or allow_external_writes or writer is not None
            or todo_lifecycle_events or not configured_resolver
            or bool(getattr(dws, "confirmed_official_writes", False))
        ):
            raise ValueError("shadow_judgment_requires_configured_read_only_shadow")
        if mode == "shadow" and configured_resolver and not shadow_judgment:
            raise ValueError("shadow_resolvers_require_explicit_shadow_judgment")
        if mode != "shadow" and configured_resolver and not write_ledger:
            raise ValueError("non_shadow_resolvers_require_write_ledger")
        if shadow_replay_outside_window_once and (
            mode != "shadow" or not daily_recovery or write_ledger
            or allow_external_writes or writer is not None or not_before is None
            or todo_lifecycle_events or bool(getattr(dws, "confirmed_official_writes", False))
        ):
            raise ValueError("outside_window_replay_requires_read_only_shadow_recovery")
        self.adapter = adapter
        self.reader = reader
        self.dws = dws
        self.writer = writer
        self.resolver = resolver
        self.mode = mode
        self.write_ledger = bool(write_ledger)
        self.allow_external_writes = bool(allow_external_writes)
        self.semantic_fallback = semantic_fallback
        self.date_role_fallback_resolver = date_role_fallback_resolver
        self.title_resolver = title_resolver
        self.supervised_rollout = bool(supervised_rollout)
        self.not_before = parse_not_before(not_before) if not_before is not None else None
        self.daily_recovery = bool(daily_recovery)
        self.todo_lifecycle_events = [validate_queued_todo_event(row) for row in todo_lifecycle_events]
        self.shadow_judgment = bool(shadow_judgment)
        self.shadow_replay_outside_window_once = bool(shadow_replay_outside_window_once)
        self.history_replay_state = history_replay_state
        self.parity_error = False
        try:
            self.parity_ledger = DwsParityLedger.from_environment()
        except DwsParityError:
            self.parity_ledger = None
            self.parity_error = True
        self.processor_factory = processor_factory or EventProcessor
        self.now_factory = now_factory or (lambda: datetime.now(CHINA_TZ))

    def run_once(self, *, work_lock_held: bool = False) -> dict[str, Any]:
        """Callers opting into prefetch must hold the shared work lock throughout."""
        now = self.now_factory()
        if now.tzinfo is None:
            now = now.replace(tzinfo=CHINA_TZ)
        now = now.astimezone(CHINA_TZ)
        initial_cutoff = self.not_before.isoformat() if self.not_before is not None else None
        recovery_window = now.time().hour == 17 and now.time().minute >= 30
        if (
            not within_execution_window(now)
            and not (self.daily_recovery and recovery_window)
            and not self.shadow_replay_outside_window_once
        ):
            return {
                "status": "SKIPPED", "reason": "outside_execution_window", "messages": 0,
                "initial_cutoff": initial_cutoff,
            }
        if self.not_before is not None and self.not_before > now and not self.daily_recovery:
            return {
                "status": "SKIPPED", "reason": "not_before_after_now", "messages": 0,
                "initial_cutoff": initial_cutoff,
            }

        pending_history_events: dict[str, dict[str, dict[str, str]]] = {}
        pending_history_errors: dict[str, list[str]] = {}
        if self.history_replay_state is not None:
            pending_history_events = self.history_replay_state.history_event_snapshot()
            pending_history_errors = self.history_replay_state.history_event_errors_snapshot()
        if any(pending_history_errors.values()):
            return {
                "status": "REVIEW",
                "reason": "history_event_identity_unavailable",
                "messages": 0,
                "writes": 0,
                "initial_cutoff": initial_cutoff,
                "history_replay_complete": False,
            }

        runtime = self.adapter.query({"view": "runtime_config"})
        config = runtime.get("config") or {}
        gate = calendar_gate(config, now.date(), now=now, allow_runtime_override=True)
        if not gate.get("allowed") and not self.shadow_replay_outside_window_once:
            return {
                "status": "SKIPPED",
                "reason": "calendar_gate_closed" if self.daily_recovery else gate.get("reason", "calendar_gate_closed"),
                "calendar": gate, "messages": 0,
                "initial_cutoff": initial_cutoff,
                "daily_recovery": self.daily_recovery,
            }
        if self.not_before is not None and self.not_before > now:
            return {
                "status": "SKIPPED", "reason": "not_before_after_now", "messages": 0,
                "initial_cutoff": initial_cutoff,
                "daily_recovery": self.daily_recovery,
            }

        scan_rows = read_all(self.adapter, "scan_state")
        specs = group_specs(config, scan_rows)
        if not specs or any(not _as_text(spec.get("conversation_id")) for spec in specs):
            return {
                "status": "REVIEW",
                "reason": "configured_conversation_ids_missing",
                "groups_attempted": len(specs),
                "groups_complete": 0,
                "messages": 0,
                "writes": 0,
                "initial_cutoff": initial_cutoff,
            }

        configured_ids = {_as_text(spec.get("conversation_id")) for spec in specs}
        replay_group_ids = {group_id for group_id, events in pending_history_events.items() if events}
        if replay_group_ids - configured_ids:
            return {
                "status": "REVIEW",
                "reason": "history_event_scope_missing",
                "messages": 0,
                "writes": 0,
                "initial_cutoff": initial_cutoff,
                "history_replay_complete": False,
            }
        replay_times_by_group: dict[str, list[str]] = {}
        replay_hashes: set[str] = set()
        for group_id, events in pending_history_events.items():
            for event_hash, event in events.items():
                event_time = event.get("event_time")
                try:
                    parsed_event_time = _local_datetime(event_time)
                except (TypeError, ValueError):
                    return {
                        "status": "REVIEW",
                        "reason": "history_event_time_invalid",
                        "messages": 0,
                        "writes": 0,
                        "initial_cutoff": initial_cutoff,
                        "history_replay_complete": False,
                    }
                if (
                    self.not_before is not None
                    and parsed_event_time < self.not_before.astimezone(CHINA_TZ).replace(tzinfo=None)
                ):
                    return {
                        "status": "REVIEW",
                        "reason": "history_event_before_collection_floor",
                        "messages": 0,
                        "writes": 0,
                        "initial_cutoff": initial_cutoff,
                        "history_replay_complete": False,
                    }
                replay_times_by_group.setdefault(group_id, []).append(event_time)
                replay_hashes.add(event_hash)

        # Only the current authoritative config supplies conversation scope and
        # display names; scan_state contributes watermarks, never scope.
        for spec in specs:
            spec["group_name"] = spec["configured_group_name"]
        messages_by_source: dict[tuple[str, str], dict[str, Any]] = {}
        reports: list[dict[str, Any]] = []
        read_errors: list[dict[str, str]] = []
        page_order_provenance_complete = True
        parity_history_messages = 0
        parity_history_scans = 0
        for spec in specs:
            conversation_id = _as_text(spec["conversation_id"])
            last_msg_time = spec.get("last_msg_time")
            replay_times = replay_times_by_group.get(conversation_id, [])
            if replay_times:
                earliest_replay_time = min(replay_times, key=_local_datetime)
                if not last_msg_time or _local_datetime(earliest_replay_time) < _local_datetime(last_msg_time):
                    last_msg_time = earliest_replay_time
            try:
                result = self.reader.read_group(
                    conversation_id=conversation_id,
                    group_name=spec["group_name"],
                    last_msg_time=last_msg_time,
                    end=now,
                    not_before=self.not_before,
                )
            except Exception as exc:
                read_errors.append({
                    "conversation_id": conversation_id,
                    "error": "history_read_failed:" + type(exc).__name__,
                })
                continue
            if result.get("complete") is not True:
                read_errors.append({
                    "conversation_id": conversation_id,
                    "error": "history_read_incomplete",
                })
                continue
            if self.parity_ledger is not None:
                try:
                    parity_history_messages += self.parity_ledger.record_history(
                        conversation_id,
                        result.get("messages") or [],
                        scan_start=result.get("start"),
                        scan_end=result.get("end"),
                    )
                    parity_history_scans += 1
                except DwsParityError:
                    self.parity_ledger = None
                    self.parity_error = True
            if result.get("source_order_provenance") != COMPLETE_DWS_PAGE_ORDER:
                page_order_provenance_complete = False
            group_messages = result.get("messages") or []
            reports.append({"conversation_id": conversation_id, "messages": len(group_messages)})
            for message in group_messages:
                if not isinstance(message, dict):
                    read_errors.append({
                        "conversation_id": conversation_id,
                        "error": "history_message_invalid",
                    })
                    continue
                message_conversation = _as_text(message.get("conversation_id"))
                message_id = _as_text(message.get("message_id"))
                create_time = _as_text(message.get("create_time"))
                if message_conversation != conversation_id or not message_id or not create_time:
                    read_errors.append({
                        "conversation_id": conversation_id,
                        "error": "history_message_identity_incomplete",
                    })
                    continue
                try:
                    message_time = _local_datetime(create_time)
                except (TypeError, ValueError):
                    read_errors.append({
                        "conversation_id": conversation_id,
                        "error": "history_message_time_invalid",
                    })
                    continue
                if self.not_before is not None and message_time.replace(tzinfo=CHINA_TZ) < self.not_before:
                    continue
                message = dict(message)
                message["group"] = spec["group_name"]
                source_key = (conversation_id, message_id)
                previous = messages_by_source.get(source_key)
                if previous is not None and (
                    previous.get("text") != message.get("text")
                    or previous.get("create_time") != message.get("create_time")
                ):
                    read_errors.append({
                        "conversation_id": conversation_id,
                        "error": "duplicate_source_conflict",
                    })
                    continue
                messages_by_source.setdefault(source_key, message)

        if read_errors:
            return {
                "status": "REVIEW",
                "reason": "history_not_complete_or_valid",
                "groups_attempted": len(specs),
                "groups_complete": len(reports),
                "messages_read": sum(report["messages"] for report in reports),
                "messages": 0,
                "writes": 0,
                "initial_cutoff": initial_cutoff,
                "errors": read_errors,
                "history_replay_complete": False,
            }

        if replay_hashes:
            covered_event_hashes = {
                hashlib.sha256(f"{conversation_id}\0{message_id}".encode("utf-8")).hexdigest()
                for conversation_id, message_id in messages_by_source
            }
            if not replay_hashes.issubset(covered_event_hashes):
                return {
                    "status": "REVIEW",
                    "reason": "history_event_not_in_complete_scan",
                    "groups_attempted": len(specs),
                    "groups_complete": len(reports),
                    "messages_read": sum(report["messages"] for report in reports),
                    "messages": 0,
                    "writes": 0,
                    "initial_cutoff": initial_cutoff,
                    "history_replay_complete": False,
                }

        existing_actions = load_existing_actions(self.adapter, config)
        self_user = self.dws.get_self()
        business_candidate_pool_issue = None
        is_new_policy_v2 = False
        if self.resolver is not None:
            from event_worker_legacy import hydrate_legacy_candidates

            is_new_policy_v2, business_candidate_pool_issue = hydrate_legacy_candidates(
                self.resolver, self.adapter, config, self_user, existing_actions, self.dws,
            )
        processor = self.processor_factory(
            config,
            self_user,
            mode=self.mode,
            write_ledger=self.write_ledger,
            allow_external_writes=self.allow_external_writes,
            dws=self.dws,
            writer=self.writer,
            llm_resolver=self.resolver,
            existing_actions=existing_actions,
            business_candidate_pool_issue=business_candidate_pool_issue,
            business_candidate_query_complete=(
                business_candidate_pool_issue is None if is_new_policy_v2 else None
            ),
            semantic_fallback=self.semantic_fallback,
            date_role_fallback_resolver=self.date_role_fallback_resolver,
            title_resolver=self.title_resolver,
            supervised_rollout=self.supervised_rollout,
            source_order_provenance=(
                COMPLETE_DWS_PAGE_ORDER if page_order_provenance_complete else "unverified_input_order"
            ),
        )
        messages = sorted(
            messages_by_source.values(),
            key=lambda item: _local_datetime(item["create_time"]),
        )
        if work_lock_held is True:
            plans = processor.process_batch(messages, work_lock_held=True)
        else:
            plans = processor.process_batch(messages)
        stats = dict(processor.stats)
        todo_sync: dict[str, Any] | None = None
        if self.todo_lifecycle_events:
            if not (self.mode == "production" and self.write_ledger and self.writer is not None):
                todo_sync = {
                    "processed": 0, "ignored": 0,
                    "errors": ["todo_sync_requires_production_ledger"],
                }
            else:
                todo_sync = sync_todo_lifecycle_events(
                    self.todo_lifecycle_events, existing_actions, dws=self.dws, writer=self.writer,
                )
            stats["errors"] = int(stats.get("errors") or 0) + len(todo_sync["errors"])
        return {
            "status": "REVIEW" if stats.get("errors") else "COMPLETED",
            "groups_attempted": len(specs),
            "groups_complete": len(reports),
            "messages_read": sum(report["messages"] for report in reports),
            "messages": len(messages),
            "plans": plans,
            "stats": stats,
            "writes": stats.get("ledger_writes", 0),
            "external_todos_created": stats.get("external_todos_created", 0),
            "group_messages_sent": 0,
            "initial_cutoff": initial_cutoff,
            "history_replay_complete": True,
            "todo_lifecycle_sync": (
                {key: todo_sync[key] for key in ("processed", "ignored", "errors")}
                if todo_sync is not None else None
            ),
            "parity_observer": (
                {
                    "enabled": self.parity_ledger is not None,
                    "history_messages_added": parity_history_messages,
                    "complete_history_scans": parity_history_scans,
                    "error": self.parity_error,
                }
                if self.parity_ledger is not None or self.parity_error else None
            ),
        }


def _resource_ids(message: dict[str, Any]) -> list[str]:
    values: list[str] = []
    for ref in message.get("resource_refs") or []:
        if not isinstance(ref, dict):
            continue
        resource_id = ref.get("resourceId") or ref.get("resource_id")
        resource_type = ref.get("resourceIdType") or ref.get("resource_id_type") or ref.get("type")
        download = ref.get("download") or {}
        arguments = download.get("arguments") if isinstance(download, dict) else {}
        resource_id = resource_id or (arguments.get("resource-id") if isinstance(arguments, dict) else None)
        resource_type = resource_type or (arguments.get("type") if isinstance(arguments, dict) else None)
        if resource_id and (not resource_type or str(resource_type) in {"mediaId", "image", "file"}):
            values.append(str(resource_id))
    return list(dict.fromkeys(values))


def _private_resource_directory(path: Path) -> Path:
    if path.is_symlink():
        raise DwsError("resource_workspace_symlink_rejected")
    try:
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
        path.chmod(0o700)
    except OSError as exc:
        raise DwsError("resource_workspace_unavailable") from exc
    if path.is_symlink() or not path.is_dir():
        raise DwsError("resource_workspace_invalid")
    return path.resolve(strict=True)


def _download_integrity(path_value: Any, resource_root: Path) -> dict[str, Any]:
    path = Path(str(path_value or ""))
    if not path_value or path.is_symlink():
        raise DwsError("downloaded_resource_path_invalid")
    root = _private_resource_directory(resource_root)
    try:
        resolved = path.resolve(strict=True)
    except OSError as exc:
        raise DwsError("downloaded_resource_missing") from exc
    if root not in resolved.parents or resolved.is_symlink() or not resolved.is_file():
        raise DwsError("downloaded_resource_path_outside_workspace")
    try:
        resolved.chmod(0o600)
    except OSError as exc:
        raise DwsError("downloaded_resource_permissions_unavailable") from exc
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(resolved, flags)
    except OSError as exc:
        raise DwsError("downloaded_resource_open_failed") from exc
    digest = hashlib.sha256()
    size = 0
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            os.close(fd)
            raise DwsError("downloaded_resource_not_regular_file")
        with os.fdopen(fd, "rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                size += len(chunk)
                digest.update(chunk)
    except OSError as exc:
        raise DwsError("downloaded_resource_read_failed") from exc
    return {
        "sha256": digest.hexdigest(),
        "size_bytes": size,
        "relative_path": resolved.relative_to(root).as_posix(),
        "file_name": resolved.name,
    }


def _append_download_ledger(resource_root: Path, record: dict[str, Any]) -> None:
    root = _private_resource_directory(resource_root)
    ledger = root / "resource-download-ledger.jsonl"
    if ledger.is_symlink():
        raise DwsError("download_ledger_symlink_rejected")
    payload = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8") + b"\n"
    flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(ledger, flags, 0o600)
        os.fchmod(fd, 0o600)
        try:
            offset = 0
            while offset < len(payload):
                written = os.write(fd, payload[offset:])
                if written <= 0:
                    raise OSError("short ledger write")
                offset += written
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError as exc:
        raise DwsError("download_ledger_write_failed") from exc


class EventProcessor:
    """Apply the existing planner to event messages with explicit write gates."""

    def __init__(
        self,
        runtime_config: dict[str, Any],
        self_user: dict[str, str],
        *,
        mode: str = "shadow",
        write_ledger: bool = False,
        allow_external_writes: bool = False,
        dws: DwsClient | None = None,
        writer: WorkWriter | None = None,
        llm_resolver: CommandLlmResolver | DeepSeekLlmResolver | HermesCodexLlmResolver | JevResolver | None = None,
        existing_actions: Sequence[dict[str, Any]] | None = None,
        business_candidate_pool_issue: str | None = None,
        business_candidate_query_complete: bool | None = None,
        resource_dir: str = "/PATH/TO/CONFIGURE/resources/events",
        semantic_fallback: Any = None,
        date_role_fallback_resolver: Any = None,
        allow_simulated_candidates: bool = False,
        title_resolver: Any = None,
        source_order_provenance: str | None = None,
        deadline_clarifications_path: str | Path | None = None,
        supervised_rollout: bool = False,
        pi_judge: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    ):
        if pi_judge is not None and any(x is not None for x in (llm_resolver, semantic_fallback, title_resolver, date_role_fallback_resolver)):
            raise ValueError("pi_cannot_share_legacy_semantic_path")
        self.pi_judge = pi_judge
        if mode not in {"shadow", "test", "production"}:
            raise ValueError("invalid event worker mode")
        if allow_external_writes and mode != "production":
            raise ValueError("external_writes_require_production_mode")
        if allow_external_writes and not write_ledger:
            raise ValueError("external_writes_require_ledger")
        if allow_simulated_candidates and (mode != "shadow" or allow_external_writes or write_ledger):
            raise ValueError("simulated_candidates_require_read_only_shadow")
        if deadline_clarifications_path is not None and (
            mode != "shadow" or write_ledger or allow_external_writes
        ):
            raise ValueError("deadline_clarifications_require_read_only_shadow")
        self.supervised_rollout = bool(supervised_rollout)
        has_v2_new_policy = False
        if llm_resolver is not None:
            from event_worker_legacy import uses_jev_v2_policy

            has_v2_new_policy = uses_jev_v2_policy(llm_resolver)
        if self.supervised_rollout and mode != "production":
            raise ValueError("supervised_rollout_requires_production_jev_v2_new_policy")
        if self.supervised_rollout and not has_v2_new_policy:
            if semantic_fallback is not None or date_role_fallback_resolver is not None or title_resolver is not None:
                raise ValueError("supervised_native_fallbacks_require_jev_v2_new_policy")
            raise ValueError("supervised_rollout_requires_production_jev_v2_new_policy")
        if mode == "production" and semantic_fallback is not None:
            if not self.supervised_rollout:
                raise ValueError("semantic_fallback_requires_supervised_rollout")
            if not has_v2_new_policy:
                raise ValueError("supervised_native_fallbacks_require_jev_v2_new_policy")
        self.deadline_clarification: DeadlineClarification | None = load_deadline_clarification(
            deadline_clarifications_path
        )
        self.runtime_config = runtime_config
        self.config = build_planner_config(runtime_config)
        self.self_user = self_user
        self.live_ids: dict[str, str] = {}
        if self_user.get("name") and self_user.get("user_id"):
            self.live_ids[str(self_user["name"])] = str(self_user["user_id"])
        self.mode = mode
        self.write_ledger = bool(write_ledger)
        self.allow_external_writes = bool(allow_external_writes)
        self.dws = dws if dws is not None else DwsClient(
            confirmed_official_writes=(
                mode == "production" and self.allow_external_writes and self.write_ledger
            )
        )
        self.writer = writer
        self.writer_extension_supported = True
        self.writer_extension_error: str | None = None
        if mode == "production" and self.write_ledger:
            writer_type = type(writer)
            runtime_writer_class = WorkWriter
            durable_writer = bool(getattr(writer, "is_durable_work_writer", False)) or (
                writer_type.__module__ == "workflows.polardb_work_writer.writer"
                and writer_type.__name__ == "WorkWriter"
            ) or (
                isinstance(runtime_writer_class, type)
                and isinstance(writer, runtime_writer_class)
            )
            if writer is None:
                self.writer_extension_supported = False
                self.writer_extension_error = "durable_writer_unavailable"
            elif durable_writer:
                probe = getattr(writer, "contract_info", None)
                try:
                    info = probe() if callable(probe) else None
                except Exception:
                    info = None
                required_ops = {
                    "claim_action", "claim_child_action", "save_assignment_audit", "link_external_task", "save_action_result",
                }
                if (
                    not isinstance(info, dict)
                    or info.get("contract_version") != "polardb-work-writer/0.3.0"
                    or not isinstance(info.get('features'), list)
                    or not all(x in info['features'] for x in ('atomic_assignment_audit', 'locked_lifecycle'))
                    or info.get("schema_supported") is not True
                    or not isinstance(info.get('operations'), list)
                    or not all(x in info['operations'] for x in required_ops)
                ):
                    self.writer_extension_supported = False
                    self.writer_extension_error = "writer_extension_contract_unsupported"
        self.llm_resolver = llm_resolver
        self.semantic_fallback = semantic_fallback
        if date_role_fallback_resolver is not None and (
            mode != "shadow" or write_ledger or allow_external_writes
        ):
            if mode != "production" or not self.supervised_rollout:
                raise ValueError("date_role_fallback_requires_read_only_shadow")
            if not has_v2_new_policy:
                raise ValueError("supervised_native_fallbacks_require_jev_v2_new_policy")
        self.date_role_fallback_resolver = date_role_fallback_resolver
        if title_resolver is not None and (mode != "shadow" or write_ledger or allow_external_writes):
            if mode != "production" or not self.supervised_rollout:
                raise ValueError("title_fields_require_read_only_shadow")
            if not has_v2_new_policy:
                raise ValueError("supervised_native_fallbacks_require_jev_v2_new_policy")
        self.title_resolver = title_resolver
        self.allow_simulated_candidates = bool(allow_simulated_candidates)
        self.source_order_provenance = (
            COMPLETE_DWS_PAGE_ORDER
            if source_order_provenance == COMPLETE_DWS_PAGE_ORDER
            else "unverified_input_order"
        )
        self._arrived_context: list[dict[str, Any]] = []
        self._arrival_sequence = 0
        self._conversation_arrival_counts: dict[str, int] = {}
        self.business_candidate_pool_issue = business_candidate_pool_issue
        self.business_candidate_query_complete = business_candidate_query_complete
        self.resource_dir = Path(resource_dir)
        self.group_map = {
            str(row.get("conversation_id")): str(row.get("group_name"))
            for row in runtime_config.get("config_group", [])
            if (
                str(row.get("purpose") or "") == "todo_scan"
                and row.get("conversation_id")
            )
        }
        self.existing_actions: list[dict[str, Any]] = list(existing_actions or [])
        self._business_search_cache: dict[str, list[dict[str, Any]]] = {}
        self._date_role_fallback_sources: set[tuple[str, str]] = set()
        self.failed_conversations: set[str] = set()
        self.stats = {
            "new_review_actions": 0,
            "received": 0,
            "target_messages": 0,
            "ignored": 0,
            "review": 0,
            "create": 0,
            "external_todos_created": 0,
            "attachments_uploaded": 0,
            "ledger_writes": 0,
            "errors": 0,
            "unmatched_events": 0,
            "unmatched_conversations": [],
            "semantic_fallback_calls": 0,
            "semantic_fallback_succeeded": 0,
            "semantic_fallback_failed": 0,
            "semantic_fallback_latency_ms_total": 0.0,
            "jev_error_counts": {},
            "jev_transport_error_counts": {},
            "date_role_fallback_calls": 0,
            "date_role_fallback_succeeded": 0,
            "date_role_fallback_failed": 0,
            "date_role_fallback_latency_ms_total": 0.0,
            "title_field_calls": 0,
            "title_field_succeeded": 0,
            "title_field_failed": 0,
            "arrived_context_messages": 0,
            "self_authored_pure_mention_ignores": 0,
            "self_notice_artifact_ignores": 0,
            "human_clarified_sources": 0,
            "arrival_order_provenance": self.source_order_provenance,
        }

    def process_batch(self, payloads: Iterable[dict[str, Any]], *,
                      work_lock_held: bool = False) -> list[dict[str, Any]]:
        normalized: list[dict[str, Any]] = []
        for payload in payloads:
            self.stats["received"] += 1
            try:
                event = normalize_event(payload)
            except EventFormatError:
                self.stats["errors"] += 1
                continue
            if not should_process_group(event["conversation_id"], self.group_map):
                self.stats["unmatched_events"] += 1
                unmatched = self.stats["unmatched_conversations"]
                if event["conversation_id"] not in unmatched and len(unmatched) < 20:
                    unmatched.append(event["conversation_id"])
                continue
            event["group"] = self.group_map[event["conversation_id"]]
            normalized.append(event)
        events = dedupe_events(normalized)
        self.stats["target_messages"] += len(events)
        if not events:
            return []
        if self.pi_judge is not None:
            from pi_execution_candidate import process_pi_event
            if self.mode == 'production' and self.write_ledger and not self.allow_external_writes:
                self.stats['errors'] += len(events)
                return [{'status': 'REVIEW', 'reason': 'ledger_only_create_forbidden'} for event in events]
            if work_lock_held is True and self.runtime_config.get('pi_batch_started') is True:
                from pi_execution_candidate import process_pi_batch

                source_counts = Counter((event['conversation_id'], event['message_id']) for event in normalized)
                results = process_pi_batch(self, events, self.pi_judge, work_lock_held=True,
                                           repeated_sources={key for key, count in source_counts.items() if count > 1})
            else:
                results = [process_pi_event(self, event, self.pi_judge) for event in events]
            self.stats['errors'] += sum(bool(result.get('reconciliation_required')) or
                                        result.get('reason') == 'assignment_audit_persistence_failed'
                                        for result in results)
            if self.write_ledger and self.writer_extension_supported and not self.stats['errors']:
                self._advance_cursors(events)
            return results

        raise RuntimeError('legacy_batch_requires_archived_release')


    @staticmethod
    def _run_date(event: dict[str, Any]) -> date:
        value = event.get("create_time")
        if value:
            return _local_datetime(value).date()
        return datetime.now(CHINA_TZ).date()


    @staticmethod
    def _persistable_decision_summary(plan: dict[str, Any]) -> dict[str, Any]:
        decision = str(plan.get("decision") or "REVIEW").upper()
        if decision not in {"CREATE", "REVIEW", "IGNORE"}:
            decision = "REVIEW"
        raw_reason = str(plan.get("reason") or "unclassified")
        reason = raw_reason if re.fullmatch(r"[a-z][a-z0-9_]{0,95}", raw_reason) else "unclassified"
        summary: dict[str, Any] = {"decision": decision, "reason": reason}
        historical = (plan.get("review_personal_todo") or {}).get("historical_evidence")
        if isinstance(historical, dict):
            summary["historical_evidence"] = historical
        evidence = plan.get("semantic_evidence")
        if not isinstance(evidence, dict):
            return summary
        probabilities = {}
        for field in ("applies_to_workgroup", "needs_follow_up", "prospective_action"):
            value = evidence.get(field)
            if (
                isinstance(value, (int, float)) and not isinstance(value, bool)
                and math.isfinite(float(value)) and 0 <= float(value) <= 1
            ):
                probabilities[field] = float(value)
        if probabilities:
            summary["probabilities"] = probabilities
        scope_basis = evidence.get("scope_basis")
        if scope_basis in {"explicit_workgroup_or_self_target", "model_semantics"}:
            summary["scope_basis"] = scope_basis
        date_basis = evidence.get("due_date_basis")
        if isinstance(date_basis, str) and re.fullmatch(r"[a-z][a-z0-9_]{0,63}", date_basis):
            summary["due_date_basis"] = date_basis
        relation = evidence.get("thread_relation")
        if isinstance(relation, dict):
            choice = relation.get("choice")
            allowed_choices = {
                "new_follow_up", "supplement_existing", "deadline_change",
                "complete_or_cancel", "status_only", "uncertain",
            }
            if choice in allowed_choices:
                thread_summary: dict[str, Any] = {"choice": choice}
                for field in ("confidence", "margin"):
                    value = relation.get(field)
                    if (
                        isinstance(value, (int, float)) and not isinstance(value, bool)
                        and math.isfinite(float(value)) and 0 <= float(value) <= 1
                    ):
                        thread_summary[field] = float(value)
                count = relation.get("context_count")
                if isinstance(count, int) and not isinstance(count, bool) and 0 <= count <= 8:
                    thread_summary["context_count"] = count
                if type(relation.get("validated")) is bool:
                    thread_summary["validated"] = relation["validated"]
                summary["thread_relation"] = thread_summary
        return summary

    def _find_existing_business_todo(
        self, event: dict[str, Any], plan: dict[str, Any]
    ) -> str | None:
        if self.dws is None:
            raise BusinessCandidateError("business_search_adapter_unavailable")
        query = str(plan.get("title") or "").strip()
        if not query:
            raise BusinessCandidateError("business_search_title_missing")
        keyword = str(plan.get('similarity_keyword') or '').strip()
        if keyword:
            self._business_search_cache.pop(query, None)
        if query not in self._business_search_cache:
            search = getattr(self.dws, "search_todos", None)
            if not callable(search):
                raise BusinessCandidateError("business_search_adapter_unavailable")
            rows = search(query)
            if not isinstance(rows, list):
                raise BusinessCandidateError("business_search_result_invalid")
            if len(keyword) >= 3 and keyword != query and keyword in event.get('text', ''):
                related = search(keyword)
                if not isinstance(related, list):
                    raise BusinessCandidateError('business_search_result_invalid')
                rows = rows + related
            if len(rows) > 50:
                raise BusinessCandidateError("business_search_candidate_limit_exceeded")
            normalized_rows: list[dict[str, Any]] = []
            seen_ids: set[str] = set()
            for row in rows:
                if not isinstance(row, dict):
                    raise BusinessCandidateError("business_search_result_invalid")
                task_id = str(row.get("taskId") or row.get("todoTaskId") or "").strip()
                if not task_id:
                    raise BusinessCandidateError("business_search_task_id_missing")
                if task_id in seen_ids:
                    continue
                seen_ids.add(task_id)
                normalized_rows.append({**row, "taskId": task_id})
            self._business_search_cache[query] = normalized_rows

        for row in self._business_search_cache[query]:
            task_id = row["taskId"]
            detail = self.dws.get_todo(task_id)
            if not isinstance(detail, dict):
                raise BusinessCandidateError("business_candidate_detail_incomplete")
            returned_id = str(detail.get("taskId") or detail.get("todoTaskId") or "").strip()
            if returned_id != task_id:
                raise BusinessCandidateError("business_candidate_task_id_mismatch")
            from business_dedupe import normalize_business_text
            if normalize_business_text(detail.get("subject")) != normalize_business_text(plan.get("title")):
                from task_scope import similar_title
                if keyword and detail.get('isDone') is not True and similar_title(query, str(detail.get('subject') or '')):
                    raise BusinessCandidateError('business_similar_title_requires_review')
                continue
            is_done = detail.get("isDone")
            if not isinstance(is_done, bool):
                raise BusinessCandidateError("business_candidate_status_readback_incomplete")
            if is_done:
                continue
            comments_reader = getattr(self.dws, "list_task_comments", None)
            if not callable(comments_reader):
                raise BusinessCandidateError("business_search_comment_reader_unavailable")
            due_value = detail.get("dueTime") or detail.get("due")
            if due_value not in (None, ""):
                from business_dedupe import _timestamp_ms
                due_ms = _timestamp_ms(due_value)
                if due_ms is None:
                    raise BusinessCandidateError("business_candidate_deadline_readback_invalid")
                due_date = datetime.fromtimestamp(due_ms / 1000, tz=CHINA_TZ).date()
                if due_date < datetime.now(CHINA_TZ).date():
                    continue
            comments = comments_reader(task_id)
            if not isinstance(comments, list):
                raise BusinessCandidateError("business_candidate_source_comments_incomplete")
            if candidate_matches_business(
                task_id=task_id,
                detail=detail,
                comments=comments,
                plan=plan,
                event=event,
                today=datetime.now(CHINA_TZ).date(),
            ):
                return task_id
            if keyword:
                raise BusinessCandidateError('business_same_title_requires_review')
        return None


    @staticmethod
    def _clear_attachment_filename_inference(plan: dict[str, Any]) -> None:
        plan["title"] = ""
        plan["due_date"] = None
        plan["due_iso"] = None
        plan["route_owner"] = None
        plan["route_module"] = None
        plan["matrix_route_owner"] = None
        plan["assignment_target"] = None
        plan["assignment_basis"] = None
        plan["matched_signals"] = []
        plan["semantic_context"] = {
            "canonical_workgroup": None,
            "target_scope": "unresolved_attachment_context",
            "targeted_workgroups": [],
            "source_group_is_local": False,
        }
        plan.pop("business_key", None)
        plan["executor_ids"] = []
        plan["executor_names"] = []


    def _remember_action(self, event: dict[str, Any], plan: dict[str, Any]) -> None:
        identity = (event.get("conversation_id"), event.get("message_id"))
        if any(
            (row.get("conversation_id"), row.get("message_id")) == identity
            for row in self.existing_actions
        ):
            return
        action = {
            "conversation_id": event.get("conversation_id"),
            "message_id": event.get("message_id"),
            "action_key": "todo",
        }
        if plan.get("source_key"):
            action["source_key"] = plan["source_key"]
        if plan.get("business_key"):
            action["business_key"] = plan["business_key"]
        self.existing_actions.append(action)

    def _write_ledger(self, event: dict[str, Any], plan: dict[str, Any]) -> dict[str, Any]:
        if not self.writer:
            return {"created": False, "reason": "writer_unavailable"}
        atomic = self.mode == 'production' and plan.get('decision') == 'CREATE'
        if atomic and (not self.allow_external_writes or not self.writer_extension_supported):
            raise RuntimeError('production_create_not_authorized')
        audit = persistable_assignment_audit(plan) if atomic else None
        raw_payload = event.get("raw_payload")
        decision_summary = self._persistable_decision_summary(plan)
        if isinstance(raw_payload, dict) or "historical_evidence" in decision_summary:
            raw_payload = dict(raw_payload) if isinstance(raw_payload, dict) else {}
            raw_payload["_auto_todo_decision"] = decision_summary
        self.writer.execute(
            {
                "operation": "record_message",
                "conversation_id": event["conversation_id"],
                "message_id": event["message_id"],
                "group_name": event["group"],
                "sender_id": event.get("sender_id"),
                "sender_name": event.get("sender"),
                "message_time": event.get("create_time"),
                "text": event.get("text"),
                "msg_type": event.get("msg_type"),
                "resource_refs": event.get("resource_refs"),
                "quoted_message": event.get("quoted_message"),
                "raw_payload": raw_payload,
                "source": "hermes_event",
            }
        )
        self.stats["ledger_writes"] += 1
        decision = str(plan.get("decision") or "REVIEW")
        status = {"CREATE": "CLAIMED", "REVIEW": "REVIEW", "IGNORE": "IGNORED"}.get(decision, "REVIEW")
        action = self.writer.execute(
            {
                "operation": "claim_action",
                "conversation_id": event["conversation_id"],
                "message_id": event["message_id"],
                "action_key": "todo",
                # Keep the global unique business claim; the writer records a
                # separate source row with duplicate_of_action_id on collision.
                "business_key": plan.get("business_key"),
                "status": status,
                **({'assignment_audit': audit} if atomic else {}),
            }
        )
        self.stats["ledger_writes"] += 1
        if self.mode == "production" and action.get("action_id"):
            try:
                if not atomic:
                    audit = persistable_assignment_audit(plan)
                    self.writer.execute({
                        "operation": "save_assignment_audit",
                        "action_id": action["action_id"],
                        "assignment_audit": audit,
                    })
                if status == "REVIEW" and action.get("created") and plan.get("reason"):
                    self.writer.execute({
                        "operation": "save_action_result",
                        "action_id": action["action_id"],
                        "status": "REVIEW",
                        "last_error": str(plan["reason"])[:200],
                    })
                action["rule_audit"] = audit
                if status == "REVIEW" and is_new_review(action):
                    self.stats["new_review_actions"] += 1
                if isinstance(action.get("row"), dict):
                    action["row"]["rule_audit"] = audit
                if not atomic:
                    self.stats["ledger_writes"] += 1
            except (RuntimeError, OSError, ValueError, TypeError):
                action = {
                    **action,
                    "created": False,
                    "reason": "assignment_audit_persistence_failed",
                }
        self._remember_action(event, plan)
        for row in self.existing_actions:
            if (
                row.get("conversation_id") == event["conversation_id"]
                and row.get("message_id") == event["message_id"]
            ):
                if action.get("action_id"):
                    row["action_id"] = action["action_id"]
                action_row = action.get("row") if isinstance(action.get("row"), dict) else {}
                for field in (
                    "external_task_id", "business_key", "duplicate_of_action_id", "parent_action_id",
                    "rule_audit", "last_error",
                ):
                    if field in action_row:
                        row[field] = action_row[field]
                row["status"] = status
        return action

    def _persist_created_task(
        self, ledger_action: dict[str, Any], task_id: str, *, action_id: Any | None = None
    ) -> None:
        """Link the stable remote ID before any comment, attachment, or read-back work."""
        target_action_id = action_id or ledger_action.get("action_id")
        assert self.writer is not None and target_action_id
        result = self.writer.execute(
            {
                "operation": "link_external_task",
                "action_id": target_action_id,
                "status": "EXTERNAL_CREATED",
                "external_task_id": task_id,
            }
        )
        if (not isinstance(result, dict) or result.get("ok") is not True
                or result.get("committed") is not True
                or str(result.get("action_id")) != str(target_action_id)
                or result.get("row", {}).get("external_task_id") != task_id):
            raise RuntimeError("external_task_link_unconfirmed")
        self.stats["ledger_writes"] += 1
        for row in self.existing_actions:
            if row.get("action_id") == target_action_id:
                row["external_task_id"] = task_id
                row["status"] = "EXTERNAL_CREATED"

    def _persist_action_status(
        self,
        action_id: Any,
        status: str,
        last_error: str | None,
        *,
        external_task_id: str | None = None,
        require_confirmed: bool = False,
    ) -> None:
        assert self.writer is not None and action_id
        request = {
            "operation": "save_action_result",
            "action_id": action_id,
            "status": status,
            "last_error": last_error,
        }
        if external_task_id is not None:
            request["external_task_id"] = external_task_id
        result = self.writer.execute(request)
        if require_confirmed and (
            not isinstance(result, dict) or result.get("ok") is not True
            or result.get("committed") is not True
            or str(result.get("action_id")) != str(action_id)
            or result.get("row", {}).get("status") != status
        ):
            raise RuntimeError("action_status_write_unconfirmed")
        self.stats["ledger_writes"] += 1
        for row in self.existing_actions:
            if row.get("action_id") == action_id:
                row["status"] = status
                row["last_error"] = last_error
                if external_task_id is not None:
                    row["external_task_id"] = external_task_id

    def _write_external(
        self,
        event: dict[str, Any],
        plan: dict[str, Any],
        *,
        action_id: Any | None,
        claim_acquired: bool,
        test_only: bool,
        on_created: Callable[[str], None] | None = None,
        on_comment_state: Callable[[str | None], None] | None = None,
    ) -> str:
        # Search results can become stale as soon as an external task is created.
        self._business_search_cache.clear()
        if not test_only and on_created is None:
            raise ValueError("durable_create_link_callback_required")
        if not test_only:
            self._persist_action_status(action_id, "CLAIMED", "create_write_started", require_confirmed=True)
        task_id = create_claimed_task(
            action_id=action_id,
            claim_acquired=claim_acquired,
            create=lambda: self.dws.create_todo(plan, priority=int(plan.get("priority", 20))),
            link=None if test_only else (
                lambda _action_id, created_task_id: on_created(created_task_id)
                if on_created else None
            ),
            test_only=test_only,
        )
        add_verified_source_comment(
            self.dws,
            task_id,
            plan["comment"],
            check_existing=False,
            on_attempt=(
                lambda: on_comment_state("source_comment_write_started")
                if on_comment_state else None
            ),
            on_verified=(lambda: on_comment_state(None) if on_comment_state else None),
        )
        for resource_id in _resource_ids(event):
            resource_root = _private_resource_directory(self.resource_dir)
            source_workspace = hashlib.sha256(
                (str(event["conversation_id"]) + "\0" + str(event["message_id"])).encode("utf-8")
            ).hexdigest()
            source_directory = resource_root / source_workspace
            if source_directory.is_symlink():
                raise DwsError("resource_workspace_symlink_rejected")
            source_directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            source_directory.chmod(0o700)
            downloaded = self.dws.download_message_resource(
                resource_id=resource_id,
                message_id=event["message_id"],
                conversation_id=event["conversation_id"],
                workdir=str(source_directory),
            )
            integrity = _download_integrity(downloaded.get("path"), self.resource_dir)
            ledger_record = {
                "recorded_at": datetime.now(CHINA_TZ).isoformat(),
                "source_conversation_id": event["conversation_id"],
                "source_message_id": event["message_id"],
                "resource_id": resource_id,
                **integrity,
            }
            _append_download_ledger(self.resource_dir, {**ledger_record, "status": "download_verified"})
            attachment_receipt = self.dws.add_attachment(task_id, downloaded["path"])
            self.dws.verify_attachment(task_id, downloaded["file_name"])
            attachment_ids = (
                attachment_receipt.get("attachment_ids")
                if isinstance(attachment_receipt, dict) else None
            )
            _append_download_ledger(self.resource_dir, {
                **ledger_record,
                "status": "attachment_verified",
                "task_id": task_id,
                "attachment_ids": list(attachment_ids or []),
            })
            self.stats["attachments_uploaded"] += 1
        detail = self.dws.get_todo(task_id)
        returned_id = _as_text(detail.get("taskId") or detail.get("todoTaskId")) if isinstance(detail, dict) else ""
        if returned_id != task_id:
            raise DwsError("todo_readback_task_id_mismatch")
        verification_plan = plan
        if self.pi_judge is not None:
            namespace = self.runtime_config.get('pi_receipt_identity')
            if namespace:
                if (detail.get('creatorId') != namespace['task_owner_id']
                        or detail.get('executorIds') != [namespace['task_owner_id']]
                        or detail.get('participantIds') not in ([], [namespace['task_owner_id']])):
                    raise DwsError('pi_owner_readback_mismatch')
                verification_plan = {**plan, 'executor_ids': [namespace['executor_info_id']]}
            if len(detail.get('executorInfos') or []) != 1:
                raise DwsError('pi_executor_count_mismatch')
            if plan.get('due_iso') is None and detail.get('dueTime') not in (None, '', 0):
                raise DwsError('pi_unexpected_due_time')
        mismatches = verify_todo(detail, verification_plan)
        if mismatches:
            raise DwsError("todo_readback_mismatch:" + ",".join(mismatches))
        self.stats["external_todos_created"] += 1
        return task_id

    def _advance_cursors(self, events: list[dict[str, Any]]) -> None:
        if not self.writer:
            return
        for conversation_id, group_name in self.group_map.items():
            if conversation_id in self.failed_conversations:
                continue
            group_events = [event for event in events if event["conversation_id"] == conversation_id]
            cursor = _max_cursor(group_events)
            if not cursor:
                continue
            self.writer.execute(
                {
                    "operation": "advance_scan_state",
                    "group_name": group_name,
                    "conversation_id": conversation_id,
                    "last_msg_time": cursor[0],
                    "last_msg_id": cursor[1],
                }
            )
            self.stats["ledger_writes"] += 1


def _parse_not_before_argument(value: str) -> datetime:
    try:
        return parse_not_before(value)
    except ValueError:
        raise argparse.ArgumentTypeError("must be RFC3339 with an explicit +08:00 offset") from None


def _parse_todo_lifecycle_argument(value: str) -> dict[str, str]:
    try:
        payload = json.loads(value)
        return validate_queued_todo_event(payload)
    except (json.JSONDecodeError, TypeError, ValueError):
        raise argparse.ArgumentTypeError("invalid TODO lifecycle event reference") from None


def build_history_poller(args: argparse.Namespace) -> OneShotHistoryPoller:
    """Construct the existing history poller and its providers exactly once."""
    if not getattr(args, "pi_judgment", False):
        raise ValueError('legacy history replay requires the archived release')
    writer = None
    if args.write_ledger:
        configure_writer_environment()
        writer = WorkWriter()
    from pi_scan_judge import make_judge
    if not pi_startup_contract(
        production=args.mode == 'production', write_ledger=bool(args.write_ledger),
        external_writes=bool(args.allow_external_writes), has_cutoff=args.not_before is not None,
        legacy_semantics=any(getattr(args, flag, False) for flag in (
            'terra_v2_policy', 'jev_v2_policy', 'llm_jev', 'semantic_fallback',
            'title_fields', 'date_role_fallback', 'supervised_rollout')),
    ):
        raise ValueError('pi_scanner_requires_durable_mode_without_legacy_semantics')
    dispatcher_id = os.environ.get('DINGTODO_PI_DISPATCHER_ID', '').strip()
    owner_id = os.environ.get('DINGTODO_PI_OWNER_ID', '').strip()
    receipt_id = os.environ.get('DINGTODO_PI_RECEIPT_OWNER_ID', '').strip()
    info_id = os.environ.get('DINGTODO_PI_RECEIPT_INFO_ID', '').strip()
    if not dispatcher_id or not owner_id or not receipt_id or not info_id or dispatcher_id == owner_id:
        raise ValueError('pi_scanner_identity_bindings_missing')
    receipt_identity = {'task_owner_id': receipt_id, 'executor_info_id': info_id}
    dispatchers = {dispatcher_id: {'name': '张云云', 'role': 'materials_dispatch_clerk'}}
    def processor_factory(config, self_user, **kwargs):
        if self_user.get('user_id') != owner_id or self_user.get('name') != '陆明舟':
            raise ValueError('pi_scanner_owner_mismatch')
        processor = EventProcessor({**config, 'pi_confirmed_dispatchers': dispatchers,
                                    'pi_receipt_identity': receipt_identity,
                                    'pi_batch_started': os.environ.get('DINGTODO_PI_BATCH_STARTED') == '1',
                                    'pi_live_cutoff': args.not_before}, self_user,
                                   pi_judge=make_judge(dispatchers), **kwargs)
        if not processor.writer_extension_supported:
            raise ValueError('pi_scanner_writer_unavailable')
        return processor
    return OneShotHistoryPoller(
        adapter=WorkQueryAdapter(),
        reader=DingTalkReader(),
        dws=DwsClient(
            confirmed_official_writes=(
                args.mode == "production" and args.allow_external_writes and args.write_ledger
            )
        ),
        writer=writer,
        resolver=None,
        processor_factory=processor_factory,
        semantic_fallback=None,
        title_resolver=None,
        date_role_fallback_resolver=None,
        supervised_rollout=args.supervised_rollout,
        not_before=args.not_before,
        daily_recovery=bool(getattr(args, "daily_recovery", False)),
        shadow_judgment=bool(getattr(args, "shadow_judgment", False)),
        shadow_replay_outside_window_once=bool(
            getattr(args, "shadow_replay_outside_window_once", False)
        ),
        mode=args.mode,
        write_ledger=args.write_ledger,
        allow_external_writes=args.allow_external_writes,
        todo_lifecycle_events=getattr(args, "todo_lifecycle_event", []),
        history_replay_state=(
            _load_pending_history_state(getattr(args, "pending_event_state_dir", None))
        ),
    )


def _load_pending_history_state(state_dir: str | None) -> Any:
    if not state_dir:
        return None
    from listener_engine import AtomicPendingState

    return AtomicPendingState(state_dir)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="One-shot historical DingTalk todo poller")
    parser.add_argument("--once", action="store_true", required=True, help="read configured history once and exit")
    parser.add_argument(
        "--summary-only", action="store_true",
        help="emit aggregate outcome fields without source messages or plans",
    )
    parser.add_argument(
        "--daily-recovery", action="store_true",
        help="allow this one-shot history catchup during the 17:30 recovery minute",
    )
    parser.add_argument("--mode", choices=("shadow", "test", "production"), default="shadow")
    parser.add_argument("--write-ledger", action="store_true", help="persist source/action/cursor state")
    parser.add_argument("--allow-external-writes", action="store_true", help="explicitly allow production todo writes")
    parser.add_argument("--llm-jev", action="store_true", help="use bounded Jev follow-up semantics")
    parser.add_argument("--jev-v2-policy", action="store_true", help="use the JevV2 new-policy resolver")
    parser.add_argument(
        "--terra-v2-policy", action="store_true",
        help="use the Terra low resolver with the JevV2 policy/output contract",
    )
    parser.add_argument("--pi-judgment", action="store_true", help="use Pi as the only semantic judge")
    parser.add_argument("--semantic-fallback", action="store_true", help="enable bounded native semantic fallback")
    parser.add_argument("--title-fields", action="store_true", help="enable bounded native title-field resolution")
    parser.add_argument("--date-role-fallback", action="store_true", help="enable bounded native date-role resolution")
    parser.add_argument(
        "--supervised-rollout", action="store_true",
        help="separately authorize native semantic/date/title resolvers in production with JevV2 new policy",
    )
    parser.add_argument(
        "--shadow-judgment", action="store_true",
        help="explicitly allow configured resolvers in read-only shadow mode only",
    )
    parser.add_argument(
        "--shadow-replay-outside-window-once", action="store_true",
        help="one-shot read-only shadow replay may bypass execution and calendar gates",
    )
    parser.add_argument(
        "--not-before", type=_parse_not_before_argument, metavar="RFC3339+08:00",
        help="collector floor; never read or infer from older source timestamps",
    )
    parser.add_argument("--resource-dir", default="/PATH/TO/CONFIGURE/resources/events")
    parser.add_argument(
        "--todo-lifecycle-event", action="append", default=[], type=_parse_todo_lifecycle_argument,
        help="private queued TODO event reference (stable IDs only)",
    )
    parser.add_argument(
        "--pending-event-state-dir",
        help="shared private listener state for event-triggered history replay",
    )
    args = parser.parse_args(argv)
    if not args.pi_judgment:
        parser.error('legacy history replay requires the archived release')
    validate_history_options(args, parser)
    poller = build_history_poller(args)
    try:
        result = poller.run_once()
    except Exception as exc:
        result = {
            "status": "REVIEW",
            "reason": "poll_failed:" + type(exc).__name__,
            "messages": 0,
            "writes": 0,
            "external_todos_created": 0,
            "group_messages_sent": 0,
            "initial_cutoff": args.not_before.isoformat() if args.not_before else None,
        }
    if args.summary_only:
        result = summary_result(result)
    print(json.dumps(result, ensure_ascii=False, default=str), flush=True)
    return 2 if result.get("status") == "REVIEW" else 0


if __name__ == "__main__":
    raise SystemExit(main())
