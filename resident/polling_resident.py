"""Resident polling entry point for incremental DWS history scans."""

from __future__ import annotations

import argparse
import math
import os
from datetime import datetime, timedelta
from pathlib import Path
import signal
import sys
import threading
import time
from typing import Any, Callable

SCRIPT_DIRECTORY = Path(__file__).resolve().parent
if str(SCRIPT_DIRECTORY) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIRECTORY))

import event_scan_runtime
from event_scan_runtime import _parse_not_before_argument, summary_result, validate_history_options
from listener_engine import (
    AtomicPendingState,
    ScopeError,
    StateError,
    WorkLock,
    WorkLockCancelled,
    _validate_group_ids,
    load_configured_group_ids,
    safe_log,
    validate_replay_completion,
)
from live_runner import (
    CHINA_TZ, EXECUTION_END, EXECUTION_START, runtime_scan_window_override_allows,
    within_execution_window,
)


DEFAULT_INTERVAL_SECONDS = 900
DEFAULT_NOT_BEFORE = "2026-10-08T00:00:00+08:00"
APPROVED_ROLLOUT_FLOOR = _parse_not_before_argument(DEFAULT_NOT_BEFORE)
DEFAULT_RETRY_LIMIT = 2
DEFAULT_RETRY_BASE_SECONDS = 30.0
MAX_RETRY_DELAY_SECONDS = 300.0
MAX_SLOT_START_LATENESS_SECONDS = 30.0


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Resident incremental DWS history poller")
    parser.add_argument("--state-dir", required=True, help="shared private durable listener state directory")
    parser.add_argument("--interval-seconds", type=int, default=DEFAULT_INTERVAL_SECONDS)
    parser.add_argument("--max-cycles", type=int, help="bounded cycle count for tests and acceptance")
    parser.add_argument(
        "--disable-event-history-replay", action="store_true",
        help="leave event history snapshots for the independent daily recovery worker",
    )
    parser.add_argument("--mode", choices=("shadow", "test", "production"), default="shadow")
    parser.add_argument("--write-ledger", action="store_true")
    parser.add_argument("--allow-external-writes", action="store_true")
    parser.add_argument("--llm-jev", action="store_true")
    parser.add_argument("--jev-v2-policy", action="store_true")
    parser.add_argument("--terra-v2-policy", action="store_true")
    parser.add_argument("--pi-judgment", action="store_true", help="use Pi as the only semantic judge")
    parser.add_argument("--semantic-fallback", action="store_true")
    parser.add_argument("--title-fields", action="store_true")
    parser.add_argument("--date-role-fallback", action="store_true")
    parser.add_argument("--supervised-rollout", action="store_true")
    parser.add_argument(
        "--not-before", type=_parse_not_before_argument,
        default=APPROVED_ROLLOUT_FLOOR, metavar="RFC3339+08:00",
    )
    parser.add_argument("--resource-dir", default="/PATH/TO/CONFIGURE/resources/events")
    return parser


def _next_wall_clock_scan_slot(moment: datetime, interval_seconds: float) -> datetime:
    """Return the next future wall-clock slot inside the configured scan window."""
    local = moment.replace(tzinfo=CHINA_TZ) if moment.tzinfo is None else moment.astimezone(CHINA_TZ)
    window_start = local.replace(
        hour=EXECUTION_START.hour, minute=EXECUTION_START.minute, second=0, microsecond=0,
    )
    window_end = local.replace(
        hour=EXECUTION_END.hour, minute=EXECUTION_END.minute, second=0, microsecond=0,
    )
    if local < window_start:
        if runtime_scan_window_override_allows(local):
            return local
        return window_start
    if local >= window_end:
        return window_start + timedelta(days=1)

    elapsed_seconds = (local - window_start).total_seconds()
    next_slot_index = math.floor(elapsed_seconds / interval_seconds) + 1
    candidate = window_start + timedelta(seconds=next_slot_index * interval_seconds)
    if candidate >= window_end:
        return window_start + timedelta(days=1)
    return candidate


def _following_wall_clock_scan_slot(
    current_slot: datetime,
    completed_at: datetime,
    interval_seconds: float,
) -> datetime:
    """Advance one wall-clock slot, skipping missed slots and the recovery boundary."""
    local_completed = (
        completed_at.replace(tzinfo=CHINA_TZ)
        if completed_at.tzinfo is None
        else completed_at.astimezone(CHINA_TZ)
    )
    window_start = current_slot.replace(
        hour=EXECUTION_START.hour, minute=EXECUTION_START.minute, second=0, microsecond=0,
    )
    window_end = current_slot.replace(
        hour=EXECUTION_END.hour, minute=EXECUTION_END.minute, second=0, microsecond=0,
    )
    if current_slot < window_start:
        if local_completed >= window_start:
            return _next_wall_clock_scan_slot(local_completed, interval_seconds)
        elapsed_from_open = (local_completed - window_start).total_seconds()
        next_slot_index = math.floor(elapsed_from_open / interval_seconds) + 1
        return window_start + timedelta(seconds=next_slot_index * interval_seconds)
    next_slot = current_slot + timedelta(seconds=interval_seconds)
    if next_slot >= window_end:
        return window_start + timedelta(days=1)
    if local_completed > next_slot + timedelta(seconds=MAX_SLOT_START_LATENESS_SECONDS):
        return _next_wall_clock_scan_slot(local_completed, interval_seconds)
    return next_slot


def run_resident(
    poller: Any,
    *,
    state: Any,
    scope_loader: Callable[[], Any],
    lock_path: str | Path,
    interval_seconds: float = DEFAULT_INTERVAL_SECONDS,
    max_cycles: int | None = None,
    replay_history_events: bool = True,
    stop_event: threading.Event | None = None,
    monotonic: Callable[[], float] | None = None,
    wait: Callable[[float], bool] | None = None,
    retry_limit: int = 2,
    retry_base_seconds: float = 30,
    align_to_wall_clock: bool = False,
    wall_clock: Callable[[], datetime] | None = None,
    output: Callable[[dict[str, Any]], None] | None = None,
    wait_for_wakeup: Callable[[float, threading.Event], bool] | None = None,
) -> int:
    """Run serialized history cycles on a monotonic cadence until stopped.

    Optional wait_for_wakeup(timeout, stop) must return promptly on stop,
    consume/coalesce a local hint on True, and return False on timeout or stop.
    A hint adds one attempt without retries; hints are not polled during
    retry backoff or while cooling down (one interval after an early start).
    """
    interval_seconds = float(interval_seconds)
    if not math.isfinite(interval_seconds) or interval_seconds <= 0:
        raise ValueError("interval_seconds_must_be_positive")
    if max_cycles is not None and max_cycles < 1:
        raise ValueError("max_cycles_must_be_positive")
    if retry_limit < 0 or retry_base_seconds < 0:
        raise ValueError("retry_options_must_be_nonnegative")

    stop = stop_event or threading.Event()
    monotonic_now = monotonic or time.monotonic
    wait_for_stop = wait or stop.wait
    wall_now = wall_clock or (lambda: datetime.now(CHINA_TZ))
    emit = output or safe_log
    attempts = 0
    last_status: str | None = None
    wakeup_allowed_at = -math.inf
    scheduled_wall_slot = None
    if align_to_wall_clock:
        scheduled_wall_slot = _next_wall_clock_scan_slot(wall_now(), interval_seconds)
        initial_wall = wall_now().astimezone(CHINA_TZ)
        next_start = monotonic_now() + max(
            0.0, (scheduled_wall_slot - initial_wall).total_seconds(),
        )
    else:
        next_start = monotonic_now()

    while not stop.is_set() and (max_cycles is None or attempts < max_cycles):
        now = monotonic_now()
        remaining = next_start - now
        early = False
        if remaining > 0:
            if (wait_for_wakeup is not None and now >= wakeup_allowed_at
                    and (not align_to_wall_clock or within_execution_window(wall_now()))):
                early = wait_for_wakeup(remaining, stop) and monotonic_now() < next_start
            elif wait_for_stop(remaining):
                break
        if stop.is_set():
            break
        if early and scheduled_wall_slot is not None:
            current_wall = wall_now().astimezone(CHINA_TZ)
            early = current_wall < scheduled_wall_slot
            if early and not within_execution_window(current_wall):
                continue
        if early:
            wakeup_allowed_at = monotonic_now() + interval_seconds
        elif align_to_wall_clock and scheduled_wall_slot is not None:
            current_wall = wall_now().astimezone(CHINA_TZ)
            if current_wall < scheduled_wall_slot:
                next_start = monotonic_now() + (scheduled_wall_slot - current_wall).total_seconds()
                continue
            if (current_wall - scheduled_wall_slot).total_seconds() > MAX_SLOT_START_LATENESS_SECONDS:
                scheduled_wall_slot = _next_wall_clock_scan_slot(current_wall, interval_seconds)
                next_start = monotonic_now() + (scheduled_wall_slot - current_wall).total_seconds()
                continue

        retry_index = 0
        while not stop.is_set() and (max_cycles is None or attempts < max_cycles):
            attempts += 1
            outcome = _run_cycle(
                poller,
                state=state,
                scope_loader=scope_loader,
                lock_path=lock_path,
                stop_event=stop,
                replay_history_events=replay_history_events,
            )
            if outcome.get("status") != "STOPPED":
                emit(outcome)
            status = outcome.get("status")
            last_status = str(status) if status is not None else "UNKNOWN"
            if early or status not in {"REVIEW", "UNKNOWN", "BLOCKED"}:
                break
            if retry_index >= retry_limit or stop.is_set():
                break
            delay = min(
                retry_base_seconds * (2 ** retry_index),
                MAX_RETRY_DELAY_SECONDS,
            )
            retry_index += 1
            if delay > 0 and wait_for_stop(delay):
                break

        if stop.is_set() or (max_cycles is not None and attempts >= max_cycles):
            break

        if early:
            continue
        if align_to_wall_clock and scheduled_wall_slot is not None:
            completed_at = wall_now().astimezone(CHINA_TZ)
            scheduled_wall_slot = _following_wall_clock_scan_slot(
                scheduled_wall_slot, completed_at, interval_seconds,
            )
            next_start = monotonic_now() + max(
                0.0, (scheduled_wall_slot - completed_at).total_seconds(),
            )
            continue

        # Keep an absolute cadence. If work/retries crossed one or more ticks,
        # skip them and wait for the next future tick instead of spinning.
        next_start += interval_seconds
        now = monotonic_now()
        if next_start <= now:
            missed = math.floor((now - next_start) / interval_seconds) + 1
            next_start += missed * interval_seconds
    if max_cycles is not None and last_status in {"REVIEW", "UNKNOWN", "BLOCKED"}:
        return 2
    return 0


def _run_cycle(
    poller: Any,
    *,
    state: AtomicPendingState,
    scope_loader: Callable[[], Any],
    lock_path: str | Path,
    stop_event: threading.Event,
    replay_history_events: bool = True,
) -> dict[str, Any]:
    """Share recovery's lock and pending generations around one poller pass."""
    if stop_event.is_set():
        return {"status": "STOPPED"}
    try:
        with WorkLock(lock_path, cancel_event=stop_event):
            if stop_event.is_set():
                return {"status": "STOPPED"}
            if (Path(lock_path).parent / "worker-outcome-unverified.json").exists():
                return {"status": "BLOCKED", "reason": "worker_outcome_unverified", "messages": 0, "writes": 0}
            group_ids = _validate_group_ids(scope_loader())
            state.retain_scope(group_ids)
            state.ensure_pending(group_ids)
            snapshot = state.snapshot()
            history_snapshot = state.history_event_snapshot() if replay_history_events else {}
            history_error_snapshot = state.history_event_errors_snapshot() if replay_history_events else {}
            poller.history_replay_state = state if replay_history_events else None
            try:
                if (os.environ.get('DINGTODO_PI_BATCH_STARTED') == '1'
                        and isinstance(poller, event_scan_runtime.OneShotHistoryPoller)):
                    result = poller.run_once(work_lock_held=True)
                else:
                    result = poller.run_once()
            except Exception as exc:
                return {
                    "status": "REVIEW",
                    "reason": "poll_failed_" + type(exc).__name__,
                    "messages": 0,
                    "writes": 0,
                }
            if not isinstance(result, dict):
                result = {"status": "UNKNOWN", "reason": "poll_result_invalid"}
            outcome = summary_result(result)
            history_pending = any(history_snapshot.values()) or any(history_error_snapshot.values())
            validated_status, validated_reason = validate_replay_completion(
                outcome.get("status"), outcome.get("reason"), history_pending,
                outcome.get("history_replay_complete"),
            )
            if validated_status != outcome.get("status"):
                outcome["status"] = validated_status
                outcome["reason"] = validated_reason
            if outcome.get("status") == "COMPLETED":
                state.acknowledge(snapshot)
                replay_ack_authorized = (
                    getattr(poller, "mode", None) == "production"
                    and bool(getattr(poller, "write_ledger", False))
                )
                if history_pending and replay_ack_authorized:
                    state.acknowledge_history_events(history_snapshot, history_error_snapshot)
            return outcome
    except WorkLockCancelled:
        return {"status": "STOPPED"}
    except (ScopeError, StateError):
        return {"status": "BLOCKED", "reason": "scope_or_state_error"}
    except Exception as exc:
        return {
            "status": "REVIEW",
            "reason": "resident_cycle_failed_" + type(exc).__name__,
            "messages": 0,
            "writes": 0,
        }


def _validate_resident_options(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    if args.interval_seconds <= 0:
        parser.error("--interval-seconds must be positive")
    if args.max_cycles is not None and args.max_cycles < 1:
        parser.error("--max-cycles must be positive")
    if args.pi_judgment and args.not_before == APPROVED_ROLLOUT_FLOOR:
        parser.error('--pi-judgment requires an explicit deployment cutoff')
    if args.not_before < APPROVED_ROLLOUT_FLOOR:
        parser.error("--not-before may not precede 2026-10-08T00:00:00+08:00")
    validate_history_options(args, parser)


class _SignalWakeup(threading.Event):
    """Main-thread signal flags; handlers must not acquire Event's lock."""

    def __init__(self) -> None:
        super().__init__()
        self.stopping = False
        self.pending = False

    def set(self) -> None:
        self.stopping = True

    def is_set(self) -> bool:
        return self.stopping

    def hint(self, _signum: int, _frame: Any) -> None:
        self.pending = True

    def wait(self, timeout: float | None = None) -> bool:
        return self._wait(timeout, accept_hint=False)

    def wait_for_wakeup(self, timeout: float, stop: threading.Event) -> bool:
        return self._wait(timeout, accept_hint=True) and not stop.is_set()

    def _wait(self, timeout: float | None, *, accept_hint: bool) -> bool:
        deadline = math.inf if timeout is None else time.monotonic() + timeout
        while not self.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            if accept_hint and self.pending:
                self.pending = False
                return not self.is_set()
            time.sleep(min(remaining, 0.1))
        return not accept_hint


def main(argv: list[str] | None = None) -> int:
    parser = build_argument_parser()
    args = parser.parse_args(argv)
    _validate_resident_options(args, parser)
    poller = event_scan_runtime.build_history_poller(args)
    state = AtomicPendingState(args.state_dir)
    scope_loader = lambda: load_configured_group_ids(poller.adapter)
    wakeup = (_SignalWakeup() if os.environ.get("DINGTODO_ENABLE_SIGUSR1_WAKEUP") == "1"
              and hasattr(signal, "SIGUSR1") else None)
    stop = wakeup if wakeup is not None else threading.Event()
    previous_handlers: dict[int, Any] = {}
    try:
        for sig in (signal.SIGTERM, signal.SIGINT):
            previous_handlers[sig] = signal.signal(sig, lambda _signum, _frame: stop.set())
        if wakeup is not None:
            previous_handlers[signal.SIGUSR1] = signal.signal(signal.SIGUSR1, wakeup.hint)
        return run_resident(
            poller,
            state=state,
            scope_loader=scope_loader,
            lock_path=Path(args.state_dir) / "work.lock",
            interval_seconds=args.interval_seconds,
            max_cycles=args.max_cycles,
            replay_history_events=not args.disable_event_history_replay,
            stop_event=stop,
            align_to_wall_clock=True,
            wait_for_wakeup=(wakeup.wait_for_wakeup
                             if wakeup is not None and args.max_cycles != 1 else None),
        )
    finally:
        for sig, handler in previous_handlers.items():
            signal.signal(sig, handler)


if __name__ == "__main__":
    raise SystemExit(main())
