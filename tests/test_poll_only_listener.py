"""Offline contracts for the polling-only listener module."""
from datetime import date

import pytest

from listener_engine import AtomicPendingState, CatchupCoordinator, _argument_parser, _worker_argv, main, run_daily_recovery


def test_recovery_retains_shared_state_and_is_once_per_day(tmp_path):
    state = AtomicPendingState(tmp_path / "state")
    calls = []
    coordinator = CatchupCoordinator(state, lambda: calls.append(1) or {"status": "COMPLETED"}, tmp_path / "work.lock")
    kwargs = dict(state=state, scope_loader=lambda: ("synthetic-group",), coordinator=coordinator, recovery_date=date(2026, 10, 9))
    assert run_daily_recovery(**kwargs)["status"] == "COMPLETED"
    assert run_daily_recovery(**kwargs)["reason"] == "daily_recovery_already_run"
    assert calls == [1]


def test_production_worker_arguments_are_preserved(tmp_path):
    args = _argument_parser().parse_args(["--state-dir", str(tmp_path), "--recover-once", "--mode", "production", "--write-ledger", "--allow-external-writes", "--pi-judgment", "--not-before", "2026-10-08T00:00:00+08:00"])
    argv = _worker_argv(args, tmp_path)
    for flag in ("--daily-recovery", "--write-ledger", "--allow-external-writes", "--pi-judgment", "--pending-event-state-dir"):
        assert flag in argv


def test_removed_entrypoints_fail_before_runtime_import(tmp_path):
    for flags in ([], ["--transport-smoke"], ["--enable-todo-events"], ["--shadow-judgment"]):
        with pytest.raises(SystemExit) as exc:
            main(["--state-dir", str(tmp_path), *flags])
        assert exc.value.code == 2
