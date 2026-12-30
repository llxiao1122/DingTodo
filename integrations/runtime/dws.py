"""Minimal read-only DWS boundary copied from the pinned resident behavior."""
from __future__ import annotations

import subprocess
import time
from typing import Any

from .dws_runtime import DwsInvocationError, run_dws_json


class DwsError(RuntimeError):
    pass


class DwsReadError(RuntimeError):
    pass


def _result(payload: dict[str, Any]) -> Any:
    if isinstance(payload.get("result"), dict) and "data" in payload["result"]:
        return payload["result"]["data"]
    if "data" in payload and isinstance(payload["data"], dict):
        data = payload["data"]
        return data.get("result", data)
    return payload.get("result")


class DwsClient:
    """Read-only identity wrapper; no write command is exposed."""

    def __init__(self, executable: str = "dws", timeout: int = 60):
        self.executable = executable
        self.timeout = timeout

    def _run(self, args: list[str]) -> dict[str, Any]:
        try:
            payload = run_dws_json(args, executable=self.executable, timeout=self.timeout)
        except DwsInvocationError as exc:
            if exc.reason == "dws_non_json_response":
                raise DwsError("dws returned a non-JSON response") from None
            raise DwsError("dws command failed") from None
        if not isinstance(payload, dict):
            raise DwsError("dws response must be an object")
        return payload

    def get_self(self) -> dict[str, str]:
        payload = self._run(["contact", "user", "get-self"])
        rows = _result(payload) or []
        if not isinstance(rows, list) or len(rows) != 1:
            raise DwsError("current user response is not unique")
        model = rows[0].get("orgEmployeeModel") or rows[0]
        return {
            "name": str(model.get("orgUserName") or model.get("name") or ""),
            "user_id": str(model.get("userId") or ""),
        }


def is_complete_ledger(payload: dict[str, Any]) -> bool:
    failures = payload.get("failures") or []
    stop_reason = str(payload.get("stopReason") or "").lower()
    try:
        failed_count = int(payload.get("failedCount") or 0)
    except (TypeError, ValueError):
        return False
    bad_stop = any(token in stop_reason for token in ("error", "fail", "timeout", "truncat", "limit"))
    return (
        payload.get("complete") is True
        and payload.get("hasMore") is False
        and failed_count == 0
        and payload.get("partial") is not True
        and payload.get("truncated") is not True
        and not failures
        and not bad_stop
    )


def _resumable(page: Any) -> bool:
    if not isinstance(page, dict):
        return False
    token = page.get('nextPageToken')
    return (
        page.get('complete') is False and page.get('hasMore') is True
        and isinstance(token, str) and 0 < len(token) <= 32768
        and token.isascii() and token.isprintable() and not any(c.isspace() for c in token)
        and isinstance(page.get('messages'), list)
        and not page.get('failures') and not page.get('error')
        and page.get('failedCount', 0) in (0, '0')
        and page.get('stopReason') in ('page_limit', 'page_limit_reached',
                                      'pagination_limit_reached', 'deadline_exceeded', 'request_deadline_exceeded')
    )


class DingTalkReader:
    def __init__(self, executable: str = "dws", timeout: int = 120):
        self.executable = executable
        self.timeout = timeout

    def _read_history(self, args: list[str]) -> dict[str, Any]:
        # Checkpoints belong to one fixed query and share its timeout budget.
        deadline = time.monotonic() + self.timeout
        seen: set[str] = set()
        rows: dict[str, dict[str, Any]] = {}
        suffix: list[str] = []
        for attempt in range(4):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise DwsReadError('dws_history_budget_exhausted')
            try:
                page = run_dws_json(args + suffix, executable=self.executable,
                                    timeout=remaining, accept_partial_history=_resumable)
            except (subprocess.TimeoutExpired, OSError, ValueError):
                raise DwsReadError('dws_read_failed') from None
            if not isinstance(page, dict):
                raise DwsReadError('dws_read_failed')
            done = is_complete_ledger(page)
            if done and (page.get('nextPageToken') or page.get('error')
                         or 'deadline' in str(page.get('stopReason')).lower()):
                raise DwsReadError('dws_history_inconsistent')
            if done and not seen:
                return page
            if not done and (not _resumable(page) or attempt == 3 or page['nextPageToken'] in seen):
                return {k: v for k, v in page.items() if k not in ('nextPageToken', 'nextPage')}
            if not isinstance(page.get('messages'), list):
                raise DwsReadError('dws_message_page_invalid')
            for row in page['messages']:
                if not isinstance(row, dict):
                    raise DwsReadError('dws_message_page_invalid')
                key = str(row.get('messageId') or row.get('message_id') or '').strip()
                if not key or (key in rows and rows[key] != row):
                    raise DwsReadError('dws_history_identity_conflict')
                rows[key] = row
            if done:
                return dict(page, messages=list(rows.values()))
            token = page['nextPageToken']
            seen.add(token)
            suffix = ['--page-token', token]
        raise DwsReadError('dws_history_budget_exhausted')
