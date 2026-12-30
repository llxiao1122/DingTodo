"""Strict JSON DWS boundary for authorized self-only recurring auto-create.

--yes is fixed only on create requests after the exact authorized schema gate.


The default transport invokes the real CLI, while tests may inject a runner
callable taking (argv, timeout) and returning a strict JSON payload or a
CompletedProcess-like object.  Importing this module performs no I/O.
"""
from __future__ import annotations

import inspect
import json
import re
import subprocess
from datetime import datetime
from typing import Any, Callable


class AutocreateDwsError(RuntimeError):
    """Base error for a failed or unverified DWS boundary operation."""


class GateBlocked(AutocreateDwsError):
    """The DWS schema security contract does not permit unattended create."""

    def __init__(self, reason: str):
        if reason not in ("user_confirmation_required", "confirmation_gate_unverified"):
            reason = "confirmation_gate_unverified"
        self.reason = reason
        super().__init__(reason)


class DedupeUnverified(AutocreateDwsError):
    """Todo search could not be proven complete and strictly shaped."""


class TodoReadError(AutocreateDwsError):
    """Todo get could not be proven complete and strictly shaped."""


class CreateUncertain(AutocreateDwsError):
    """Create transport/command outcome is unknown and must never be retried."""

    def __init__(self, reason: str):
        self.reason = reason if reason in {"timeout", "transport", "command_failed", "non_json", "non_object"} else "transport"
        super().__init__(self.reason)


def precise_due(value: str | None) -> str | None:
    """Return only a valid, explicitly zoned ISO date and minute or finer."""
    if value is None:
        return None
    if (not isinstance(value, str) or not value.strip() or value.lstrip().startswith("-")
            or any(ord(ch) < 32 or 127 <= ord(ch) <= 159 for ch in value)):
        raise ValueError("invalid due")
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2})", value):
        return None
    if value[-1] != "Z" and (int(value[-5:-3]) > 23 or int(value[-2:]) > 59):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.utcoffset() is None:
            return None
    except ValueError:
        return None
    return value


class CreateMalformed(AutocreateDwsError):
    """Create returned an unusable/malformed outcome and must never be retried."""

    def __init__(self, message: str = "create_response_malformed"):
        super().__init__(message)


class _InvokeFailure(RuntimeError):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def _strict_json(text: Any) -> Any:
    if isinstance(text, bytes):
        try:
            text = text.decode("utf-8")
        except UnicodeDecodeError:
            raise ValueError("invalid utf-8") from None
    if not isinstance(text, str) or not text.strip():
        raise ValueError("empty json")

    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate json key")
            result[key] = value
        return result

    def invalid_constant(_value):
        raise ValueError("invalid json constant")

    return json.loads(text, object_pairs_hook=unique, parse_constant=invalid_constant)


def _reject_failures(obj: dict[str, Any]) -> None:
    if not isinstance(obj, dict):
        raise ValueError("response is not an object")
    if obj.get("ok") is not None and obj.get("ok") is not True:
        raise ValueError("response not ok")
    if obj.get("outcome") not in (None, "success"):
        raise ValueError("response outcome failure")
    error = obj.get("error")
    if error not in (None, "", False):
        raise ValueError("response error")
    failures = obj.get("failures")
    if failures not in (None, [], {}):
        raise ValueError("response failures")
    for key in ("partial", "truncated"):
        if key in obj and obj[key] not in (None, False):
            raise ValueError("incomplete response")
    if "complete" in obj and obj["complete"] is not True:
        raise ValueError("incomplete response")
    for key in ("hasMore", "has_more"):
        if key in obj and obj[key] not in (None, False):
            raise ValueError("incomplete response")
    if "failedCount" in obj and obj["failedCount"] not in (0, "0"):
        raise ValueError("response failures")
    stop_reason = obj.get("stopReason")
    if stop_reason is not None:
        if not isinstance(stop_reason, str):
            raise ValueError("invalid stop reason")
        lowered = stop_reason.lower()
        if any(token in lowered for token in ("error", "fail", "timeout", "truncat", "limit", "deadline")):
            raise ValueError("incomplete response")
    for key in ("nextPageToken", "next_page_token", "nextCursor", "next_cursor", "nextToken", "next_token"):
        if key in obj and obj[key] not in (None, ""):
            raise ValueError("incomplete response")


def _unwrap(payload: Any) -> Any:
    if not isinstance(payload, dict):
        raise ValueError("response must be an object")
    _reject_failures(payload)
    if "ok" in payload:
        if payload.get("ok") is not True:
            raise ValueError("response not ok")
        if "outcome" in payload and payload.get("outcome") != "success":
            raise ValueError("response outcome failure")
        data = payload.get("data")
    elif "result" in payload:
        result = payload["result"]
        if isinstance(result, dict) and "data" in result:
            _reject_failures(result)
            data = result["data"]
        else:
            data = result
    elif "data" in payload:
        data = payload["data"]
    else:
        data = payload
    if isinstance(data, dict):
        _reject_failures(data)
    return data


def _stable_id(value: Any, *, field: str) -> str:
    if isinstance(value, bool):
        raise ValueError("invalid " + field)
    if isinstance(value, int) and value >= 0:
        text = str(value)
    elif isinstance(value, str) and value.strip() and value == value.strip():
        text = value
    else:
        raise ValueError("invalid " + field)
    if not text or any(ord(ch) < 32 or 127 <= ord(ch) <= 159 for ch in text):
        raise ValueError("invalid " + field)
    return text


def _alias_value(obj: dict[str, Any], aliases: tuple[str, ...]) -> Any:
    present = []
    for alias in aliases:
        if alias in obj:
            value = obj[alias]
            if value is None:
                raise ValueError("invalid " + alias)
            present.append(value)
    if not present:
        raise ValueError("missing field")
    first = present[0]
    if any(value != first for value in present[1:]):
        raise ValueError("conflicting alias fields")
    return first


def _todo_id(row: dict[str, Any]) -> str:
    return _stable_id(_alias_value(row, ("taskId", "task_id", "id", "todoId", "todo_id")), field="task id")


def _todo_title(row: dict[str, Any]) -> str:
    value = _alias_value(row, ("subject", "title"))
    if not isinstance(value, str) or not value.strip():
        raise ValueError("invalid title")
    return value.strip()


def _todo_done(row: dict[str, Any]) -> bool:
    value = _alias_value(row, ("isDone", "done", "completed"))
    if type(value) is not bool:
        raise ValueError("invalid done flag")
    return value


def _search_done(row: dict[str, Any]) -> bool:
    if "isDone" not in row or type(row["isDone"]) is not bool:
        raise ValueError("invalid isDone flag")
    value = row["isDone"]
    for alias in ("done", "completed"):
        if alias in row:
            if type(row[alias]) is not bool or row[alias] != value:
                raise ValueError("conflicting done fields")
    return value


def _normalize_todo_row(row: Any) -> dict[str, Any]:
    if not isinstance(row, dict):
        raise ValueError("invalid todo row")
    return {"task_id": _todo_id(row), "title": _todo_title(row), "done": _search_done(row)}


def _extract_executor_id(value: Any) -> str:
    if isinstance(value, bool):
        raise ValueError("invalid executor")
    if isinstance(value, (str, int)):
        return _stable_id(value, field="executor id")
    if isinstance(value, dict):
        for key in ("user", "employee", "staff"):
            nested = value.get(key)
            if isinstance(nested, dict):
                return _extract_executor_id(nested)
        aliases = (
            "userId", "user_id", "uid", "id", "executorId", "executor_id",
            "dingTalkUserId", "ding_talk_user_id", "openDingTalkId", "open_dingtalk_id",
            "staffId", "staff_id", "orgUserId", "org_user_id",
        )
        present = []
        for alias in aliases:
            if alias in value and value[alias] is not None:
                present.append(_stable_id(value[alias], field="executor id"))
        if not present:
            raise ValueError("executor id missing")
        if len(set(present)) != 1:
            raise ValueError("executor id ambiguous")
        return present[0]
    if isinstance(value, (list, tuple)):
        raise ValueError("invalid executor value")
    raise ValueError("invalid executor value")


def _extract_executor_ids(obj: dict[str, Any], expected_executor_id: str | None = None) -> list[str]:
    aliases = (
        "executors", "executorIds", "executor_ids", "executorList", "executor_list",
        "executorId", "executor_id", "executor",
        "assignees", "assigneeIds", "assignee_ids", "assignee",
        "owners", "ownerIds", "owner_ids", "owner",
    )
    groups: list[tuple[str, set[str]]] = []

    def collect_value(value: Any) -> list[str]:
        if isinstance(value, (list, tuple)):
            if not value:
                raise ValueError("empty executors")
            ids: list[str] = []
            for element in value:
                if isinstance(element, dict):
                    nested_aliases = (
                        "userId", "user_id", "uid", "id", "executorId", "executor_id",
                        "dingTalkUserId", "ding_talk_user_id", "openDingTalkId", "open_dingtalk_id",
                        "staffId", "staff_id",
                    )
                    found = []
                    for alias in nested_aliases:
                        if alias in element and element[alias] is not None:
                            found.append(_stable_id(element[alias], field="executor id"))
                    if not found:
                        # A nested user object is also common.
                        for nested_key in ("user", "employee", "staff"):
                            if isinstance(element.get(nested_key), dict):
                                found.append(_extract_executor_id(element[nested_key]))
                    if not found or len(set(found)) != 1:
                        raise ValueError("executor id missing or ambiguous")
                    ids.append(found[0])
                else:
                    ids.append(_extract_executor_id(element))
            return ids
        if isinstance(value, dict):
            return [_extract_executor_id(value)]
        return [_extract_executor_id(value)]

    for alias in aliases:
        if alias in obj:
            value = obj[alias]
            if value is None:
                raise ValueError("invalid executors")
            ids = collect_value(value)
            if not ids:
                raise ValueError("empty executors")
            groups.append((alias, set(ids)))
    if not groups:
        raise ValueError("executors unavailable")
    first_ids = groups[0][1]
    if any(ids != first_ids for _, ids in groups[1:]):
        raise ValueError("executor aliases conflict")
    if len(first_ids) != 1:
        raise ValueError("executor set is not self-only")
    result = sorted(first_ids)
    if expected_executor_id is not None:
        expected = _stable_id(expected_executor_id, field="expected executor id")
        if result != [expected]:
            raise ValueError("executor is not self")
    return result


def _extract_single_todo(data: Any) -> dict[str, Any]:
    candidates: list[Any] = []
    if isinstance(data, list):
        if len(data) != 1:
            raise ValueError("todo response is not unique")
        candidates.append(data[0])
    elif isinstance(data, dict):
        for key in ("todo", "task", "item"):
            if key in data:
                candidates.append(data[key])
        for key in ("todos", "tasks", "items"):
            if key in data and isinstance(data[key], list):
                if len(data[key]) != 1:
                    raise ValueError("todo response is not unique")
                candidates.append(data[key][0])
        if not candidates:
            candidates.append(data)
    else:
        raise ValueError("invalid todo response")
    if len(candidates) != 1 or not isinstance(candidates[0], dict):
        raise ValueError("invalid todo response")
    return candidates[0]


AUTHORIZED_CREATE_CONTRACT = {
    "effect": "write",
    "confirmation": "user_required",
    "idempotency": "non_idempotent",
}


def _parse_gate_contract(payload: Any) -> dict[str, str]:
    contracts: list[tuple[Any, Any, Any]] = []
    confirmations: list[str] = []
    saw_user_required = False
    seen_objects: set[int] = set()

    def walk(obj: Any) -> None:
        nonlocal saw_user_required
        if isinstance(obj, dict):
            if id(obj) in seen_objects:
                return
            seen_objects.add(id(obj))
            confirmation = obj.get("confirmation")
            if isinstance(confirmation, str):
                confirmations.append(confirmation)
                if confirmation == "user_required":
                    saw_user_required = True
            if all(key in obj for key in ("effect", "confirmation", "idempotency")):
                contracts.append((obj.get("effect"), obj.get("confirmation"), obj.get("idempotency")))
            for key in ("security", "contract", "securityContract", "security_contract", "leaf", "permission", "permissions"):
                child = obj.get(key)
                if isinstance(child, dict):
                    merged = dict(obj)
                    merged.update(child)
                    if all(k in merged for k in ("effect", "confirmation", "idempotency")):
                        contracts.append((merged.get("effect"), merged.get("confirmation"), merged.get("idempotency")))
            for value in obj.values():
                walk(value)
        elif isinstance(obj, list):
            for value in obj:
                walk(value)

    walk(payload)
    unique = list(dict.fromkeys(contracts))
    if len(unique) != 1:
        raise GateBlocked("confirmation_gate_unverified")
    effect, confirmation, idempotency = unique[0]
    if (effect, confirmation, idempotency) != (
            AUTHORIZED_CREATE_CONTRACT["effect"],
            AUTHORIZED_CREATE_CONTRACT["confirmation"],
            AUTHORIZED_CREATE_CONTRACT["idempotency"]):
        raise GateBlocked("confirmation_gate_unverified")
    if any(value != "user_required" for value in confirmations):
        raise GateBlocked("confirmation_gate_unverified")
    if not saw_user_required:
        raise GateBlocked("confirmation_gate_unverified")
    return dict(AUTHORIZED_CREATE_CONTRACT)


class AutocreateDws:
    """Bounded DWS client for todo search/read/create with a strict gate."""

    def __init__(self, executable: str = "dws", timeout: float = 60,
                 runner: Callable[..., Any] | None = None):
        if not isinstance(executable, str) or not executable.strip():
            raise ValueError("dws_executable_required")
        if not isinstance(timeout, (int, float)) or isinstance(timeout, bool) or timeout <= 0:
            raise ValueError("invalid timeout")
        if runner is not None and not callable(runner):
            raise ValueError("runner must be callable")
        self.executable = executable
        self.timeout = timeout
        self.runner = runner
        self._safe_gate = False

    def _call_runner(self, argv: list[str], timeout: float, *, allow_yes: bool = False) -> Any:
        yes_count = argv.count("--yes")
        if yes_count and (not allow_yes or yes_count != 1):
            raise ValueError("forbidden confirmation flag")
        if self.runner is None:
            return subprocess.run(argv, capture_output=True, text=True, timeout=timeout, check=False)
        try:
            signature = inspect.signature(self.runner)
        except (TypeError, ValueError):
            return self.runner(argv, timeout)
        positional = [
            parameter for parameter in signature.parameters.values()
            if parameter.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        has_varargs = any(parameter.kind == inspect.Parameter.VAR_POSITIONAL for parameter in signature.parameters.values())
        if len(positional) >= 2 or has_varargs:
            return self.runner(argv, timeout)
        if "timeout" in signature.parameters:
            return self.runner(argv, timeout=timeout)
        return self.runner(argv)

    def _run_json(self, args: list[str], *, allow_yes: bool = False) -> Any:
        yes_count = args.count("--yes")
        if yes_count and (not allow_yes or yes_count != 1):
            raise ValueError("forbidden confirmation flag")
        if allow_yes and yes_count != 1:
            raise ValueError("confirmation flag missing")
        argv = [self.executable, *args]
        if argv.count("--yes") != yes_count:
            raise ValueError("forbidden confirmation flag")
        try:
            outcome = self._call_runner(argv, self.timeout, allow_yes=allow_yes)
        except subprocess.TimeoutExpired:
            raise _InvokeFailure("timeout") from None
        except OSError:
            raise _InvokeFailure("transport") from None
        except _InvokeFailure:
            raise
        except Exception:
            raise _InvokeFailure("transport") from None
        if hasattr(outcome, "returncode") and hasattr(outcome, "stdout"):
            if outcome.returncode != 0:
                raise _InvokeFailure("command_failed")
            raw = outcome.stdout
        elif isinstance(outcome, (str, bytes, dict, list)):
            raw = outcome
        else:
            raise _InvokeFailure("transport")
        try:
            payload = _strict_json(raw) if isinstance(raw, (str, bytes)) else raw
        except (ValueError, TypeError, RecursionError):
            raise _InvokeFailure("non_json") from None
        if not isinstance(payload, dict):
            raise _InvokeFailure("non_object")
        return payload

    def verify_create_gate(self) -> dict[str, str]:
        args = ["schema", "--cli-path", "todo +create", "--compact", "--format", "json"]
        try:
            payload = self._run_json(args)
        except Exception:
            self._safe_gate = False
            raise GateBlocked("confirmation_gate_unverified") from None
        contract = _parse_gate_contract(payload)
        self._safe_gate = contract == AUTHORIZED_CREATE_CONTRACT
        if not self._safe_gate:
            raise GateBlocked("confirmation_gate_unverified")
        return contract

    def search_todos(self, query: str) -> list[dict[str, Any]]:
        if (not isinstance(query, str) or not query.strip() or "\x00" in query
                or any(ch in query for ch in ("\n", "\r"))):
            raise DedupeUnverified("todo_search_query_invalid")
        args = ["todo", "+search", "--query", query, "--max-pages", "40", "--format", "json"]
        try:
            payload = self._run_json(args)
            data = _unwrap(payload)
            if not isinstance(data, dict):
                raise ValueError("search data not object")
            _reject_failures(data)
            if data.get("complete") is not True:
                raise ValueError("search not complete")
            if "todos" in data and "tasks" in data:
                if data["todos"] != data["tasks"]:
                    raise ValueError("conflicting todo fields")
            rows = data.get("todos", data.get("tasks"))
            if not isinstance(rows, list):
                raise ValueError("todos missing")
            count = data.get("count")
            if type(count) is not int or count != len(rows):
                raise ValueError("count mismatch")
            result = []
            seen_ids: set[str] = set()
            detail_reads = 0
            for row in rows:
                if not isinstance(row, dict):
                    raise ValueError("invalid todo row")
                if "isDone" not in row and "finalStatusStage" in row:
                    if type(row["finalStatusStage"]) is not int or any(k in row for k in ("done", "completed")):
                        raise ValueError("invalid search status")
                    detail_reads += 1
                    if detail_reads > 40:
                        raise ValueError("too many detail reads")
                    task_id = _todo_id(row)
                    if task_id.startswith("-") or task_id in seen_ids:
                        raise ValueError("invalid or duplicate task id")
                    title = _todo_title(row)
                    detail = _extract_single_todo(_unwrap(self._run_json(
                        ["todo", "+get", "--task-id", task_id, "--format", "json"])))
                    if _todo_id(detail) != task_id or _todo_title(detail) != title:
                        raise ValueError("search detail mismatch")
                    normalized = {"task_id": task_id, "title": title, "done": _todo_done(detail)}
                elif "finalStatusStage" in row:
                    raise ValueError("unverifiable status conflict")
                else:
                    normalized = _normalize_todo_row(row)
                if normalized["task_id"] in seen_ids:
                    raise ValueError("duplicate task id")
                seen_ids.add(normalized["task_id"])
                result.append(normalized)
            return result
        except DedupeUnverified:
            raise
        except Exception:
            raise DedupeUnverified("todo_search_unverified") from None

    def _verify_created_self(self, row: dict[str, Any], wanted: str, title: str,
                             expected: str, executor_ids: list[str]) -> bool:
        identity = self._run_json(["contact", "user", "get-self", "--format", "json"])
        if identity.get("success") is not True:
            raise ValueError("self identity unavailable")
        users = _unwrap(identity)
        if not isinstance(users, list) or len(users) != 1 or not isinstance(users[0], dict):
            raise ValueError("self identity unavailable")
        model = users[0].get("orgEmployeeModel", users[0])
        if not isinstance(model, dict) or _stable_id(model.get("userId"), field="self id") != expected:
            raise ValueError("self identity mismatch")
        creator = _stable_id(row.get("creatorId"), field="creator id")
        if executor_ids != [creator]:
            raise ValueError("creator executor mismatch")
        def info_id(info: Any) -> str:
            if not isinstance(info, dict):
                raise ValueError("invalid identity info")
            ids = []
            for key in ("userId", "user_id", "uid", "id", "executorId", "executor_id",
                        "dingTalkUserId", "ding_talk_user_id", "openDingTalkId", "open_dingtalk_id",
                        "staffId", "staff_id", "orgUserId", "org_user_id"):
                if key in info:
                    ids.append(_stable_id(info[key], field="info id"))
            for key in ("user", "employee", "staff"):
                if key in info:
                    ids.append(info_id(info[key]))
            if not ids or any(value != ids[0] for value in ids):
                raise ValueError("identity info conflict")
            return ids[0]

        if "creatorInfo" in row and info_id(row["creatorInfo"]) != creator:
            raise ValueError("creator info conflict")
        if "executorInfos" in row:
            infos = row["executorInfos"]
            if not isinstance(infos, list) or len(infos) != 1 or info_id(infos[0]) != creator:
                raise ValueError("executor info conflict")
        data = _unwrap(self._run_json(["todo", "+created-todos", "--format", "json"]))
        if not isinstance(data, dict) or not isinstance(data.get("created"), list):
            raise ValueError("created list unavailable")
        matches = [item for item in data["created"]
                   if isinstance(item, dict) and _todo_id(item) == wanted]
        if len(matches) != 1 or _todo_title(matches[0]) != title:
            raise ValueError("created list mismatch")
        return True

    def get_todo(self, task_id: str, expected_executor_id: str | None = None) -> dict[str, Any]:
        try:
            wanted = _stable_id(task_id, field="task id")
        except ValueError:
            raise TodoReadError("todo_get_invalid_id") from None
        if wanted.startswith("-"):
            raise TodoReadError("todo_get_invalid_id")
        args = ["todo", "+get", "--task-id", wanted, "--format", "json"]
        try:
            payload = self._run_json(args)
            data = _unwrap(payload)
            row = _extract_single_todo(data)
            normalized_id = _todo_id(row)
            if normalized_id != wanted:
                raise ValueError("task id mismatch")
            title = _todo_title(row)
            done = _todo_done(row)
            executor_ids = _extract_executor_ids(row)
            if expected_executor_id is not None:
                expected = _stable_id(expected_executor_id, field="expected executor id")
                if executor_ids != [expected]:
                    try:
                        self._verify_created_self(row, wanted, title, expected, executor_ids)
                    except Exception:
                        raise TodoReadError("todo_get_executor_mismatch") from None
                    executor_ids = [expected]
            return {"task_id": normalized_id, "title": title, "done": done, "executor_ids": executor_ids}
        except TodoReadError:
            raise
        except Exception:
            raise TodoReadError("todo_get_unverified") from None

    def create_todo(self, title: str, executor_id: str, due: str | None = None, *,
                    self_executor_id: str | None = None) -> dict[str, str]:
        if (not isinstance(title, str) or not title.strip() or title.strip().startswith("-")
                or any(ord(ch) < 32 or 127 <= ord(ch) <= 159 for ch in title)):
            raise ValueError("invalid title")
        try:
            executor = _stable_id(executor_id, field="executor id")
        except ValueError:
            raise ValueError("invalid executor id") from None
        if executor.startswith("-"):
            raise ValueError("invalid executor id")
        if self_executor_id is not None:
            try:
                expected = _stable_id(self_executor_id, field="self executor id")
            except ValueError:
                raise ValueError("invalid self executor id") from None
            if expected.startswith("-") or executor != expected:
                raise ValueError("executor must be self")
        due = precise_due(due)
        if not self._safe_gate:
            self.verify_create_gate()
        args = ["todo", "+create", "--title", title, "--executors", executor]
        if due is not None:
            args.extend(["--due", due])
        args.extend(["--format", "json", "--yes"])
        try:
            payload = self._run_json(args, allow_yes=True)
        except _InvokeFailure as exc:
            raise CreateUncertain(exc.reason) from None
        except Exception:
            raise CreateUncertain("transport") from None
        try:
            data = _unwrap(payload)
            row = _extract_single_todo(data)
            task_id = _todo_id(row)
            return {"task_id": task_id}
        except Exception:
            raise CreateMalformed("create_response_malformed") from None


DwsAutoCreate = AutocreateDws


def search_todos(query: str, *, executable: str = "dws", timeout: float = 60,
                 runner: Callable[..., Any] | None = None) -> list[dict[str, Any]]:
    return AutocreateDws(executable=executable, timeout=timeout, runner=runner).search_todos(query)


def get_todo(task_id: str, expected_executor_id: str | None = None, *, executable: str = "dws",
             timeout: float = 60, runner: Callable[..., Any] | None = None) -> dict[str, Any]:
    return AutocreateDws(executable=executable, timeout=timeout, runner=runner).get_todo(
        task_id, expected_executor_id=expected_executor_id)


def create_todo(title: str, executor_id: str, due: str | None = None, *, executable: str = "dws",
                timeout: float = 60, runner: Callable[..., Any] | None = None,
                self_executor_id: str | None = None) -> dict[str, str]:
    return AutocreateDws(executable=executable, timeout=timeout, runner=runner).create_todo(
        title, executor_id, due=due, self_executor_id=self_executor_id)
