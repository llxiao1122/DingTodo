"""Bounded, read-only lookup provider for the work-suggestion agent.

The provider is constructed with the trusted batch metadata, the configured
source module, the read-only DWS todo boundary and a scoped case store.  No
I/O happens at import time or while constructing the provider.  Every lookup
is validated as plain text and bounded before being returned to ``agent.py``.
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parent.parent
for _path in (ROOT / "vendor", ROOT):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from integrations import autocreate_sources  # noqa: E402

TOOLS = frozenset({
    "search_messages",
    "get_context",
    "search_tasks",
    "search_cases",
    "get_work_context",
})

QUERY_PATTERN = re.compile(r"[\w\u3400-\u9fff -]{1,60}\Z")

MAX_QUERY_CHARS = 60
LOOKBACK_DAYS = 14
LOOKBACK_MS = LOOKBACK_DAYS * 24 * 60 * 60 * 1000
MAX_HISTORY_CALLS = 8
MAX_HISTORY_ROWS = 1000
MAX_STORE_ROWS = 1000
MAX_ITEMS = 20
MAX_RESULT_CHARS = 18000  # leaves headroom below agent.MAX_RESPONSE (20000)
MAX_MESSAGE_CHARS = 800
MAX_TASK_CHARS = 300
MAX_CASE_CHARS = 400
MAX_BACKGROUND_CHARS = 3500

# Fixed, local, explicitly approved whitelist.  No caller-supplied path is
# accepted anywhere in this module.
WORK_CONTEXT_FILES = (
    (
        "工作研判规则",
        "/PATH/TO/CONFIGURE/skills/example-work/SKILL.md",
    ),
    (
        "示例工班组织与工作关系图",
        "/PATH/TO/CONFIGURE/notes/example-team-roles.md",
    ),
    (
        "示例工班派单、轮换与交接规范",
        "/PATH/TO/CONFIGURE/notes/example-team-handover.md",
    ),
)

_SENSITIVE_CASE_KEY = re.compile(
    r"(?i)secret|token|password|passwd|credential|auth|cookie|session|"
    r"path|file|attachment|url|link|phone|email|group|message|sender|"
    r"user_id|uid|raw|sql"
)


class LookupProviderError(RuntimeError):
    """Base error for a failed or incomplete lookup boundary."""

    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


class LookupUnavailable(LookupProviderError):
    """The requested read-only source is currently unavailable."""


class LookupIncomplete(LookupProviderError):
    """The source result could not be proven complete."""


def _valid_text(value: Any, *, maximum: int = 200) -> bool:
    return (
        isinstance(value, str)
        and bool(value.strip())
        and len(value) <= maximum
        and not any(ord(ch) < 32 for ch in value)
    )


def _validate_metadata(metadata: Any) -> dict[str, dict[str, Any]]:
    if not isinstance(metadata, dict):
        raise ValueError("invalid metadata")
    trusted: dict[str, dict[str, Any]] = {}
    for source_id, meta in metadata.items():
        if not _valid_text(source_id, maximum=200):
            raise ValueError("invalid source id")
        if not isinstance(meta, dict):
            raise ValueError("invalid metadata")
        source_key = meta.get("source_key")
        group = meta.get("group")
        message_id = meta.get("message_id")
        timestamp = meta.get("time")
        sender_is_self = meta.get("sender_is_self")
        if not _valid_text(source_key, maximum=400):
            raise ValueError("invalid metadata")
        if not _valid_text(group, maximum=400) or group.startswith("-"):
            raise ValueError("invalid metadata")
        if not _valid_text(message_id, maximum=400):
            raise ValueError("invalid metadata")
        if type(timestamp) is not int or timestamp < 0:
            raise ValueError("invalid metadata")
        if type(sender_is_self) is not bool:
            raise ValueError("invalid metadata")
        trusted[source_id] = {
            "source_key": source_key,
            "group": group,
            "message_id": message_id,
            "time": timestamp,
            "sender_is_self": sender_is_self,
        }
    return trusted


def _validate_query(query: Any) -> str:
    if not isinstance(query, str) or not query or len(query) > MAX_QUERY_CHARS:
        raise ValueError("invalid query")
    if query != query.strip() or query.startswith("-"):
        raise ValueError("invalid query")
    if not QUERY_PATTERN.fullmatch(query):
        raise ValueError("invalid query")
    if "\x00" in query or any(ch in query for ch in ("\n", "\r")):
        raise ValueError("invalid query")
    return query


def _metadata_identifiers(trusted: dict[str, dict[str, Any]]) -> tuple[str, ...]:
    identifiers = set()
    for meta in trusted.values():
        for key in ("source_key", "group", "message_id"):
            value = meta.get(key)
            if isinstance(value, str) and value:
                identifiers.add(value)
    return tuple(sorted(identifiers, key=len, reverse=True))


def _redact(
    text: str,
    identifiers: tuple[str, ...],
    *,
    maximum: int,
) -> str:
    try:
        safe = autocreate_sources.redact_text(text, identifiers=identifiers)
    except ValueError:
        raise LookupUnavailable("redaction_failed") from None
    if len(safe) > maximum:
        safe = safe[: maximum - 12] + "\n…[已截断]"
    return safe


def _fit_rows(
    rows: list[dict[str, Any]],
    *,
    maximum_items: int = MAX_ITEMS,
    maximum_text: int = MAX_CASE_CHARS,
) -> list[dict[str, Any]]:
    fitted: list[dict[str, Any]] = []
    for row in rows[:maximum_items]:
        clean: dict[str, Any] = {}
        for key, value in row.items():
            if isinstance(value, str) and len(value) > maximum_text:
                value = value[: maximum_text - 12] + "…[已截断]"
            clean[str(key)] = value
        fitted.append(clean)
    while fitted and len(
        json.dumps(fitted, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    ) > MAX_RESULT_CHARS:
        fitted.pop()
    if rows and not fitted:
        raise LookupIncomplete("result_size_limit")
    return fitted


def _history_module(source: Any) -> Any:
    if (
        source is not None
        and callable(getattr(source, "_dependencies", None))
        and callable(getattr(source, "_read_history", None))
    ):
        return source
    return autocreate_sources


def _source_scope(source: Any) -> str | None:
    if source is None or source is autocreate_sources:
        return None
    scope_fn = getattr(source, "scope", None)
    if not callable(scope_fn):
        return None
    try:
        value = scope_fn()
    except Exception:
        raise LookupUnavailable("scope_unavailable") from None
    if not isinstance(value, str) or not value.strip():
        raise LookupUnavailable("scope_unavailable")
    return value


def _extract_history_items(
    module: Any,
    group: str,
    start_ms: int,
    end_ms: int,
) -> list[dict[str, Any]]:
    try:
        deps = module._dependencies()
        result = module._read_history(deps, group, start_ms, end_ms)
    except ValueError as exc:
        message = str(exc)
        if message == "history incomplete":
            raise LookupIncomplete("history_incomplete") from None
        if message == "target group not configured":
            raise LookupUnavailable("history_scope_unavailable") from None
        raise LookupUnavailable("history_unavailable") from None
    except LookupProviderError:
        raise
    except Exception:
        raise LookupUnavailable("history_unavailable") from None
    if not isinstance(result, tuple) or len(result) != 3:
        raise LookupUnavailable("history_invalid")
    user, configured, rows = result
    if (
        not isinstance(user, dict)
        or not _valid_text(user.get("user_id"), maximum=400)
        or not isinstance(rows, list)
        or group not in configured
    ):
        raise LookupUnavailable("history_invalid")
    if len(rows) > MAX_HISTORY_ROWS:
        raise LookupIncomplete("history_row_limit")
    items: list[dict[str, Any]] = []
    for row in rows:
        try:
            extracted = autocreate_sources._extract_message(
                row, group, user, configured, start_ms, end_ms
            )
        except Exception:
            raise LookupUnavailable("history_invalid") from None
        if extracted is None:
            continue
        _alias, safe_text, meta, _mid, _raw = extracted
        header, separator, body = safe_text.partition("\n")
        if not separator:
            body = safe_text
        if "本人发出" in header:
            sender = "本人"
        elif "发送者非本人" in header:
            sender = "其他成员"
        else:
            sender = "未知"
        items.append({
            "time": meta["time"],
            "sender": sender,
            "text": body,
        })
    items.sort(key=lambda item: item["time"])
    return items


def _search_tasks(
    dws: Any,
    query: str,
    identifiers: tuple[str, ...],
) -> list[dict[str, Any]]:
    if dws is None or not callable(getattr(dws, "search_todos", None)):
        raise LookupUnavailable("todo_unavailable")
    try:
        rows = dws.search_todos(query)
    except Exception:
        raise LookupUnavailable("todo_unavailable") from None
    if not isinstance(rows, list):
        raise LookupUnavailable("todo_invalid")
    if len(rows) > MAX_STORE_ROWS:
        raise LookupIncomplete("todo_result_limit")
    result: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            raise LookupUnavailable("todo_invalid")
        title = row.get("title")
        done = row.get("done")
        if (
            not isinstance(title, str)
            or not title.strip()
            or type(done) is not bool
        ):
            raise LookupUnavailable("todo_invalid")
        result.append({
            "title": _redact(title.strip(), identifiers, maximum=MAX_TASK_CHARS),
            "status": "已完成" if done else "未完成",
        })
    return _fit_rows(result, maximum_text=MAX_TASK_CHARS)


def _search_cases(
    store: Any,
    query: str,
    identifiers: tuple[str, ...],
) -> list[dict[str, Any]]:
    if store is None or not callable(getattr(store, "search", None)):
        raise LookupUnavailable("case_store_unavailable")
    try:
        rows = store.search(query)
    except Exception:
        raise LookupUnavailable("case_store_unavailable") from None
    if not isinstance(rows, list):
        raise LookupUnavailable("case_store_invalid")
    if len(rows) > MAX_STORE_ROWS:
        raise LookupIncomplete("case_result_limit")
    result: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            raise LookupUnavailable("case_store_invalid")
        case_id = row.get("case_id")
        if (
            not isinstance(case_id, str)
            or not case_id.strip()
            or len(case_id) > 200
            or any(ord(ch) < 32 for ch in case_id)
        ):
            raise LookupUnavailable("case_store_invalid")
        if case_id in seen:
            continue
        seen.add(case_id)
        clean: dict[str, Any] = {"case_id": case_id}
        for key, value in row.items():
            if key == "case_id" or len(clean) >= 12:
                continue
            if (
                not isinstance(key, str)
                or not key.strip()
                or len(key) > 64
                or any(ord(ch) < 32 for ch in key)
                or _SENSITIVE_CASE_KEY.search(key)
            ):
                continue
            if key == "timeline" and isinstance(value, list):
                timeline = []
                for event in value[:5]:
                    if not isinstance(event, dict):
                        continue
                    safe_event: dict[str, Any] = {}
                    for event_key in ("time", "type", "summary"):
                        event_value = event.get(event_key)
                        if event_key == "summary" and isinstance(event_value, str):
                            safe_event[event_key] = _redact(
                                event_value, identifiers, maximum=200
                            )
                        elif event_key == "type" and isinstance(event_value, str):
                            safe_event[event_key] = _redact(
                                event_value, identifiers, maximum=80
                            )
                        elif event_key == "time" and type(event_value) is int:
                            safe_event[event_key] = event_value
                    if safe_event:
                        timeline.append(safe_event)
                clean["timeline"] = timeline
            elif isinstance(value, bool) or value is None:
                clean[key] = value
            elif isinstance(value, int):
                clean[key] = value
            elif isinstance(value, str):
                clean[key] = _redact(value, identifiers, maximum=MAX_CASE_CHARS)
        result.append(clean)
    return _fit_rows(result, maximum_text=MAX_CASE_CHARS)


LEGACY_BOUNDARY = "## 调用边界"


def _background_paragraphs(text: str) -> list[str]:
    blocks: list[str] = []
    current: list[str] = []
    in_fence = False
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("```"):
            in_fence = not in_fence
        if not stripped and not in_fence:
            if current:
                blocks.append("\n".join(current).strip())
                current = []
            continue
        current.append(line)
    if current:
        blocks.append("\n".join(current).strip())

    paragraphs: list[str] = []
    pending: list[str] = []
    for block in blocks:
        if not block:
            continue
        lines = [line for line in block.splitlines() if line.strip()]
        if lines and all(line.lstrip().startswith("#") for line in lines):
            pending.append(block)
            continue
        if pending:
            paragraphs.append("\n".join(pending + [block]))
            pending = []
        else:
            paragraphs.append(block)
    if pending:
        paragraphs.append("\n".join(pending))
    return paragraphs


def _query_terms(query: str) -> tuple[str, ...]:
    folded = query.casefold()
    terms = {folded}
    for word in re.findall(r"[a-z0-9_]{2,}", folded):
        terms.add(word)
    for run in re.findall(r"[\u3400-\u9fff]+", folded):
        if len(run) == 1:
            terms.add(run)
            continue
        for index in range(len(run) - 1):
            terms.add(run[index:index + 2])
    return tuple(terms)


def _paragraph_score(text: str, query: str, terms: tuple[str, ...]) -> int:
    folded = text.casefold()
    needle = query.casefold()
    score = folded.count(needle) * max(len(needle), 1) * 8
    for term in terms:
        if term == needle:
            continue
        count = folded.count(term)
        if count:
            score += count * len(term)
    return score


def _select_background_paragraphs(paragraphs: list[str], query: str) -> list[str]:
    if not paragraphs:
        return []
    terms = _query_terms(query)
    scored = [
        (_paragraph_score(paragraph, query, terms), index, paragraph)
        for index, paragraph in enumerate(paragraphs)
    ]
    matched = [item for item in scored if item[0] > 0]
    if matched:
        candidates = sorted(matched, key=lambda item: (-item[0], item[1]))
    else:
        candidates = [(0, index, paragraph) for index, paragraph in enumerate(paragraphs)]
    chosen: list[int] = []
    used = 0
    for _score, index, paragraph in candidates:
        cost = len(paragraph) + (2 if chosen else 0)
        if chosen and used + cost > MAX_BACKGROUND_CHARS:
            continue
        if not chosen and len(paragraph) > MAX_BACKGROUND_CHARS:
            if not matched:
                chosen.append(index)
                break
            continue
        chosen.append(index)
        used += cost
        if used >= MAX_BACKGROUND_CHARS:
            break
    if not chosen:
        chosen = [candidates[0][1]]
    return [paragraphs[index] for index in sorted(chosen)]


def _work_context(
    identifiers: tuple[str, ...],
    query: str,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    missing: list[str] = []
    for title, path in WORK_CONTEXT_FILES:
        try:
            raw = Path(path).read_text(encoding="utf-8")
        except Exception:
            missing.append(title)
            continue
        if not isinstance(raw, str) or not raw.strip():
            missing.append(title)
            continue
        raw = raw.split(LEGACY_BOUNDARY, 1)[0]
        paragraphs = _background_paragraphs(raw)
        selected = _select_background_paragraphs(paragraphs, query)
        if not selected:
            missing.append(title)
            continue
        joined = "\n\n".join(selected)
        safe = _redact(joined, identifiers, maximum=MAX_BACKGROUND_CHARS)
        safe = re.sub(
            r"(?<![\w.])/(?:root|home|etc|var|tmp|usr|opt|srv|mnt|proc|sys)/"
            r"[^\s`)\]}>，。；;]*",
            "[路径]",
            safe,
        )
        rows.append({
            "source": "获批职责背景",
            "title": title,
            "text": safe,
        })
    if not rows:
        raise LookupUnavailable("work_context_unavailable")
    if missing:
        raise LookupIncomplete("work_context_incomplete")
    return _fit_rows(rows, maximum_text=MAX_BACKGROUND_CHARS)


def make_lookup(
    metadata: dict[str, Any],
    source: Any,
    dws: Any,
    store: Any,
) -> Callable[[str, str, str], list[dict[str, Any]]]:
    """Build a bounded read-only ``lookup(tool, source_id, query)`` callable."""
    trusted = _validate_metadata(metadata)
    identifiers = _metadata_identifiers(trusted)
    history_cache: dict[tuple[str, int, int], list[dict[str, Any]]] = {}
    history_calls = 0

    def _history(source_id: str) -> list[dict[str, Any]]:
        nonlocal history_calls
        meta = trusted[source_id]
        group = meta["group"]
        anchor = meta["time"]
        if anchor <= 0:
            raise LookupUnavailable("history_window_unavailable")
        start_ms = max(0, anchor - LOOKBACK_MS)
        end_ms = anchor
        if start_ms >= end_ms:
            raise LookupUnavailable("history_window_unavailable")
        cache_key = (group, start_ms, end_ms)
        if cache_key in history_cache:
            return [dict(item) for item in history_cache[cache_key]]
        if history_calls >= MAX_HISTORY_CALLS:
            raise LookupUnavailable("history_call_limit")
        history_calls += 1
        before_scope = _source_scope(source)
        module = _history_module(source)
        items = _extract_history_items(module, group, start_ms, end_ms)
        after_scope = _source_scope(source)
        if before_scope is not None and after_scope != before_scope:
            raise LookupUnavailable("scope_changed")
        history_cache[cache_key] = items
        return [dict(item) for item in items]

    def lookup(tool: str, source_id: str, query: str) -> list[dict[str, Any]]:
        if not isinstance(tool, str) or tool not in TOOLS:
            raise ValueError("invalid tool")
        if not isinstance(source_id, str) or source_id not in trusted:
            raise ValueError("invalid source")
        validated_query = _validate_query(query)
        if tool in ("search_messages", "get_context"):
            items = _history(source_id)
            if tool == "search_messages":
                needle = validated_query.casefold()
                matched = [
                    item for item in items
                    if needle in item["text"].casefold()
                ]
                matched = list(reversed(matched[-MAX_ITEMS:]))
                return _fit_rows(matched, maximum_text=MAX_MESSAGE_CHARS)
            context = items[-MAX_ITEMS:]
            return _fit_rows(context, maximum_text=MAX_MESSAGE_CHARS)
        if tool == "search_tasks":
            return _search_tasks(dws, validated_query, identifiers)
        if tool == "search_cases":
            return _search_cases(store, validated_query, identifiers)
        return _work_context(identifiers, validated_query)

    return lookup
