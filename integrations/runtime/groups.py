"""Authoritative configured group scope, failing closed on any ambiguity."""
from __future__ import annotations

from typing import Any


class ScopeError(RuntimeError):
    pass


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
