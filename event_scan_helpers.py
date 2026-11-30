"""Pure helpers for group selection and historical scan cursors."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import re
import unicodedata
from typing import Any, Iterable

from event_normalization import _as_text

CHINA_TZ = timezone(timedelta(hours=8))


def should_process_group(conversation_id: str, group_map: dict[str, str]) -> bool:
    return _as_text(conversation_id) in group_map


def _local_datetime(value: str) -> datetime:
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=CHINA_TZ)
    return parsed.astimezone(CHINA_TZ).replace(tzinfo=None)


def _possible_cross_group_repeat(event: dict[str, Any], prior_messages: list[dict[str, Any]]) -> bool:
    """Hold an identical, recently repeated notice for review before another write."""
    sender_id = _as_text(event.get("sender_id"))
    conversation_id = _as_text(event.get("conversation_id"))
    text = _as_text(event.get("text"))
    if not sender_id or not conversation_id or not text or len(text) > 4000:
        return False

    def fingerprint(value: str) -> str:
        value = unicodedata.normalize("NFKC", value)
        return re.sub(r"\s+", "", re.sub(r"@[^\s@]+", "", value))

    normalized = fingerprint(text)
    if len(normalized) < 20:
        return False
    try:
        current_time = _local_datetime(event.get("create_time"))
    except (TypeError, ValueError):
        return False
    for prior in prior_messages:
        if (prior.get("planned_decision") != "CREATE"
                or _as_text(prior.get("sender_id")) != sender_id
                or not _as_text(prior.get("conversation_id"))
                or _as_text(prior.get("conversation_id")) == conversation_id):
            continue
        prior_text = _as_text(prior.get("text"))
        if not prior_text or len(prior_text) > 4000 or fingerprint(prior_text) != normalized:
            continue
        try:
            elapsed = (current_time - _local_datetime(prior.get("create_time"))).total_seconds()
        except (TypeError, ValueError):
            continue
        if 0 <= elapsed <= 600:
            return True
    return False


def _max_cursor(events: Iterable[dict[str, Any]]) -> tuple[str, str] | None:
    usable = [event for event in events if event.get("create_time") and event.get("message_id")]
    if not usable:
        return None
    chosen = max(usable, key=lambda item: (_local_datetime(item["create_time"]), item["message_id"]))
    return _local_datetime(chosen["create_time"]).isoformat(sep=" "), str(chosen["message_id"])
