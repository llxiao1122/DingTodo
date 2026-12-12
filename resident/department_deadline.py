"""Isolated policy for exact department end-of-workday deadline phrases.

Inject live_runner.calendar_gate as calendar_gate; no runtime override is enabled.
None means not applicable. DeadlineBlocked means the caller must review and must
not fall back to the legacy parser for this phrase.
"""
from datetime import datetime, time
from typing import Any, Callable
from zoneinfo import ZoneInfo

SHANGHAI = ZoneInfo("Asia/Shanghai")


class DeadlineBlocked(ValueError):
    """The recognized phrase cannot safely produce a deadline."""


def department_deadline(phrase: str, source_time: datetime, now: datetime,
                        config: dict[str, Any], *,
                        calendar_gate: Callable[..., dict[str, Any]]) -> tuple[str, str] | None:
    """Return (local date, ISO deadline), or None only for an unrelated phrase.

    Both timestamps must be timezone-aware; source_time anchors the local date,
    while now checks expiry. A blocked recognized phrase raises DeadlineBlocked.
    """
    if phrase not in ("下班前", "今天下班前"):
        return None
    if (not isinstance(source_time, datetime) or source_time.utcoffset() is None
            or not isinstance(now, datetime) or now.utcoffset() is None):
        raise DeadlineBlocked("timezone_aware_timestamps_required")
    local_source = source_time.astimezone(SHANGHAI)
    day = local_source.date()
    deadline = datetime.combine(day, time(17), SHANGHAI)
    if now >= deadline or source_time >= deadline:
        raise DeadlineBlocked("deadline_expired")
    try:
        gate = calendar_gate(config, day, allow_runtime_override=False)
    except Exception as exc:
        raise DeadlineBlocked("calendar_unavailable") from exc
    if not isinstance(gate, dict) or gate.get("allowed") is not True:
        if isinstance(gate, dict) and gate.get("day_type") in ("holiday", "weekend", "休息日", "节假日"):
            raise DeadlineBlocked("deadline_nonworkday")
        raise DeadlineBlocked("calendar_not_workday_or_ambiguous")
    return day.isoformat(), deadline.isoformat(timespec="seconds")
