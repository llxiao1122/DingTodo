"""Narrow deterministic rules for explicit, owner-scoped follow-up requests."""

from __future__ import annotations

import re
import unicodedata
from typing import Any


_STATUS_ONLY_RE = re.compile(
    r"^(?:收到|知道了|好的|OK|已完成|已处理|搞定|完成了|已办结|已结束|"
    r"已检查|已核查|已核对|已反馈|已报送|已上报|没有问题|无异常|未发现问题)"
    r"[。.!！?？\s]*$",
    re.IGNORECASE,
)
_SCOPE_TERMS = (
    "铁炉西工班",
    "铁炉西工班成员",
    "各工班",
    "所有工班",
    "各班组",
    "工班成员",
    "工班人员",
    "全员",
    "全体人员",
    "所有人",
    "@全体",
    "@所有人",
)
_ATTENDANCE_RE = re.compile(r"考勤|出勤|打卡|签到|缺勤|漏打卡|未打卡|迟到|早退")
_CHECK_RE = re.compile(r"检查|核查|核对|核验|查验|统计|确认|排查|筛查|梳理|核实")
_FEEDBACK_RE = re.compile(r"反馈|汇报|报送|上报|回复|报告")
_ACTION_SPAN_RE = re.compile(
    rf"(?P<check>{_CHECK_RE.pattern})[^。！？!?\n]{{0,64}}(?P<feedback>{_FEEDBACK_RE.pattern})"
)
_COMPLETED_CHECK_AND_REPORT_RE = re.compile(
    rf"(?:已经?|刚刚)\s*(?:{_CHECK_RE.pattern})[^。！？!?\n]{{0,48}}"
    rf"(?:并|后|之后)?\s*(?:已经?|完成|已)?\s*(?:{_FEEDBACK_RE.pattern})"
)
_REQUEST_CUE_RE = re.compile(r"请|需要|麻烦|务必|安排|负责|要求|需|应")


def is_bare_status(text: Any) -> bool:
    """Return true only for a complete message that reports status or receipt."""
    normalized = unicodedata.normalize("NFKC", "" if text is None else str(text)).strip()
    return bool(normalized and _STATUS_ONLY_RE.fullmatch(normalized))


def _contains_non_image_resource(value: Any) -> bool:
    if isinstance(value, dict):
        kinds = {
            str(value.get(key) or "").casefold()
            for key in ("resourceIdType", "resource_id_type", "resourceType", "resource_type", "type")
            if value.get(key)
        }
        content_type = str(
            value.get("contentType")
            or value.get("content_type")
            or value.get("mimeType")
            or ""
        ).casefold()
        has_resource_id = any(value.get(key) for key in ("resourceId", "resource_id", "mediaId", "media_id"))
        if kinds & {"file", "attachment", "fileid", "file_id"} or content_type.startswith("application/"):
            return True
        if kinds & {"image", "picture", "photo", "mediaid"} or content_type.startswith("image/"):
            return False
        if has_resource_id:
            return True
        return any(_contains_non_image_resource(item) for item in value.values())
    if isinstance(value, list):
        return any(_contains_non_image_resource(item) for item in value)
    return False


def classify_rule_first(
    event: dict[str, Any],
    *,
    self_name: str,
    assign_to_self_only: bool,
) -> dict[str, str] | None:
    """Recognize a single explicit scoped attendance check followed by feedback."""
    text_value = event.get("text") or event.get("content") or ""
    text = str(text_value).strip()
    if is_bare_status(text):
        return {"decision": "IGNORE", "reason": "rule_first_status_only"}

    if (
        self_name != "李林骁"
        or assign_to_self_only is not True
        or not text
        or _contains_non_image_resource(event.get("resource_refs"))
        or event.get("quoted_message")
        or any(event.get(key) for key in ("reply_to_message_id", "quoted_message_id", "related_message_id"))
        or not any(term in text for term in _SCOPE_TERMS)
        or not _ATTENDANCE_RE.search(text)
    ):
        return None

    action_match = _ACTION_SPAN_RE.search(text)
    if action_match is None or _COMPLETED_CHECK_AND_REPORT_RE.search(text):
        return None

    between = text[action_match.start():action_match.end()]
    if not _REQUEST_CUE_RE.search(between) and not re.search(r"并|后|之后|完再", between):
        return None

    # Keep the complete source when it fits. For a longer notice, use only the
    # shortest source span that includes explicit scope, attendance, and both
    # actions; never synthesize or truncate title wording.
    title = text.strip(" \t\r\n：:,，；;。！？!?")
    if len(title) > 80:
        scope_starts = [text.find(term) for term in _SCOPE_TERMS if term in text]
        attendance_match = _ATTENDANCE_RE.search(text)
        start_candidates = [index for index in scope_starts if index >= 0]
        if attendance_match is not None:
            attendance_start = attendance_match.start()
            start_candidates.append(attendance_start)
            month_prefix = re.search(r"(?:20\d{2}年)?\d{1,2}月$", text[:attendance_start])
            if month_prefix is not None:
                start_candidates.append(month_prefix.start())
        start = min(start_candidates, default=action_match.start())
        title = text[start:action_match.end()].strip(" \t\r\n：:,，；;。！？!?")
    if not title or len(title) > 80:
        return None

    return {
        "decision": "CREATE",
        "reason": "rule_first_attendance_check_feedback",
        "title": title,
    }
