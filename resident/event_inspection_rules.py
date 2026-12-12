"""Pure text evidence for inspection and retrieval follow-ups."""
import re

from event_normalization import _as_text
from routing import LOCAL_WORKGROUP_SOURCE_GROUPS

_LOCAL_WORKGROUP_PREFIX_RE = re.compile(r"^\s*云岬北(?:工班)?(?:的|[:：,，\s]*)")
_UNFINISHED_INSPECTION_RE = re.compile(
    r"(?:尚未|暂未|还未|还没|未)(?:取回|拿回|归还|领回)"
)
_TERMINAL_INSPECTION_RE = re.compile(
    r"(?:(?:已经|已|刚刚|刚)\s*(?:取回|拿回|归还|领回))"
    r"|(?:取消|撤销|作废|无需|不用|不必).{0,8}(?:取回|拿回|归还|领回)"
)
_INSPECTION_CONTEXT_RE = re.compile(r"送检|取回|拿回|归还|领回|取消|撤销|作废")
_RETRIEVAL_INSTRUCTION_RE = re.compile(
    r"(?P<unfinished>尚未取回|还未取回|还没取回|未取回|尚未归还|未归还)的?"
    r"(?P<meeting>(?:下次|下一次)[^，,；;。！？!?\n]{0,8}?(?:开会|会议|碰头)(?:的时候|时|上)?)"
    r"\s*(?:(?:就|再|记得|要|去|再去)\s*)*"
    r"(?P<action>取回来|拿回来|取回|拿回|取|拿)"
)
_PERSON_MENTION_PATTERN = re.compile(r"@\s*[^\s,，;；。！？!?、]+")


def _inspection_group_label(group: str) -> str:
    return "云岬北" if group in LOCAL_WORKGROUP_SOURCE_GROUPS else ""


def _clean_inspection_item(value: str, group: str) -> str:
    candidate = str(value or "").strip()
    group_label = _inspection_group_label(group)
    aliases = (group, group.removesuffix("群"), group_label)
    for alias in sorted((item for item in aliases if item), key=len, reverse=True):
        candidate = candidate.replace(alias, "")
    candidate = re.sub(r"(?:已经|已于|已|曾经|曾|将要|准备|计划|目前|昨日|今天|今日|刚刚|刚)", "", candidate)
    candidate = re.sub(r"^.*(?:把|将|对|要求|安排|负责)", "", candidate)
    candidate = candidate.replace("工班", "").replace("的", "")
    candidate = candidate.strip(" \t\r\n：:，,；;、。()（）[]【】")
    candidate = re.sub(r"^(?:有|在|由|把|将|对|该|此|这把|这个|那把|那个)+", "", candidate)
    candidate = re.sub(r"(?:仍|尚|暂|未|已经|已|取回|拿回|归还|领回|后)+$", "", candidate)
    candidate = candidate.strip(" \t\r\n：:，,；;、。()（）[]【】")
    if (
        not candidate
        or len(candidate) > 24
        or re.search(r"[和与及、]", candidate)
        or candidate in {"物品", "东西", "物资", "用品", "设备", "器具", "工具", "仪器"}
        or not re.search(r"[\u3400-\u9fffA-Za-z0-9]", candidate)
    ):
        return ""
    return candidate


def _unfinished_inspection_status(
    text: str,
    group: str,
    *,
    allow_unscoped: bool = False,
) -> dict[str, str] | None:
    """Extract one unfinished object explicitly scoped to the managed workgroup."""
    source = _as_text(text)
    local_prefix = _LOCAL_WORKGROUP_PREFIX_RE.match(source)
    if (
        (local_prefix is None and not allow_unscoped)
        or len(re.findall("送检", source)) != 1
        or _TERMINAL_INSPECTION_RE.search(source)
        or re.search(r"(?:准备|计划|将|待|即将|尚未|未)\s*送检", source)
    ):
        return None
    pending = list(_UNFINISHED_INSPECTION_RE.finditer(source))
    if len(pending) != 1:
        return None
    send = source.find("送检")
    if send < 0:
        return None
    state = pending[0]
    left_start = local_prefix.end() if local_prefix else 0
    left = _clean_inspection_item(source[left_start:send], group)
    right = _clean_inspection_item(source[send + len("送检"):state.start()], group)
    if left and right and left != right:
        return None
    item = left or right
    if not item:
        return None
    return {
        "item": item,
        "inspection_action": "送检",
        "workgroup_prefix": "云岬北" if local_prefix else _inspection_group_label(group),
        "scope_basis": (
            "explicit_managed_workgroup_prefix"
            if local_prefix
            else "configured_local_group_verified_sender"
        ),
        "unfinished_evidence": source[:state.end()].strip(),
        "item_evidence": source[max(0, send - 32):min(len(source), state.start() + 32)].strip(),
    }


def _retrieval_instruction(text: str, item: str) -> dict[str, str] | None:
    """Return one exact future-meeting retrieval instruction, if present."""
    source = _as_text(text)
    matches = list(_RETRIEVAL_INSTRUCTION_RE.finditer(source))
    if len(matches) != 1:
        return None
    match = matches[0]
    # A separately named object in this same retrieval clause must agree with
    # the prior status. Commas and sentence boundaries isolate nearby duties.
    left = max((source.rfind(mark, 0, match.start()) for mark in "，,；;。！？!?\n"), default=-1) + 1
    ends = [source.find(mark, match.end()) for mark in "，,；;。！？!?\n"]
    ends = [end for end in ends if end >= 0]
    right = min(ends) if ends else len(source)
    clause = source[left:right].strip()
    # This helper is only for an unqualified anaphoric instruction. Keep these
    # qualified source literals review-only: "@其他负责人 未取回的下次碰头时去拿",
    # "样品盒未取回的下次碰头时去拿", "未取回的下次碰头时去拿记录夹 @其他负责人".
    if _PERSON_MENTION_PATTERN.search(clause) or source[left:match.start()].strip():
        return None
    tail = source[match.end():right].strip(" \t\r\n ：:()（）")
    if tail and not (item in tail and not re.search(r"[和与及、]", tail)):
        return None
    if _TERMINAL_INSPECTION_RE.search(clause):
        return None
    return {
        "meeting_condition": match.group("meeting"),
        "action": "取回",
        "instruction_evidence": match.group(0),
    }


def _terminal_update_for_item(text: str, item: str) -> bool:
    source = _as_text(text)
    if not item or item not in source:
        return False
    for match in re.finditer(re.escape(item), source):
        window = source[max(0, match.start() - 24):min(len(source), match.end() + 24)]
        if _TERMINAL_INSPECTION_RE.search(window):
            return True
    return False


def _terminal_update_applies_to_managed_item(text: str, item: str, group: str) -> bool:
    """Require local scope before a mixed-workgroup reply can close a local item."""
    local_group = group in LOCAL_WORKGROUP_SOURCE_GROUPS
    if not local_group and _LOCAL_WORKGROUP_PREFIX_RE.match(_as_text(text)) is None:
        return False
    return _terminal_update_for_item(text, item)
