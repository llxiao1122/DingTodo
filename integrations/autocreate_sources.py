"""Fail-closed DWS chat source projection for recurring auto-create.

Uses only the candidate runtime/query/groups/dws reader boundaries.  A
connection is never opened on import.
"""
from __future__ import annotations

import hashlib
import json
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
VENDOR = ROOT / "vendor"

MAX_FRAGMENT = 2000
ATTACHMENT_NOTE = "附件内容未读取，需核实；不得推测附件内容。"
EXACT_WINDOW_MS = 120000


def _dependencies():
    # Python -I omits the working directory and PYTHONPATH.
    for path in (VENDOR, ROOT):
        if str(path) not in sys.path:
            sys.path.insert(0, str(path))
    from integrations.runtime.dws import DingTalkReader, DwsClient, is_complete_ledger
    from integrations.runtime.groups import load_configured_group_ids
    from integrations.runtime.query import WorkQueryAdapter
    return WorkQueryAdapter(), load_configured_group_ids, DwsClient(), DingTalkReader(), is_complete_ledger


def _identity(client):
    user = client.get_self()
    if not isinstance(user, dict) or any(
            not isinstance(user.get(k), str) or not user[k].strip() for k in ("name", "user_id")):
        raise ValueError("identity unavailable")
    if user["name"] != "示例用户":
        raise ValueError("unexpected identity")
    return user


def _scope(deps):
    query, groups, client, _, _ = deps
    user = _identity(client)
    ids = sorted(groups(query))
    return user, ids


def scope():
    user, ids = _scope(_dependencies())
    data = json.dumps([user["user_id"], user["name"], ids], ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(data.encode("utf-8")).hexdigest()


def self_user_id():
    """Return the verified self user ID without exposing it in safe snapshots."""
    user, _ = _scope(_dependencies())
    return user["user_id"]


def source_key(group, message_id):
    if (not isinstance(group, str) or not group or not isinstance(message_id, str) or not message_id):
        raise ValueError("invalid source identity")
    canonical = json.dumps([group, message_id], ensure_ascii=False, separators=(",", ":"))
    return "src-" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _alias_for(key):
    return "source-" + key.split("-", 1)[1]


def _epoch_ms(moment):
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    delta = moment.astimezone(timezone.utc) - epoch
    return delta.days * 86400000 + delta.seconds * 1000 + delta.microseconds // 1000


def _parse_time_ms(value):
    if isinstance(value, int) and not isinstance(value, bool):
        if value < 0:
            raise ValueError("invalid message timestamp")
        return value
    if not isinstance(value, str):
        raise ValueError("invalid message timestamp")
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise ValueError("invalid message timestamp") from None
    if moment.tzinfo is None:
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?", value):
            raise ValueError("invalid naive message timestamp")
        moment = moment.replace(tzinfo=timezone(timedelta(hours=8)))
    return _epoch_ms(moment)


def _iso_ms(ms):
    if type(ms) is not int or ms < 0:
        raise ValueError("invalid window")
    try:
        return (datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=ms)).isoformat()
    except (OverflowError, ValueError):
        raise ValueError("invalid window") from None


def redact_text(text, identifiers=(), self_user_id=None, self_name="示例用户"):
    if not isinstance(text, str):
        raise ValueError("text must be a string")
    if self_user_id:
        text = text.replace("@" + self_user_id, "@本人")
        text = text.replace(self_user_id, "@本人")
    if self_name:
        text = text.replace("@" + self_name, "@本人")
        text = text.replace(self_name, "本人")
    for identifier in sorted(set(identifiers), key=len, reverse=True):
        if (isinstance(identifier, str) and identifier
                and identifier not in (self_user_id, self_name, "@本人", "本人")):
            text = text.replace(identifier, "[标识]")
    text = re.sub(r"-----BEGIN [^-\r\n]*PRIVATE KEY-----[\s\S]*?(?:-----END [^-\r\n]*PRIVATE KEY-----|\Z)",
                  "[凭据]", text)
    text = re.sub(r"(?i)[a-z][a-z0-9+.-]*:(?://)?[^\s<>，。；！？、）】》]+|www\.[^\s<>，。；！？、）】》]+",
                  "[链接]", text)
    text = re.sub(r"(?i)[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}", "[邮箱]", text)
    text = re.sub(r"(?<!\d)(?:\+?86[ -]?)?1[3-9]\d{9}(?!\d)", "[电话]", text)
    text = re.sub(r"(?<![\w-])eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+", "[凭据]", text)
    text = re.sub(
        r'(?i)(?:bearer\s+\S+|(?:access[_-]?token|refresh[_-]?token|api[_-]?key|app[_-]?secret|password|passwd|token|secret|密码|口令|密钥|令牌|访问令牌|凭证)\s*[:：=为是]\s*["\']?[^\s,，;；"\']+)',
        "[凭据]", text)
    # Generic DingTalk-like opaque ID tokens (including trailing base64 padding).
    text = re.sub(r"(?<![A-Za-z0-9+/=_-])(?:cid|msg)[A-Za-z0-9+/=_-]{6,}(?![A-Za-z0-9+/=_-])",
                  "[标识]", text)
    return text


def _safe_text(text, identifiers=(), self_user_id=None):
    result = redact_text(text, identifiers=identifiers, self_user_id=self_user_id)
    if len(result) > MAX_FRAGMENT:
        result = result[:MAX_FRAGMENT - 16] + "\n…[已截断]"
    return result


def _extract_sender(row):
    sender = (row.get("senderId") or row.get("sender_id")
              or row.get("senderOpenDingTalkId") or row.get("sender_open_dingtalk_id"))
    if sender is None or sender == "":
        return None
    if not isinstance(sender, str) or not sender.strip():
        raise ValueError("invalid sender identity")
    return sender


def _extract_message(row, group, user, groups, start_ms, end_ms):
    if not isinstance(row, dict):
        raise ValueError("invalid message")
    mid = row.get("messageId") or row.get("message_id")
    cid = row.get("conversationId") or row.get("conversation_id")
    raw_time = row.get("createTime") if row.get("createTime") is not None else row.get("create_time")
    if (not isinstance(mid, str) or not mid.strip() or cid != group
            or raw_time is None):
        raise ValueError("invalid message identity")
    timestamp = _parse_time_ms(raw_time)
    sender = _extract_sender(row)
    if not start_ms <= timestamp < end_ms:
        return None
    text = row.get("text")
    if isinstance(text, dict):
        text = text.get("content") or text.get("text")
    kind = row.get("msgType") or row.get("msg_type")
    if kind in ("text", "TEXT", 1, "1") and not text:
        text = row.get("content")
        if isinstance(text, dict):
            text = text.get("content") or text.get("text")
    attachments = bool(row.get("resourceRefs") or row.get("resource_refs") or row.get("attachments"))
    if (isinstance(kind, bool) or kind not in (None, "", "text", "TEXT", 1, "1")
            or not isinstance(text, str) or not text.strip()):
        raw_text = "消息内容类型未支持，需核实；附件内容未读取。"
        attachment_note = False
    else:
        raw_text = text
        attachment_note = attachments
    identifiers = [user["user_id"], mid, *groups, sender]
    identifiers = [value for value in identifiers if isinstance(value, str) and value]
    redacted = _safe_text(raw_text, identifiers=identifiers, self_user_id=user["user_id"])
    if attachment_note:
        redacted = redacted + "\n" + ATTACHMENT_NOTE
    elif attachments and ATTACHMENT_NOTE not in redacted:
        redacted = redacted + "\n" + ATTACHMENT_NOTE
    sender_is_self = bool(sender and sender == user["user_id"])
    origin = "本人发出" if sender_is_self else ("发送者非本人" if sender else "发送者身份未知")
    local_time = datetime.fromtimestamp(timestamp / 1000, tz=timezone(timedelta(hours=8))).strftime(
        "%Y-%m-%d %H:%M:%S %z")
    safe_text = f"消息时间（北京时间）：{local_time}；{origin}\n{redacted}"
    key = source_key(group, mid)
    alias = _alias_for(key)
    meta = {
        "source_key": key,
        "group": group,
        "message_id": mid,
        "time": timestamp,
        "sender_is_self": sender_is_self,
    }
    return alias, safe_text, meta, mid, raw_text


def _read_history(deps, group, start_ms, end_ms):
    query, groups, client, reader, complete = deps
    user, configured = _scope(deps)
    if group not in configured:
        raise ValueError("target group not configured")
    start = _iso_ms(start_ms)
    end = _iso_ms(end_ms)
    page = reader._read_history([
        "chat", "+chat-messages", "--group", group, "--start", start,
        "--end", end, "--order", "asc", "--page-all", "--page-limit", "50",
        "--no-reactions", "--format", "json",
    ])
    if not isinstance(page, dict) or not complete(page) or page.get("error") or page.get("nextPageToken"):
        raise ValueError("history incomplete")
    rows = page.get("messages")
    if not isinstance(rows, list):
        raise ValueError("invalid messages")
    if _scope(deps) != (user, configured):
        raise ValueError("scope changed")
    return user, configured, rows


def collect(start_ms, end_ms):
    if (type(start_ms) is not int or type(end_ms) is not int
            or start_ms < 0 or start_ms >= end_ms):
        raise ValueError("invalid window")
    deps = _dependencies()
    _, _, _, _, _ = deps
    user, groups = _scope(deps)
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    start = (epoch + timedelta(milliseconds=start_ms)).isoformat()
    end = (epoch + timedelta(milliseconds=end_ms)).isoformat()
    sources = {}
    metadata = {}
    for group in groups:
        page = deps[3]._read_history([
            "chat", "+chat-messages", "--group", group, "--start", start,
            "--end", end, "--order", "asc", "--page-all", "--page-limit", "50",
            "--no-reactions", "--format", "json",
        ])
        if not isinstance(page, dict) or not deps[4](page) or page.get("error") or page.get("nextPageToken"):
            raise ValueError("history incomplete")
        rows = page.get("messages")
        if not isinstance(rows, list):
            raise ValueError("invalid messages")
        for row in rows:
            extracted = _extract_message(row, group, user, groups, start_ms, end_ms)
            if extracted is None:
                continue
            alias, safe_text, meta, _, _ = extracted
            if alias in sources and sources[alias] != safe_text:
                raise ValueError("message identity conflict")
            sources[alias] = safe_text
            metadata[alias] = meta
    if _scope(deps) != (user, groups):
        raise ValueError("scope changed")
    return {
        "snapshot": {"me": "本人", "items": {}, "sources": sources},
        "metadata": metadata,
        "self_user_id": user["user_id"],
    }


def collect_exact(target):
    if not isinstance(target, dict):
        raise ValueError("invalid target")
    required = ("group", "message_id", "timestamp_ms", "marker")
    if any(key not in target for key in required):
        raise ValueError("invalid target")
    group = target["group"]
    message_id = target["message_id"]
    timestamp_ms = target["timestamp_ms"]
    marker = target["marker"]
    if (not isinstance(group, str) or not group or not isinstance(message_id, str) or not message_id
            or type(timestamp_ms) is not int or timestamp_ms < 0
            or not isinstance(marker, str) or not marker.strip()):
        raise ValueError("invalid target")
    start_ms = max(0, timestamp_ms - EXACT_WINDOW_MS)
    end_ms = timestamp_ms + EXACT_WINDOW_MS
    deps = _dependencies()
    user, configured, rows = _read_history(deps, group, start_ms, end_ms)
    matches = []
    seen_mid = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("invalid message")
        cid = row.get("conversationId") or row.get("conversation_id")
        mid = row.get("messageId") or row.get("message_id")
        raw_time = row.get("createTime") if row.get("createTime") is not None else row.get("create_time")
        if not isinstance(mid, str) or not mid.strip() or cid != group or raw_time is None:
            raise ValueError("invalid message identity")
        timestamp = _parse_time_ms(raw_time)
        # Validate every returned row's time window/identity, without using
        # messages outside the target window as evidence.
        if not start_ms <= timestamp < end_ms:
            continue
        key = (group, mid)
        if key in seen_mid:
            raise ValueError("duplicate message identity")
        seen_mid.add(key)
        if mid == message_id:
            matches.append((row, timestamp))
    if len(matches) != 1:
        raise ValueError("target message missing or ambiguous")
    row, row_timestamp = matches[0]
    if abs(row_timestamp - timestamp_ms) > EXACT_WINDOW_MS:
        raise ValueError("target timestamp out of window")
    extracted = _extract_message(row, group, user, configured, start_ms, end_ms)
    if extracted is None:
        raise ValueError("target message missing")
    alias, safe_text, meta, mid, raw_text = extracted
    if marker not in raw_text:
        raise ValueError("target marker missing")
    if _scope(deps) != (user, configured):
        raise ValueError("scope changed")
    return {
        "snapshot": {"me": "本人", "items": {}, "sources": {alias: safe_text}},
        "metadata": {alias: meta},
        "self_user_id": user["user_id"],
    }
