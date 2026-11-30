"""Normalize and deduplicate untrusted event payloads."""

from __future__ import annotations

from typing import Any, Iterable


class EventFormatError(ValueError):
    pass


def _as_text(value: Any) -> str:
    return "" if value is None else str(value).strip()


def _strip_untrusted_private_flags(value: Any) -> Any:
    """Remove private planner evidence markers from untrusted raw event payloads."""
    if isinstance(value, dict):
        private_fields = {
            "_jev_v2_title_verified",
            "_jev_v2_authorized_shadow_create",
            "_contextual_followup_verified",
            "_due_date_selection_resolved",
            "_llm_semantic_intent",
            "_jev_v2_applicable",
            "_jev_v2_policy_context",
            "human_confirmation_evidence",
            "_human_confirmation_evidence",
            "_deadline_clarification",
            "_deadline_clarification_verified",
            "_deadline_clarification_evidence",
        }
        return {
            key: _strip_untrusted_private_flags(item)
            for key, item in value.items()
            if key not in private_fields
        }
    if isinstance(value, list):
        return [_strip_untrusted_private_flags(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_strip_untrusted_private_flags(item) for item in value)
    return value


def _sender_name(value: Any) -> str | None:
    if isinstance(value, dict):
        return _as_text(value.get("name") or value.get("nick") or value.get("senderName")) or None
    return _as_text(value) or None


def _find_message_object(payload: Any) -> dict[str, Any] | None:
    if isinstance(payload, dict):
        if any(key in payload for key in ("messageId", "message_id", "openMessageId", "open_message_id")) and any(
            key in payload
            for key in ("conversationId", "conversation_id", "openConversationId", "open_conversation_id")
        ):
            return payload
        for key in ("data", "payload", "body", "event", "content"):
            if key in payload:
                found = _find_message_object(payload[key])
                if found is not None:
                    return found
        for value in payload.values():
            found = _find_message_object(value)
            if found is not None:
                return found
    elif isinstance(payload, list):
        for value in payload:
            found = _find_message_object(value)
            if found is not None:
                return found
    return None


def normalize_event(payload: dict[str, Any]) -> dict[str, Any]:
    message = _find_message_object(payload)
    if message is None:
        raise EventFormatError("event_has_no_message_identity")
    text = message.get("text")
    if text is None:
        text = message.get("content")
    if isinstance(text, dict):
        text = text.get("content") or text.get("text") or ""
    conversation_id = _as_text(
        message.get("conversationId")
        or message.get("conversation_id")
        or message.get("openConversationId")
        or message.get("open_conversation_id")
    )
    message_id = _as_text(
        message.get("messageId")
        or message.get("message_id")
        or message.get("openMessageId")
        or message.get("open_message_id")
    )
    if not conversation_id or not message_id:
        raise EventFormatError("event_has_incomplete_message_identity")
    return {
        "conversation_id": conversation_id,
        "message_id": message_id,
        "group": _as_text(message.get("group") or message.get("groupName")),
        "sender_id": _as_text(
            message.get("senderId")
            or message.get("sender_id")
            or message.get("senderOpenDingTalkId")
            or message.get("sender_open_dingtalk_id")
        ) or None,
        "sender": _sender_name(
            message.get("sender") or message.get("senderName") or message.get("sender_name")
        ),
        "create_time": _as_text(
            message.get("createTime")
            or message.get("create_time")
            or message.get("time")
        ),
        "text": _as_text(text),
        "at_users": message.get("atUsers") or message.get("at_users") or message.get("mentions") or [],
        "msg_type": message.get("msgType") or message.get("msg_type"),
        "resource_refs": message.get("resourceRefs") or message.get("resource_refs") or [],
        "quoted_message": message.get("quotedMessage") or message.get("quoted_message"),
        "reply_to_message_id": _as_text(
            message.get("replyToMessageId") or message.get("reply_to_message_id")
        ) or None,
        "quoted_message_id": _as_text(
            message.get("quotedMessageId") or message.get("quoted_message_id")
        ) or None,
        "related_message_id": _as_text(
            message.get("relatedMessageId") or message.get("related_message_id")
        ) or None,
        "thread_id": _as_text(
            message.get("threadId") or message.get("thread_id")
            or message.get("openConvThreadId") or message.get("open_conv_thread_id")
        ) or None,
        "related_contexts": list(message.get("related_contexts") or [])
        if isinstance(message.get("related_contexts") or [], list) else [],
        "thread_context_messages": list(message.get("thread_context_messages") or [])
        if isinstance(message.get("thread_context_messages") or [], list) else [],
        "context_missing_message_ids": list(message.get("context_missing_message_ids") or [])
        if isinstance(message.get("context_missing_message_ids") or [], list) else [],
        "context_status": _as_text(message.get("context_status") or "complete"),
        "thread_context_status": _as_text(message.get("thread_context_status") or "complete"),
        "thread_context_thread_id": _as_text(message.get("thread_context_thread_id")),
        "raw_payload": _strip_untrusted_private_flags(payload),
        "event_type": _as_text(payload.get("event_type") or payload.get("eventType")),
    }


def dedupe_events(events: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for event in events:
        key = (_as_text(event.get("conversation_id")), _as_text(event.get("message_id")))
        if not all(key) or key in seen:
            continue
        seen.add(key)
        result.append(event)
    return result
