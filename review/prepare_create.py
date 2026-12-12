"""Construct a self-only task plan from exact source spans, not model instructions."""
import re
from datetime import datetime
from zoneinfo import ZoneInfo
from routing import assemble_faithful_title, extract_due_candidates, parse_due_datetime
from pi_task_identity import pi_business_key, source_sha256
from pi_scan_judge import source_view
from department_deadline import department_deadline
from live_runner import calendar_gate
from pi_evidence_contract import deadline_evidence, valid_core_span


def prepare_create(event, evidence, user, now, runtime_config=None):
    text = source_view(event)
    if not text or not isinstance(evidence, dict) or set(evidence) != {'audience', 'object', 'action', 'deadline'}:
        raise ValueError('source_evidence_unavailable')
    audience, obj, action, deadline = (evidence[k] for k in ('audience', 'object', 'action', 'deadline'))
    if not all(valid_core_span(s, text) for s in (obj, action)):
        raise ValueError('source_span_invalid')
    if audience is not None and (not isinstance(audience, str) or not audience.strip() or len(audience) > 100 or audience not in text):
        raise ValueError('source_span_invalid')
    from task_scope import assignment, task_time
    part = assignment(text, audience, obj, action)
    if not part:
        raise ValueError('object_action_unbound')
    if deadline is not None and (not isinstance(deadline, str) or not deadline.strip() or len(deadline) > 60 or deadline not in text):
        raise ValueError('deadline_span_invalid')
    if not isinstance(user, dict) or not user.get('user_id') or user.get('name') != '陆明舟':
        raise ValueError('self_identity_unverified')
    stamp = datetime.fromisoformat(event['create_time'])
    china = ZoneInfo('Asia/Shanghai')
    stamp = stamp.replace(tzinfo=china) if stamp.tzinfo is None else stamp.astimezone(china)
    due, vague_deadline = task_time(part, deadline, stamp, now, runtime_config or {}, calendar_gate)
    if due and datetime.fromisoformat(due) <= now:
        raise ValueError('deadline_expired')
    title = assemble_faithful_title(obj, action)
    if not title:
        raise ValueError('title_unavailable')
    if vague_deadline:
        suffix = '（' + vague_deadline + '）'
        title = title[:80-len(suffix)] + suffix
    key = pi_business_key(title, user['name'], due, stamp.date().isoformat(), text)
    return {'title': title, 'due_iso': due, 'business_key': key, 'source_sha256': source_sha256(event['text']), 'source_spans': evidence}
