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
    clauses = re.split(r'[。；;\n]', text)
    if not any(obj in clause and action in clause for clause in clauses):
        raise ValueError('object_action_unbound')
    if deadline is not None and (not isinstance(deadline, str) or not deadline.strip() or len(deadline) > 60 or deadline not in text):
        raise ValueError('deadline_span_invalid')
    if not isinstance(user, dict) or not user.get('user_id') or user.get('name') != '李林骁':
        raise ValueError('self_identity_unverified')
    stamp = datetime.fromisoformat(event['create_time'])
    china = ZoneInfo('Asia/Shanghai')
    stamp = stamp.replace(tzinfo=china) if stamp.tzinfo is None else stamp.astimezone(china)
    due = None
    vague_deadline = None
    if deadline is None and (extract_due_candidates(text, stamp.date(), include_context=True)
            or re.search(r'周[一二三四五六日天]|星期[一二三四五六日天]|今晚|下班前|季度|年底|年前|\d{1,2}\s*(?:点|时)|截止|截至|最晚', text)):
        raise ValueError('possible_deadline_not_bound')
    if deadline is not None:
        matching_clauses, explicit_limit, explicit_clock = deadline_evidence(text, audience, obj, action, deadline)
        if not matching_clauses:
            raise ValueError('deadline_action_unbound')
        if not explicit_limit:
            raise ValueError('deadline_role_unclear')
        resolved = department_deadline(deadline, stamp, now, runtime_config or {}, calendar_gate=calendar_gate)
        _, parsed = resolved if resolved is not None else parse_due_datetime(deadline, stamp.date())
        if not parsed:
            raise ValueError('deadline_unparseable')
        parsed_due = datetime.fromisoformat(parsed)
        if parsed_due.tzinfo is None:
            parsed_due = parsed_due.replace(tzinfo=china)
        if resolved is not None or explicit_clock:
            due = parsed
            if parsed_due <= now:
                raise ValueError('deadline_expired')
        else:
            if parsed_due.date() <= now.astimezone(china).date():
                raise ValueError('deadline_expired_or_ambiguous')
            vague_deadline = deadline
    title = assemble_faithful_title(obj, action)
    if not title:
        raise ValueError('title_unavailable')
    if vague_deadline:
        suffix = '（' + vague_deadline + '）'
        title = title[:80-len(suffix)] + suffix
    key = pi_business_key(title, user['name'], due, stamp.date().isoformat(), text)
    return {'title': title, 'due_iso': due, 'business_key': key, 'source_sha256': source_sha256(event['text']), 'source_spans': evidence}
