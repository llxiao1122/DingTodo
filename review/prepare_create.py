"""Construct a self-only task plan from exact source spans, not model instructions."""
import re
from datetime import datetime
from hashlib import sha256
from zoneinfo import ZoneInfo
from routing import _hash_key, assemble_faithful_title, extract_due_candidates, normalize_text, parse_due_datetime
from pi_scan_judge import source_view


def prepare_create(event, evidence, user, now):
    text = source_view(event)
    if not text or not isinstance(evidence, dict) or set(evidence) != {'audience', 'object', 'action', 'deadline'}:
        raise ValueError('source_evidence_unavailable')
    audience, obj, action, deadline = (evidence[k] for k in ('audience', 'object', 'action', 'deadline'))
    if not all(isinstance(s, str) and 0 < len(s.strip()) <= 100 and s in text for s in (audience, obj, action)):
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
    if deadline is None and (extract_due_candidates(text, stamp.date(), include_context=True)
            or re.search(r'周[一二三四五六日天]|星期[一二三四五六日天]|今晚|下班前|季度|年底|年前|\d{1,2}\s*(?:点|时)|截止|截至|最晚', text)):
        raise ValueError('possible_deadline_not_bound')
    if deadline is not None:
        if not any(obj in clause and action in clause and deadline in clause for clause in clauses):
            raise ValueError('deadline_action_unbound')
        _, due = parse_due_datetime(deadline, stamp.date())
        if not due:
            raise ValueError('deadline_unparseable')
        parsed_due = datetime.fromisoformat(due)
        if parsed_due.tzinfo is None:
            parsed_due = parsed_due.replace(tzinfo=china)
        if parsed_due <= now:
            raise ValueError('deadline_expired')
    title = assemble_faithful_title(obj, action)
    if not title:
        raise ValueError('title_unavailable')
    key = _hash_key('|'.join((normalize_text(title), user['name'], (due or '')[:10], '', stamp.date().isoformat(), normalize_text(text))))
    return {'title': title, 'due_iso': due, 'business_key': key, 'source_sha256': sha256(event['text'].encode()).hexdigest(), 'source_spans': evidence}
