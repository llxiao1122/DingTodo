"""Retrieve verified historical correction cards as inert model context only."""
import hashlib
import json
import os
import re
import sqlite3
from datetime import datetime
from zoneinfo import ZoneInfo


def _tokens(text):
    text = re.sub(r'\s+', '', text[:600])
    return {text[i:i + 2] for i in range(max(0, len(text) - 1))}


def correction_examples(event, source_view):
    path = os.environ.get('REVIEW_CORRECTION_BOOK')
    text = source_view(event)
    if not path or not os.path.isabs(path) or not text or not event.get('create_time'):
        return []
    try:
        when = datetime.fromisoformat(event['create_time'])
        if when.tzinfo is None:
            when = when.replace(tzinfo=ZoneInfo('Asia/Shanghai'))
        db = sqlite3.connect('file:' + path + '?mode=ro', uri=True, timeout=3)
        try:
            rows = db.execute("SELECT record,digest FROM correction_cards ORDER BY json_extract(record,'$.decided_at') DESC, CAST(decision_id AS INTEGER) DESC LIMIT 500").fetchall()
        finally:
            db.close()
        tokens = _tokens(text)
        selected = []
        for raw, digest in rows:
            if hashlib.sha256(raw.encode()).hexdigest() != digest:
                continue
            item = json.loads(raw)
            stamp = datetime.fromisoformat(item['decided_at'])
            context = item['context']
            source = context.get('source_text')
            if (stamp.utcoffset() is None or stamp >= when or not isinstance(source, str)
                    or item.get('decision') not in ('create', 'ignore')
                    or context.get('handoff_reason') not in ('review', 'evidence_unverified')):
                continue
            common = len(tokens & _tokens(source))
            if common < 2:
                continue
            selected.append((common, str(item['decision_id']), {'source': source[:600],
                'decision': item['decision'], 'user_reply': item['reply_text'][:200],
                'handoff_reason': context['handoff_reason'], 'second_status': context.get('second_status', 'unknown'),
                'card_id': str(item['decision_id'])}))
        selected.sort(key=lambda x: (-x[0], x[1]))
        return [row[2] for row in selected[:3]]
    except (OSError, sqlite3.Error, ValueError, KeyError, TypeError, json.JSONDecodeError):
        return []
