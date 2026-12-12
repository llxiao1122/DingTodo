"""Retrieve integrity-checked historical cards as untrusted context, never rules."""
import hashlib
import json
import logging
import os
import re
import sqlite3
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)


def _tokens(text):
    text = re.sub(r'\s+', '', text[:600])
    return {text[i:i + 2] for i in range(max(0, len(text) - 1))}


def _card(raw, digest, row_id, when, tokens):
    if hashlib.sha256(raw.encode()).hexdigest() != digest:
        return None
    item = json.loads(raw)
    context = item['context']
    source = context['source_text']
    stamp = datetime.fromisoformat(item['decided_at'])
    if (str(item['decision_id']) != str(row_id) or stamp.utcoffset() is None or stamp >= when
            or not isinstance(source, str) or item['decision'] not in ('create', 'ignore')
            or hashlib.sha256(source.encode()).hexdigest() != item['source_sha256']):
        return None
    reason = context.get('handoff_reason')
    if item.get('second_judgment') == 'not_performed' and context.get('second_status') == 'not_performed':
        expected = {'ignore': 'ignored_verified', 'create': 'created_reconciled'}
        if context.get('execution_status') != expected[item['decision']]:
            return None
        kind = 'manual_result_verified_at_capture'
    elif reason in ('review', 'evidence_unverified') and context.get('second_status') == 'judged':
        kind = 'legacy_receipt_verified_at_capture'
    else:
        return None
    common = len(tokens & _tokens(source))
    if common < 2:
        return None
    return (common, str(row_id), {'source': source[:600], 'decision': item['decision'],
                                 'card_id': str(row_id), 'provenance': kind})


def correction_examples(event, source_view):
    path = os.environ.get('REVIEW_CORRECTION_BOOK')
    text = source_view(event)
    if not path or not os.path.isabs(path) or not text or not event.get('create_time'):
        logger.warning('correction_cards_unavailable_or_missing_context')
        return []
    try:
        when = datetime.fromisoformat(event['create_time'])
        if when.tzinfo is None:
            when = when.replace(tzinfo=ZoneInfo('Asia/Shanghai'))
        with sqlite3.connect(Path(path).as_uri() + '?mode=ro', uri=True, timeout=3) as db:
            rows = db.execute('SELECT decision_id,record,digest FROM correction_cards ORDER BY rowid DESC LIMIT 500').fetchall()
        selected = []
        invalid = 0
        for row_id, raw, digest in rows:
            try:
                result = _card(raw, digest, row_id, when, _tokens(text))
                if result is not None:
                    selected.append(result)
            except (ValueError, KeyError, TypeError, AttributeError):
                invalid += 1
        selected.sort(key=lambda x: (-x[0], x[1]))
        logger.info('correction_cards scanned=%d malformed=%d matched=%d selected=%d', len(rows), invalid, len(selected), min(3, len(selected)))
        return [row[2] for row in selected[:3]]
    except (OSError, sqlite3.Error, ValueError, TypeError):
        logger.exception('correction_cards_read_failed')
        return []
