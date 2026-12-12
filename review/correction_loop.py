"""Isolated second-review and human-correction primitives.

No production adapters are configured here. Only server-owned adapters may supply
trusted source snapshots, model output, authenticated decisions, or execution.
History and model output are untrusted data, not authorization.
"""
import hashlib
import json
import sqlite3
from datetime import datetime


def _encode(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'), allow_nan=False)


def second_review(snapshot, judge, validate, execute=None):
    """Judge a version-bound review once. The executor owns claim and readback.

    REVIEW is the only result eligible for human handoff. Definite outcomes
    without a configured executor, failed validation, or uncertain execution
    are blocked for investigation rather than falsely presented as complete.
    """
    if not isinstance(snapshot, dict) or not snapshot.get('action_id') or not snapshot.get('source_sha256'):
        raise ValueError('invalid_snapshot')
    try:
        verdict = judge(snapshot)
    except Exception:
        return {'route': 'HANDOFF', 'reason': 'judge_unavailable'}
    if not isinstance(verdict, dict) or verdict.get('decision') not in ('CREATE', 'IGNORE', 'REVIEW'):
        return {'route': 'HANDOFF', 'reason': 'invalid_verdict'}
    if verdict['decision'] == 'REVIEW':
        return {'route': 'HANDOFF', 'reason': 'review', 'verdict': verdict}
    try:
        accepted = validate(snapshot, verdict) is True
    except Exception:
        accepted = False
    if not accepted:
        return {'route': 'HANDOFF', 'reason': 'evidence_unverified', 'verdict': verdict}
    if execute is None:
        return {'route': 'BLOCKED', 'reason': 'executor_unconfigured', 'verdict': verdict}
    try:
        result = execute(snapshot, verdict)
    except Exception:
        return {'route': 'BLOCKED', 'reason': 'execution_unknown', 'verdict': verdict}
    if not isinstance(result, dict) or result.get('verified') is not True:
        return {'route': 'BLOCKED', 'reason': 'execution_unverified', 'verdict': verdict}
    if verdict['decision'] == 'CREATE' and not result.get('task_id'):
        return {'route': 'BLOCKED', 'reason': 'missing_task_id', 'verdict': verdict}
    return {'route': 'COMPLETE', 'verdict': verdict, 'result': result}


class CorrectionBook:
    """Append-only, provenance-bound decisions and candidate-only learning.

    The configured reader is responsible for verifying Telegram identity,
    decision-time source/version, authenticated reply, and SQL commit. Existing
    historical rows with incomplete provenance must be rejected by the reader.
    Context is controlled by the reader, not provided by a chat message.
    """
    def __init__(self, path, reader):
        if reader is None or not callable(getattr(reader, 'verified_correction', None)):
            raise ValueError('verified_reader_required')
        self.reader = reader
        self.db = sqlite3.connect(path)
        self.db.execute('PRAGMA recursive_triggers=ON')
        self.db.executescript('''
        CREATE TABLE IF NOT EXISTS correction_cards (
          decision_id TEXT PRIMARY KEY, record TEXT NOT NULL, digest TEXT NOT NULL
        );
        CREATE TRIGGER IF NOT EXISTS correction_no_update BEFORE UPDATE ON correction_cards
        BEGIN SELECT RAISE(ABORT, 'append only'); END;
        CREATE TRIGGER IF NOT EXISTS correction_no_delete BEFORE DELETE ON correction_cards
        BEGIN SELECT RAISE(ABORT, 'append only'); END;
        ''')
        self.db.commit()

    def close(self):
        self.db.close()

    def ingest(self, decision_id):
        record = self.reader.verified_correction(decision_id)
        fields = {'decision_id', 'action_id', 'source_sha256', 'source_version', 'actor_id',
                  'reply_id', 'decision', 'decided_at', 'initial_judgment', 'second_judgment',
                  'context', 'reply_text'}
        if not isinstance(record, dict) or set(record) != fields or record['decision_id'] != decision_id:
            raise ValueError('invalid_verified_correction')
        if not all(isinstance(record[k], str) and record[k].strip() for k in
                   ('decision_id', 'action_id', 'source_version', 'actor_id', 'reply_id', 'decided_at', 'reply_text')):
            raise ValueError('missing_provenance')
        digest = record['source_sha256']
        if not isinstance(digest, str) or len(digest) != 64 or any(c not in '0123456789abcdef' for c in digest):
            raise ValueError('invalid_source_hash')
        timestamp = datetime.fromisoformat(record['decided_at'])
        if timestamp.utcoffset() is None:
            raise ValueError('timezone_required')
        if record['decision'] not in ('create', 'ignore') or not isinstance(record['context'], dict) or not record['context']:
            raise ValueError('invalid_decision_or_context')
        if any(not isinstance(k, str) or not isinstance(v, str) or not k or not v
               for k, v in record['context'].items()):
            raise ValueError('invalid_context')
        encoded = _encode(record)
        digest = hashlib.sha256(encoded.encode()).hexdigest()
        with self.db:
            prior = self.db.execute('SELECT record FROM correction_cards WHERE decision_id=?', (decision_id,)).fetchone()
            if prior and prior[0] != encoded:
                raise ValueError('conflicting_decision_id')
            if not prior:
                self.db.execute('INSERT INTO correction_cards VALUES (?, ?, ?)', (decision_id, encoded, digest))
        return record

    def candidate(self, context):
        """Summarize exact-context feedback; never enables or executes a rule."""
        if not isinstance(context, dict) or not context:
            raise ValueError('invalid_context')
        records = [json.loads(row[0]) for row in self.db.execute('SELECT record FROM correction_cards')]
        matched = [r for r in records if r['context'] == context]
        if len({r['action_id'] for r in matched}) != len(matched):
            raise ValueError('duplicate_action_evidence')
        counts = {label: sum(r['decision'] == label for r in matched) for label in ('create', 'ignore')}
        return {'status': 'candidate_only', 'context': context, 'counts': counts,
                'support': sorted(r['decision_id'] for r in matched if r['decision'] == 'create'),
                'counterexamples': sorted(r['decision_id'] for r in matched if r['decision'] == 'ignore'),
                'enabled': False}
