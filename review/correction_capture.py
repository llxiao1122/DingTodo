"""Capture correction cards only from source-bound, authenticated SQL receipts.

The local evidence row must have been written before a handoff; old receipts
without it are deliberately ineligible for learning. No rule is activated here.
"""
import hashlib
import json
import time
from datetime import datetime, timezone

from correction_loop import CorrectionBook
from receipt_contract import expected_from_snapshot
from processing_progress import INTERVAL_SECONDS


SCHEMA = '''
CREATE TABLE IF NOT EXISTS second_review_evidence (
 action_id INTEGER NOT NULL,
 source_sha256 TEXT NOT NULL,
 source_version TEXT NOT NULL,
 initial_judgment TEXT NOT NULL,
 second_judgment TEXT NOT NULL,
 context_json TEXT NOT NULL,
 verdict_json TEXT NOT NULL,
 PRIMARY KEY(action_id,source_sha256,source_version)
);
CREATE TABLE IF NOT EXISTS second_handoff_reason (
 action_id INTEGER NOT NULL, source_sha256 TEXT NOT NULL, source_version TEXT NOT NULL,
 reason TEXT NOT NULL, PRIMARY KEY(action_id,source_sha256,source_version)
);
CREATE TRIGGER IF NOT EXISTS second_handoff_no_update BEFORE UPDATE ON second_handoff_reason
BEGIN SELECT RAISE(ABORT, 'append only'); END;
CREATE TRIGGER IF NOT EXISTS second_handoff_no_delete BEFORE DELETE ON second_handoff_reason
BEGIN SELECT RAISE(ABORT, 'append only'); END;
CREATE TRIGGER IF NOT EXISTS second_evidence_no_update BEFORE UPDATE ON second_review_evidence
BEGIN SELECT RAISE(ABORT, 'append only'); END;
CREATE TRIGGER IF NOT EXISTS second_evidence_no_delete BEFORE DELETE ON second_review_evidence
BEGIN SELECT RAISE(ABORT, 'append only'); END;
'''


def install(db):
    db.executescript(SCHEMA)


def save_second_evidence(db, snapshot, verdict, context):
    """Store model output against the exact handoff snapshot before delivery."""
    expected = expected_from_snapshot(json.dumps(snapshot, ensure_ascii=False))
    action_id = expected['id']
    digest = expected['source_sha256']
    version = expected['updated_at']
    if (type(action_id) is not int or action_id <= 0 or not isinstance(version, str) or not version
            or not isinstance(digest, str) or len(digest) != 64
            or any(ch not in '0123456789abcdef' for ch in digest)
            or not isinstance(verdict, dict) or set(verdict) != {'decision', 'evidence', 'link_ref'}
            or verdict['decision'] not in ('CREATE', 'IGNORE', 'REVIEW') or verdict['link_ref'] is not None
            or not isinstance(context, dict) or not context
            or any(not isinstance(k, str) or not k or not isinstance(v, str) or not v for k, v in context.items())):
        raise ValueError('invalid_second_evidence')
    values = (action_id, digest, version, 'REVIEW', verdict['decision'],
              json.dumps(context, ensure_ascii=False, sort_keys=True, separators=(',', ':')),
              json.dumps(verdict, ensure_ascii=False, sort_keys=True, separators=(',', ':')))
    db.execute('BEGIN IMMEDIATE')
    try:
        handoff = db.execute('SELECT delivery_state FROM handoff WHERE action_id=?', (action_id,)).fetchone()
        old = db.execute('SELECT * FROM second_review_evidence WHERE action_id=? AND source_sha256=? AND source_version=?', (action_id,digest,version)).fetchone()
        if old:
            if tuple(old) != values:
                raise ValueError('second_evidence_conflict')
        elif handoff:
            raise ValueError('handoff_already_staged')
        else:
            db.execute('INSERT INTO second_review_evidence VALUES(?,?,?,?,?,?,?)', values)
        db.commit()
    except BaseException:
        db.rollback()
        raise


def save_handoff_reason(db, snapshot, reason):
    if reason not in ('review', 'evidence_unverified'):
        raise ValueError('invalid_handoff_reason')
    expected = expected_from_snapshot(json.dumps(snapshot, ensure_ascii=False))
    values = (expected['id'], expected['source_sha256'], expected['updated_at'], reason)
    db.execute('BEGIN IMMEDIATE')
    try:
        row = db.execute('SELECT reason FROM second_handoff_reason WHERE action_id=? AND source_sha256=? AND source_version=?', values[:3]).fetchone()
        if row and row['reason'] != reason:
            raise ValueError('handoff_reason_conflict')
        if not row:
            if db.execute('SELECT 1 FROM handoff WHERE action_id=?', (values[0],)).fetchone():
                raise ValueError('handoff_already_staged')
            db.execute('INSERT INTO second_handoff_reason VALUES(?,?,?,?)', values)
        db.commit()
    except BaseException:
        db.rollback()
        raise


class VerifiedCorrectionReader:
    def __init__(self, db, connection_factory, allowed_actor):
        self.db = db
        self.connection_factory = connection_factory
        self.allowed_actor = allowed_actor

    def verified_correction(self, decision_id):
        try:
            update_id = int(decision_id)
        except (ValueError, TypeError):
            raise ValueError('invalid_decision_id') from None
        if str(update_id) != decision_id or update_id <= 0:
            raise ValueError('invalid_decision_id')
        row = self.db.execute('''
          SELECT d.*,h.snapshot,h.telegram_message_id,h.delivery_state,
                 p.reply_message_id,p.telegram_timestamp,p.raw_text,
                 s.source_sha256,s.source_version,s.initial_judgment,s.second_judgment,s.context_json,r.reason AS handoff_reason
          FROM decision_history d JOIN handoff h ON h.action_id=d.action_id
          JOIN authenticated_reply_provenance p ON p.update_id=d.update_id
          JOIN second_review_evidence s ON s.action_id=d.action_id
            AND s.source_sha256=json_extract(h.snapshot,'$.source_sha256')
            AND s.source_version=json_extract(h.snapshot,'$.action.updated_at')
          JOIN second_handoff_reason r ON r.action_id=s.action_id AND r.source_sha256=s.source_sha256 AND r.source_version=s.source_version
          LEFT JOIN test_only_handoff t ON t.action_id=d.action_id
          WHERE d.update_id=? AND t.action_id IS NULL
        ''', (update_id,)).fetchone()
        if not row or row['actor'] != self.allowed_actor or row['delivery_state'] != 'sent' or row['decision'] not in ('create', 'ignore'):
            raise ValueError('unverified_local_receipt')
        expected = expected_from_snapshot(row['snapshot'])
        if (expected['id'] != row['action_id'] or expected['source_sha256'] != row['source_sha256']
                or expected['updated_at'] != row['source_version']):
            raise ValueError('decision_snapshot_mismatch')
        conn = self.connection_factory()
        try:
            with conn.cursor() as cursor:
                cursor.execute('SELECT telegram_update_id,action_id,telegram_user_id,telegram_reply_message_id,decision,note,source_sha256 FROM message_action_telegram_decision WHERE telegram_update_id=%s', (update_id,))
                sql = cursor.fetchone()
        finally:
            conn.close()
        keys = ('telegram_update_id', 'action_id', 'telegram_user_id', 'telegram_reply_message_id', 'decision', 'note', 'source_sha256')
        values = (update_id, row['action_id'], row['actor'], row['telegram_message_id'], row['decision'], row['text'], row['source_sha256'])
        if not sql or tuple(sql.get(k) for k in keys) != values:
            raise ValueError('authoritative_receipt_mismatch')
        return {'decision_id': decision_id, 'action_id': str(row['action_id']),
                'source_sha256': row['source_sha256'], 'source_version': row['source_version'],
                'actor_id': str(row['actor']), 'reply_id': str(row['reply_message_id']),
                'decision': row['decision'],
                'decided_at': datetime.fromtimestamp(row['telegram_timestamp'], timezone.utc).isoformat(),
                'initial_judgment': row['initial_judgment'], 'second_judgment': row['second_judgment'],
                'context': {**json.loads(row['context_json']), 'handoff_reason': row['handoff_reason']}, 'reply_text': row['raw_text']}


def capture_available(db, connection_factory, allowed_actor, book_path):
    """Retry eligible SQL-verified receipts; errors never turn into evidence."""
    reader = VerifiedCorrectionReader(db, connection_factory, allowed_actor)
    book = CorrectionBook(book_path, reader)
    result = {'captured': 0, 'new': 0, 'already_present': 0, 'failed': []}
    db.execute('''CREATE TABLE IF NOT EXISTS correction_capture_progress (
      update_id INTEGER PRIMARY KEY, fingerprint TEXT NOT NULL, verified_at REAL,
      state TEXT NOT NULL CHECK(state IN ('verified','failed')), failures INTEGER NOT NULL DEFAULT 0
    )''')
    now = time.time()
    try:
        rows = db.execute('''SELECT DISTINCT d.*,h.snapshot,h.telegram_message_id,h.delivery_state,
            p.reply_message_id,p.telegram_timestamp,p.raw_text,s.source_sha256,s.source_version,
            s.initial_judgment,s.second_judgment,s.context_json,r.reason AS handoff_reason FROM decision_history d
            JOIN handoff h ON h.action_id=d.action_id
            JOIN authenticated_reply_provenance p ON p.update_id=d.update_id
            JOIN second_review_evidence s ON s.action_id=d.action_id
              AND s.source_sha256=json_extract(h.snapshot,'$.source_sha256')
              AND s.source_version=json_extract(h.snapshot,'$.action.updated_at')
            JOIN second_handoff_reason r ON r.action_id=s.action_id AND r.source_sha256=s.source_sha256 AND r.source_version=s.source_version
            LEFT JOIN test_only_handoff t ON t.action_id=d.action_id
            WHERE d.decision IN ('create','ignore') AND t.action_id IS NULL ORDER BY d.update_id''').fetchall()
        for row in rows:
            try:
                decision_id = str(row['update_id'])
                card = book.db.execute('SELECT record,digest FROM correction_cards WHERE decision_id=?', (decision_id,)).fetchone()
                already_present = card is not None
                if card and hashlib.sha256(card[0].encode()).hexdigest() != card[1]:
                    raise ValueError('card_digest_mismatch')
                def signature(digest):
                    return hashlib.sha256(json.dumps([book_path, allowed_actor, tuple(row), digest], ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode()).hexdigest()
                progress = db.execute('SELECT fingerprint,verified_at,state FROM correction_capture_progress WHERE update_id=?', (row['update_id'],)).fetchone()
                if (card and progress and progress['state'] == 'verified' and progress['fingerprint'] == signature(card[1])
                        and progress['verified_at'] is not None and 0 <= now - progress['verified_at'] < INTERVAL_SECONDS):
                    result['captured'] += 1
                    result['already_present'] += 1
                    result['skipped_verified'] = result.get('skipped_verified', 0) + 1
                    continue
                book.ingest(decision_id)
                card = book.db.execute('SELECT record,digest FROM correction_cards WHERE decision_id=?', (decision_id,)).fetchone()
                if not card or hashlib.sha256(card[0].encode()).hexdigest() != card[1]:
                    raise ValueError('card_digest_mismatch')
                db.execute('''INSERT INTO correction_capture_progress VALUES(?,?,?,'verified',0)
                    ON CONFLICT(update_id) DO UPDATE SET fingerprint=excluded.fingerprint,
                    verified_at=excluded.verified_at,state='verified',failures=0''', (row['update_id'], signature(card[1]), now))
                result['captured'] += 1
                result['already_present' if already_present else 'new'] += 1
            except Exception as exc:
                db.execute('''INSERT INTO correction_capture_progress VALUES(?,'',NULL,'failed',1)
                    ON CONFLICT(update_id) DO UPDATE SET fingerprint='',verified_at=NULL,state='failed',
                    failures=correction_capture_progress.failures+1''', (row['update_id'],))
                result['failed'].append({'update_id': row['update_id'], 'error_type': type(exc).__name__})
    finally:
        book.close()
    return result
