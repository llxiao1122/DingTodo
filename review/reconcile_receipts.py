"""Replay locally durable receipts into SQL; no external task side effects."""
import hashlib
import json
import time

from receipt_contract import expected_from_snapshot, record_with_connection
from sql_decision import record_decision


FULL_RECONCILE_SECONDS = 24 * 60 * 60


def reconcile(db, connection_factory, *, now=None, force_full=False):
    rows = db.execute('SELECT h.snapshot,h.telegram_message_id,d.* FROM decision_history d JOIN handoff h ON h.action_id=d.action_id ORDER BY d.update_id').fetchall()
    db.execute('''CREATE TABLE IF NOT EXISTS receipt_reconcile_progress (
        update_id INTEGER PRIMARY KEY, fingerprint TEXT NOT NULL, verified_at REAL,
        state TEXT NOT NULL CHECK(state IN ('verified', 'failed')), failures INTEGER NOT NULL DEFAULT 0
    )''')
    timestamp = time.time() if now is None else now
    result = {'recorded': 0, 'failed': []}
    skipped = 0
    for row in rows:
        fingerprint = hashlib.sha256(json.dumps(
            [row['snapshot'], row['telegram_message_id'], row['action_id'], row['actor'],
             row['update_id'], row['decision'], row['text']], ensure_ascii=False,
            separators=(',', ':'), allow_nan=False,
        ).encode()).hexdigest()
        prior = db.execute('SELECT fingerprint,verified_at,state FROM receipt_reconcile_progress WHERE update_id=?', (row['update_id'],)).fetchone()
        if (not force_full and prior and prior['state'] == 'verified' and prior['fingerprint'] == fingerprint
                and prior['verified_at'] is not None and 0 <= timestamp - prior['verified_at'] < FULL_RECONCILE_SECONDS):
            skipped += 1
            continue
        try:
            expected = expected_from_snapshot(row['snapshot'])
            evidence = {'action_id': row['action_id'], 'actor': row['actor'], 'message_id': row['telegram_message_id'],
                        'update_id': row['update_id'], 'decision': row['decision'], 'text': row['text']}
            record_with_connection(connection_factory, record_decision, evidence, expected)
            db.execute('''INSERT INTO receipt_reconcile_progress(update_id,fingerprint,verified_at,state,failures)
                VALUES(?,?,?,'verified',0) ON CONFLICT(update_id) DO UPDATE SET
                fingerprint=excluded.fingerprint,verified_at=excluded.verified_at,state='verified',failures=0''',
                (row['update_id'], fingerprint, timestamp))
            result['recorded'] += 1
        except Exception as exc:
            db.execute('''INSERT INTO receipt_reconcile_progress(update_id,fingerprint,verified_at,state,failures)
                VALUES(?,?,NULL,'failed',1) ON CONFLICT(update_id) DO UPDATE SET
                fingerprint=excluded.fingerprint,verified_at=NULL,state='failed',failures=receipt_reconcile_progress.failures+1''',
                (row['update_id'], fingerprint))
            reason = str(exc) if str(exc) in ('action_changed', 'source_changed', 'action_not_unlinked_review', 'decision_already_final') else 'receipt_sync_failed'
            result['failed'].append({'action_id': row['action_id'], 'update_id': row['update_id'], 'error_type': type(exc).__name__, 'reason': reason})
    if skipped:
        result['skipped_verified'] = skipped
    return result
