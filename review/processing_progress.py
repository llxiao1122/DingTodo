"""Best-effort per-decision checkpoints; SQL and external readback remain authoritative."""
import hashlib
import json
import time

INTERVAL_SECONDS = 24 * 60 * 60


def install(db):
    db.execute('''CREATE TABLE IF NOT EXISTS decision_processing_progress (
      kind TEXT NOT NULL, update_id INTEGER NOT NULL, fingerprint TEXT NOT NULL,
      verified_at REAL, result_json TEXT, state TEXT NOT NULL CHECK(state IN ('verified','failed')),
      failures INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(kind,update_id)
    )''')


def fingerprint(kind, row):
    payload = [kind, row['action_id'], row['decision_update_id'], row['snapshot']]
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def notification_terminal(db, kind, row):
    outcome = 'created' if kind == 'create' else 'ignored'
    return db.execute("SELECT 1 FROM outcome_notification WHERE action_id=? AND update_id=? AND outcome=? AND state IN ('sent','sending','unknown')",
                      (row['action_id'], row['decision_update_id'], outcome)).fetchone() is not None


def cached(db, kind, row, *, now=None):
    current = time.time() if now is None else now
    prior = db.execute('SELECT fingerprint,verified_at,state,result_json FROM decision_processing_progress WHERE kind=? AND update_id=?', (kind, row['decision_update_id'])).fetchone()
    if (not prior or prior['state'] != 'verified' or prior['fingerprint'] != fingerprint(kind, row)
            or prior['verified_at'] is None or not 0 <= current - prior['verified_at'] < INTERVAL_SECONDS):
        return None
    result = json.loads(prior['result_json'])
    if not isinstance(result, dict):
        raise ValueError('invalid_processing_progress')
    return result


def mark_verified(db, kind, row, result, *, now=None):
    current = time.time() if now is None else now
    data = json.dumps(result, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)
    db.execute('''INSERT INTO decision_processing_progress(kind,update_id,fingerprint,verified_at,result_json,state,failures)
      VALUES(?,?,?,?,?,'verified',0) ON CONFLICT(kind,update_id) DO UPDATE SET fingerprint=excluded.fingerprint,
      verified_at=excluded.verified_at,result_json=excluded.result_json,state='verified',failures=0''',
      (kind, row['decision_update_id'], fingerprint(kind, row), current, data))


def mark_failed(db, kind, row):
    db.execute('''INSERT INTO decision_processing_progress(kind,update_id,fingerprint,verified_at,result_json,state,failures)
      VALUES(?,?,?,NULL,NULL,'failed',1) ON CONFLICT(kind,update_id) DO UPDATE SET fingerprint=excluded.fingerprint,
      verified_at=NULL,result_json=NULL,state='failed',failures=decision_processing_progress.failures+1''',
      (kind, row['decision_update_id'], fingerprint(kind, row)))
