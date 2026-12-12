"""Local durable handoff state; external effects require independent reconciliation."""
import hashlib
import json
import sqlite3


SCHEMA = '''
CREATE TABLE IF NOT EXISTS handoff (
 action_id INTEGER PRIMARY KEY, source_hash TEXT NOT NULL, snapshot TEXT NOT NULL,
 delivery_state TEXT NOT NULL CHECK(delivery_state IN ('pending','sending','sent','unknown')),
 telegram_message_id INTEGER, decision TEXT CHECK(decision IN ('create','ignore','defer')),
 decision_update_id INTEGER UNIQUE, decision_actor INTEGER, decision_text TEXT,
 apply_state TEXT NOT NULL DEFAULT 'pending' CHECK(apply_state IN ('pending','applying','applied','unknown'))
);
CREATE TABLE IF NOT EXISTS handoff_archive (
 action_id INTEGER NOT NULL, source_hash TEXT NOT NULL, snapshot TEXT NOT NULL,
 delivery_state TEXT NOT NULL, telegram_message_id INTEGER,
 PRIMARY KEY(action_id, source_hash)
);
CREATE TRIGGER IF NOT EXISTS handoff_archive_no_update BEFORE UPDATE ON handoff_archive
BEGIN SELECT RAISE(ABORT, 'append only'); END;
CREATE TRIGGER IF NOT EXISTS handoff_archive_no_delete BEFORE DELETE ON handoff_archive
BEGIN SELECT RAISE(ABORT, 'append only'); END;
CREATE TABLE IF NOT EXISTS manual_review_context (
 action_id INTEGER NOT NULL, source_hash TEXT NOT NULL, source_version TEXT NOT NULL,
 context_json TEXT NOT NULL, PRIMARY KEY(action_id,source_hash,source_version)
);
CREATE TRIGGER IF NOT EXISTS manual_review_context_no_update BEFORE UPDATE ON manual_review_context
BEGIN SELECT RAISE(ABORT, 'append only'); END;
CREATE TRIGGER IF NOT EXISTS manual_review_context_no_delete BEFORE DELETE ON manual_review_context
BEGIN SELECT RAISE(ABORT, 'append only'); END;
CREATE TABLE IF NOT EXISTS test_only_handoff (action_id INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS create_pause (action_id INTEGER PRIMARY KEY, reason TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS outcome_notification (
 action_id INTEGER NOT NULL, update_id INTEGER NOT NULL, outcome TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending','sending','sent','unknown')),
 PRIMARY KEY(action_id, update_id, outcome)
);
CREATE TABLE IF NOT EXISTS decision_history (
 update_id INTEGER PRIMARY KEY, action_id INTEGER NOT NULL REFERENCES handoff(action_id),
 actor INTEGER NOT NULL, decision TEXT NOT NULL, text TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS authenticated_reply_provenance (
 update_id INTEGER PRIMARY KEY REFERENCES decision_history(update_id),
 reply_message_id INTEGER NOT NULL, telegram_timestamp INTEGER NOT NULL,
 raw_text TEXT NOT NULL
);
CREATE TRIGGER IF NOT EXISTS authenticated_reply_no_update BEFORE UPDATE ON authenticated_reply_provenance
BEGIN SELECT RAISE(ABORT, 'append only'); END;
CREATE TRIGGER IF NOT EXISTS authenticated_reply_no_delete BEFORE DELETE ON authenticated_reply_provenance
BEGIN SELECT RAISE(ABORT, 'append only'); END;
''' 


def connect(path):
    db = sqlite3.connect(path, timeout=10, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=FULL')
    db.executescript(SCHEMA)
    return db


def stage(db, action_id, snapshot, manual_context=None):
    data = json.dumps(snapshot, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    digest = hashlib.sha256(data.encode()).hexdigest()
    db.execute('BEGIN IMMEDIATE')
    try:
        row = db.execute('SELECT source_hash FROM handoff WHERE action_id=?', (action_id,)).fetchone()
        has_execution_table = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='second_execution'").fetchone()
        if not row and has_execution_table and db.execute("SELECT 1 FROM second_execution WHERE action_id=? AND state<>'refused'", (action_id,)).fetchone():
            raise ValueError('second_execution_already_started')
        if row and row['source_hash'] != digest:
            raise ValueError('source_changed')
        if not row and manual_context is not None:
            source_text = manual_context.get('source_text')
            source_hash = snapshot.get('source_sha256')
            source_version = snapshot.get('action', {}).get('updated_at')
            if (not isinstance(source_text, str) or hashlib.sha256(source_text.encode()).hexdigest() != source_hash
                    or not isinstance(source_version, str) or not source_version
                    or manual_context.get('second_status') != 'not_performed'):
                raise ValueError('manual_context_invalid')
            encoded_context = json.dumps(manual_context, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
            old = db.execute('SELECT context_json FROM manual_review_context WHERE action_id=? AND source_hash=? AND source_version=?',
                             (action_id, source_hash, source_version)).fetchone()
            if old and old['context_json'] != encoded_context:
                raise ValueError('manual_context_conflict')
            db.execute('INSERT OR IGNORE INTO manual_review_context VALUES(?,?,?,?)',
                       (action_id, source_hash, source_version, encoded_context))
        db.execute("INSERT OR IGNORE INTO handoff(action_id,source_hash,snapshot,delivery_state) VALUES(?,?,?,'pending')", (action_id, digest, data))
        db.commit()
        return digest
    except BaseException:
        db.rollback()
        raise


def refresh_unanswered(db, action_id, snapshot):
    """Archive a stale handoff only if no user decision or uncertain send exists."""
    data = json.dumps(snapshot, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    digest = hashlib.sha256(data.encode()).hexdigest()
    db.execute('BEGIN IMMEDIATE')
    try:
        row = db.execute('SELECT * FROM handoff WHERE action_id=?', (action_id,)).fetchone()
        if not row or row['source_hash'] == digest:
            db.commit()
            return False
        if row['delivery_state'] in ('sending', 'unknown', 'sent'):
            raise ValueError('stale_handoff_delivery_requires_review')
        if row['decision'] is not None or db.execute('SELECT 1 FROM decision_history WHERE action_id=?', (action_id,)).fetchone():
            raise ValueError('stale_decision_requires_review')
        if db.execute('SELECT 1 FROM create_pause WHERE action_id=?', (action_id,)).fetchone():
            raise ValueError('stale_pause_requires_review')
        db.execute('INSERT INTO handoff_archive(action_id,source_hash,snapshot,delivery_state,telegram_message_id) VALUES(?,?,?,?,?)',
                   (action_id, row['source_hash'], row['snapshot'], row['delivery_state'], row['telegram_message_id']))
        db.execute('DELETE FROM handoff WHERE action_id=?', (action_id,))
        db.commit()
        return True
    except BaseException:
        db.rollback()
        raise


def begin_delivery(db, action_id, expected_hash=None):
    if expected_hash is None:
        return db.execute("UPDATE handoff SET delivery_state='sending' WHERE action_id=? AND delivery_state='pending'", (action_id,)).rowcount == 1
    return db.execute("UPDATE handoff SET delivery_state='sending' WHERE action_id=? AND source_hash=? AND delivery_state='pending'", (action_id, expected_hash)).rowcount == 1


def finish_delivery(db, action_id, message_id):
    if db.execute("UPDATE handoff SET delivery_state='sent',telegram_message_id=? WHERE action_id=? AND delivery_state='sending'", (message_id, action_id)).rowcount == 1:
        return True
    row = db.execute("SELECT telegram_message_id FROM handoff WHERE action_id=? AND delivery_state='sent'", (action_id,)).fetchone()
    return bool(row and row['telegram_message_id'] == message_id)


def record_decision(db, action_id, actor, allowed_actor, update_id, message_id, decision, text, reply_provenance=None):
    if actor != allowed_actor or decision not in ('create', 'ignore', 'defer'):
        raise ValueError('unauthorized_or_invalid_decision')
    db.execute('BEGIN IMMEDIATE')
    try:
        row = db.execute('SELECT * FROM handoff WHERE action_id=?', (action_id,)).fetchone()
        if row is None or row['delivery_state'] != 'sent' or row['telegram_message_id'] != message_id:
            raise ValueError('delivery_binding_mismatch')
        existing = db.execute('SELECT * FROM decision_history WHERE update_id=?', (update_id,)).fetchone()
        if existing:
            if (existing['action_id'], existing['actor'], existing['decision'], existing['text']) == (action_id, actor, decision, text):
                prior = db.execute('SELECT reply_message_id,telegram_timestamp,raw_text FROM authenticated_reply_provenance WHERE update_id=?', (update_id,)).fetchone()
                if prior and reply_provenance is not None and tuple(prior) != tuple(reply_provenance):
                    raise ValueError('reply_provenance_conflict')
                db.commit()
                return False
            raise ValueError('update_id_conflict')
        if row['decision'] not in (None, 'defer'):
            raise ValueError('decision_already_recorded')
        db.execute('INSERT INTO decision_history(update_id,action_id,actor,decision,text) VALUES(?,?,?,?,?)',
                   (update_id, action_id, actor, decision, text))
        if reply_provenance is not None:
            reply_id, timestamp, raw_text = reply_provenance
            if (type(reply_id) is not int or reply_id <= 0 or type(timestamp) is not int or timestamp <= 0
                    or not isinstance(raw_text, str) or not raw_text.strip() or len(raw_text) > 500):
                raise ValueError('invalid_reply_provenance')
            db.execute('INSERT INTO authenticated_reply_provenance VALUES(?,?,?,?)',
                       (update_id, reply_id, timestamp, raw_text))
        db.execute('UPDATE handoff SET decision=?,decision_update_id=?,decision_actor=?,decision_text=? WHERE action_id=?',
                   (decision, update_id, actor, text, action_id))
        db.commit()
        return True
    except BaseException:
        db.rollback()
        raise


def begin_apply(db, action_id):
    return db.execute("UPDATE handoff SET apply_state='applying' WHERE action_id=? AND decision IN ('create','ignore') AND apply_state='pending'", (action_id,)).rowcount == 1
