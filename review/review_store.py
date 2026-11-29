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
CREATE TABLE IF NOT EXISTS test_only_handoff (action_id INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS decision_history (
 update_id INTEGER PRIMARY KEY, action_id INTEGER NOT NULL REFERENCES handoff(action_id),
 actor INTEGER NOT NULL, decision TEXT NOT NULL, text TEXT NOT NULL
);
'''


def connect(path):
    db = sqlite3.connect(path, timeout=10, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=FULL')
    db.executescript(SCHEMA)
    return db


def stage(db, action_id, snapshot):
    data = json.dumps(snapshot, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    digest = hashlib.sha256(data.encode()).hexdigest()
    db.execute('BEGIN IMMEDIATE')
    try:
        row = db.execute('SELECT source_hash FROM handoff WHERE action_id=?', (action_id,)).fetchone()
        if row and row['source_hash'] != digest:
            raise ValueError('source_changed')
        db.execute("INSERT OR IGNORE INTO handoff(action_id,source_hash,snapshot,delivery_state) VALUES(?,?,?,'pending')", (action_id, digest, data))
        db.commit()
    except BaseException:
        db.rollback()
        raise


def begin_delivery(db, action_id):
    return db.execute("UPDATE handoff SET delivery_state='sending' WHERE action_id=? AND delivery_state='pending'", (action_id,)).rowcount == 1


def finish_delivery(db, action_id, message_id):
    return db.execute("UPDATE handoff SET delivery_state='sent',telegram_message_id=? WHERE action_id=? AND delivery_state='sending'", (message_id, action_id)).rowcount == 1


def record_decision(db, action_id, actor, allowed_actor, update_id, message_id, decision, text):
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
                db.commit()
                return False
            raise ValueError('update_id_conflict')
        if row['decision'] not in (None, 'defer'):
            raise ValueError('decision_already_recorded')
        db.execute('INSERT INTO decision_history(update_id,action_id,actor,decision,text) VALUES(?,?,?,?,?)',
                   (update_id, action_id, actor, decision, text))
        db.execute('UPDATE handoff SET decision=?,decision_update_id=?,decision_actor=?,decision_text=? WHERE action_id=?',
                   (decision, update_id, actor, text, action_id))
        db.commit()
        return True
    except BaseException:
        db.rollback()
        raise


def begin_apply(db, action_id):
    return db.execute("UPDATE handoff SET apply_state='applying' WHERE action_id=? AND decision IN ('create','ignore') AND apply_state='pending'", (action_id,)).rowcount == 1
