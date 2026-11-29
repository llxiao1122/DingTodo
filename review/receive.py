"""Receive a Telegram update only after transport has authenticated it.

Local durable receipt precedes authoritative SQL. A failed SQL write remains
replayable from decision_history; caller must not acknowledge it as complete.
"""
import json
from telegram_decision import parse_update
from classify_reply import classify_reply
from review_store import record_decision
from sql_decision import record_decision as record_sql


def receive(db, connection_factory, update, allowed_user):
    evidence = parse_update(update, allowed_user)
    if evidence is None:
        return 'not_review_reply'
    if evidence['action_id'] is None:
        matches = db.execute("SELECT action_id FROM handoff WHERE delivery_state='sent' AND telegram_message_id=?", (evidence['message_id'],)).fetchall()
        if len(matches) != 1:
            return 'not_review_reply'
        evidence['action_id'] = matches[0]['action_id']
    row = db.execute('SELECT * FROM handoff WHERE action_id=?', (evidence['action_id'],)).fetchone()
    if row is None:
        raise ValueError('unknown_handoff')
    if row['delivery_state'] != 'sent' or row['telegram_message_id'] != evidence['message_id']:
        raise ValueError('delivery_binding_mismatch')
    if evidence['decision'] == 'unclassified':
        previous = db.execute('SELECT action_id,actor,decision,text FROM decision_history WHERE update_id=?', (evidence['update_id'],)).fetchone()
        if previous:
            if previous['action_id'] != evidence['action_id'] or previous['actor'] != evidence['actor'] or previous['text'] != evidence['text']:
                raise ValueError('update_id_conflict')
            evidence['decision'] = previous['decision']
        else:
            evidence['decision'] = classify_reply(evidence['text'])
            if evidence['decision'] is None:
                return 'clarify'
    snapshot = json.loads(row['snapshot'])
    expected = dict(snapshot['action'], source_sha256=snapshot['source_sha256'])
    record_decision(db, evidence['action_id'], evidence['actor'], allowed_user, evidence['update_id'],
                    evidence['message_id'], evidence['decision'], evidence['text'])
    conn = connection_factory()
    try:
        record_sql(conn, evidence, expected)
    finally:
        conn.close()
    return 'recorded'
