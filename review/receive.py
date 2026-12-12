"""Receive a Telegram update only after transport has authenticated it.

Local durable receipt precedes authoritative SQL. A failed SQL write remains
replayable from decision_history; caller must not acknowledge it as complete.
"""
import os

from receipt_contract import expected_from_snapshot, record_with_connection
from telegram_decision import parse_update, literal_decision
from classify_reply import classify_reply
from review_store import record_decision
from sql_decision import record_decision as record_sql


def recover_delivery(db, update, evidence):
    """Bind a lost send receipt only from a verified exact Telegram bot reply."""
    token = os.environ.get('TELEGRAM_BOT_TOKEN', '')
    prefix = os.environ.get('REVIEW_TELEGRAM_BOT_ID') or token.partition(':')[0]
    replied = update['message']['reply_to_message']
    sender = replied.get('from')
    text = replied.get('text')
    if (not prefix.isdigit() or not isinstance(sender, dict) or sender.get('is_bot') is not True
            or sender.get('id') != int(prefix) or not isinstance(text, str) or not text):
        return False
    db.execute('BEGIN IMMEDIATE')
    try:
        rows = db.execute("SELECT action_id FROM handoff WHERE delivery_state IN ('sending','unknown') AND json_extract(snapshot,'$.text')=? AND action_id NOT IN (SELECT action_id FROM test_only_handoff)", (text,)).fetchall()
        if len(rows) != 1 or (evidence['action_id'] is not None and rows[0]['action_id'] != evidence['action_id']):
            db.commit()
            return False
        count = db.execute("UPDATE handoff SET delivery_state='sent',telegram_message_id=? WHERE action_id=? AND delivery_state IN ('sending','unknown')", (evidence['message_id'], rows[0]['action_id'])).rowcount
        db.commit()
        return count == 1
    except BaseException:
        db.rollback()
        raise


def receive(db, connection_factory, update, allowed_user):
    evidence = parse_update(update, allowed_user)
    if evidence is None:
        return 'not_review_reply'
    archived = db.execute('SELECT 1 FROM handoff_archive WHERE telegram_message_id=? LIMIT 1', (evidence['message_id'],)).fetchone()
    if archived:
        return 'rejected'
    recover_delivery(db, update, evidence)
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
        literal = literal_decision(evidence['text'])
        if literal is None:
            return 'clarify'
        previous = db.execute('SELECT action_id,actor,decision,text FROM decision_history WHERE update_id=?', (evidence['update_id'],)).fetchone()
        if previous:
            if previous['action_id'] != evidence['action_id'] or previous['actor'] != evidence['actor'] or previous['text'] != evidence['text']:
                raise ValueError('update_id_conflict')
            evidence['decision'] = previous['decision']
        else:
            evidence['decision'] = classify_reply(evidence['text'])
        if evidence['decision'] != literal:
            return 'clarify'
    expected = expected_from_snapshot(row['snapshot'])
    message = update['message']
    timestamp = message.get('date')
    provenance = (message['message_id'], timestamp, message['text']) if type(timestamp) is int and timestamp > 0 else None
    record_decision(db, evidence['action_id'], evidence['actor'], allowed_user, evidence['update_id'],
                    evidence['message_id'], evidence['decision'], evidence['text'], provenance)
    record_with_connection(connection_factory, record_sql, evidence, expected)
    return 'recorded'
