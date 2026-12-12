"""Append verified decisions under the authoritative action row lock.

The caller must authenticate the Telegram update and bind it to a delivered handoff.
This module deliberately performs no task creation or status transition.
"""
from pi_task_identity import source_sha256
from datetime import datetime


def _same_version(actual, expected):
    if isinstance(actual, datetime) and isinstance(expected, str):
        try:
            return actual == datetime.fromisoformat(expected)
        except ValueError:
            return False
    return actual == expected


def record_decision(conn, evidence, expected):
    if evidence['decision'] not in ('create', 'ignore', 'defer'):
        raise ValueError('invalid_decision')
    try:
        with conn.cursor() as cur:
            cur.execute('SELECT id,status,conversation_id,message_id,business_key,updated_at,external_task_id,duplicate_of_action_id,parent_action_id FROM message_action WHERE id=%s FOR UPDATE', (evidence['action_id'],))
            row = cur.fetchone()
            cur.execute('SELECT telegram_update_id,action_id,telegram_user_id,telegram_reply_message_id,decision,note,source_sha256 FROM message_action_telegram_decision WHERE telegram_update_id=%s', (evidence['update_id'],))
            existing = cur.fetchone()
            keys = ('telegram_update_id','action_id','telegram_user_id','telegram_reply_message_id','decision','note','source_sha256')
            values = (evidence['update_id'], evidence['action_id'], evidence['actor'], evidence['message_id'], evidence['decision'], evidence['text'], expected['source_sha256'])
            if existing:
                if tuple(existing[k] for k in keys) != values:
                    raise ValueError('update_conflict')
                conn.commit()
                return False
            if (not row or any(row.get(k) != expected.get(k) for k in ('id', 'status', 'conversation_id', 'message_id', 'business_key'))
                    or not _same_version(row.get('updated_at'), expected.get('updated_at'))):
                raise ValueError('action_changed')
            if row['status'] != 'REVIEW' or any(row.get(k) not in (None, '') for k in ('external_task_id', 'duplicate_of_action_id', 'parent_action_id')):
                raise ValueError('action_not_unlinked_review')
            cur.execute('SELECT text FROM message_inbox WHERE conversation_id=%s AND message_id=%s FOR UPDATE', (row['conversation_id'], row['message_id']))
            source = cur.fetchone()
            if not source or not isinstance(source.get('text'), str):
                raise ValueError('source_missing')
            digest = source_sha256(source['text'])
            if digest != expected['source_sha256']:
                raise ValueError('source_changed')
            cur.execute("SELECT decision FROM message_action_telegram_decision WHERE action_id=%s AND decision IN ('create','ignore') LIMIT 1", (evidence['action_id'],))
            if cur.fetchone():
                raise ValueError('decision_already_final')
            cur.execute('INSERT INTO message_action_telegram_decision (telegram_update_id,action_id,telegram_user_id,telegram_reply_message_id,decision,note,source_sha256) VALUES (%s,%s,%s,%s,%s,%s,%s)', values)
            if cur.rowcount != 1:
                raise ValueError('decision_insert_failed')
        conn.commit()
        return True
    except BaseException:
        conn.rollback()
        raise
