"""Verify the persisted private decision against current SQL before attempting a claim."""
import hashlib
from sql_decision import _same_version


def authorize_create(conn, update_id, expected):
    with conn.cursor() as cur:
        cur.execute('SELECT id,status,conversation_id,message_id,business_key,updated_at,external_task_id,duplicate_of_action_id,parent_action_id,last_error FROM message_action WHERE id=%s', (expected['id'],))
        action = cur.fetchone()
        cur.execute('SELECT action_id,decision,source_sha256,applied_at FROM message_action_telegram_decision WHERE telegram_update_id=%s', (update_id,))
        decision = cur.fetchone()
        if not decision or decision['action_id'] != expected['id'] or decision['decision'] != 'create' or decision['source_sha256'] != expected['source_sha256']:
            raise ValueError('decision_mismatch')
        if not action or any(action.get(k) != expected.get(k) for k in ('id', 'conversation_id', 'message_id')):
            raise ValueError('action_changed')
        if action['status'] in ('CLAIMED', 'EXTERNAL_CREATED'):
            verified = action['status'] == 'EXTERNAL_CREATED' and action['external_task_id'] and not action['last_error']
            return {'status': action['status'], 'task_id': action['external_task_id'] if verified else None,
                    'reconciliation_required': not bool(verified)}
        if (action['status'] != 'REVIEW' or action['business_key'] != expected['business_key'] or not _same_version(action['updated_at'], expected['updated_at'])
                or any(action.get(k) not in (None, '') for k in ('external_task_id', 'duplicate_of_action_id', 'parent_action_id'))):
            raise ValueError('action_changed')
        cur.execute('SELECT text FROM message_inbox WHERE conversation_id=%s AND message_id=%s', (action['conversation_id'], action['message_id']))
        source = cur.fetchone()
        if not source or not isinstance(source.get('text'), str) or hashlib.sha256(source['text'].encode()).hexdigest() != decision['source_sha256']:
            raise ValueError('source_changed')
        return {'status': 'authorized', 'action': action}
