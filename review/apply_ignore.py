"""Atomically apply a recorded ignore to the exact unchanged REVIEW action."""
from pi_task_identity import source_sha256
from sql_decision import _same_version


def apply_ignore(conn, update_id, expected):
    try:
        with conn.cursor() as cur:
            cur.execute('SELECT id,status,conversation_id,message_id,business_key,updated_at,external_task_id,duplicate_of_action_id,parent_action_id FROM message_action WHERE id=%s FOR UPDATE', (expected['id'],))
            action = cur.fetchone()
            cur.execute('SELECT action_id,decision,source_sha256,applied_at FROM message_action_telegram_decision WHERE telegram_update_id=%s FOR UPDATE', (update_id,))
            decision = cur.fetchone()
            if not decision or decision['action_id'] != expected['id'] or decision['decision'] != 'ignore' or decision['source_sha256'] != expected['source_sha256']:
                raise ValueError('decision_mismatch')
            if decision['applied_at'] is not None:
                if not action or action['status'] != 'IGNORED':
                    raise ValueError('applied_status_mismatch')
                conn.commit()
                return False
            if (not action or any(action.get(k) != expected.get(k) for k in ('id','status','conversation_id','message_id','business_key'))
                    or not _same_version(action.get('updated_at'), expected.get('updated_at'))
                    or action['status'] != 'REVIEW'
                    or any(action.get(k) not in (None, '') for k in ('external_task_id','duplicate_of_action_id','parent_action_id'))):
                raise ValueError('action_changed')
            cur.execute('SELECT text FROM message_inbox WHERE conversation_id=%s AND message_id=%s FOR UPDATE', (action['conversation_id'], action['message_id']))
            source = cur.fetchone()
            if not source or not isinstance(source.get('text'), str) or source_sha256(source['text']) != decision['source_sha256']:
                raise ValueError('source_changed')
            cur.execute("UPDATE message_action SET status='IGNORED',last_error=NULL WHERE id=%s AND status='REVIEW'", (action['id'],))
            if cur.rowcount != 1:
                raise ValueError('action_update_failed')
            cur.execute('UPDATE message_action_telegram_decision SET applied_at=CURRENT_TIMESTAMP(6) WHERE telegram_update_id=%s AND applied_at IS NULL', (update_id,))
            if cur.rowcount != 1:
                raise ValueError('decision_update_failed')
            cur.execute('SELECT status FROM message_action WHERE id=%s', (action['id'],))
            if cur.fetchone()['status'] != 'IGNORED':
                raise ValueError('readback_failed')
        conn.commit()
        return True
    except BaseException:
        conn.rollback()
        raise
