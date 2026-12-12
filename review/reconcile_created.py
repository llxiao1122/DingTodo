"""Reconcile a created task using independently verified external readback, never create."""
import json
from datetime import datetime

from pi_task_identity import source_sha256


def reconcile_from_dws(connection_factory, dws, *, action_id, update_id, owner_id, info_id):
    conn = connection_factory()
    try:
        with conn.cursor() as cur:
            cur.execute('SELECT status,external_task_id,last_error FROM message_action WHERE id=%s', (action_id,))
            row = cur.fetchone()
    finally:
        conn.close()
    if not row or row['status'] != 'EXTERNAL_CREATED' or row['last_error'] != 'create_readback_unverified' or not row['external_task_id']:
        return None
    task_id = str(row['external_task_id'])
    task = dws.get_todo(task_id)
    response = dws.list_comments(task_id)
    if not isinstance(response, dict) or response.get('success') is not True or not isinstance(response.get('result'), dict):
        raise ValueError('comments_readback_failed')
    comments = response['result'].get('comments')
    if not isinstance(comments, list):
        raise ValueError('comments_readback_failed')
    conn = connection_factory()
    try:
        reconcile_created(conn, action_id=action_id, update_id=update_id, task=task,
                          comments=[item.get('content') for item in comments if isinstance(item, dict)],
                          owner_id=owner_id, info_id=info_id)
    finally:
        conn.close()
    return task_id


def reconcile_created(conn, *, action_id, update_id, task, comments, owner_id, info_id):
    """Atomically audit readback and mark the existing create receipt applied."""
    try:
        with conn.cursor() as cur:
            cur.execute('SELECT id,status,conversation_id,message_id,external_task_id,last_error,updated_at FROM message_action WHERE id=%s FOR UPDATE', (action_id,))
            action = cur.fetchone()
            cur.execute('SELECT action_id,decision,source_sha256,applied_at FROM message_action_telegram_decision WHERE telegram_update_id=%s FOR UPDATE', (update_id,))
            decision = cur.fetchone()
            if not action or not decision or decision['action_id'] != action_id or decision['decision'] != 'create':
                raise ValueError('decision_mismatch')
            if action['status'] != 'EXTERNAL_CREATED' or not action['external_task_id']:
                raise ValueError('action_not_created')
            task_id = str(action['external_task_id'])
            if decision['applied_at'] is not None:
                if action['last_error']:
                    raise ValueError('applied_state_mismatch')
                conn.commit()
                return False
            if action['last_error'] != 'create_readback_unverified':
                raise ValueError('not_readback_reconciliation')
            cur.execute('SELECT text,sender_name,message_time FROM message_inbox WHERE conversation_id=%s AND message_id=%s FOR UPDATE', (action['conversation_id'], action['message_id']))
            source = cur.fetchone()
            if not source or not isinstance(source['text'], str) or source_sha256(source['text']) != decision['source_sha256']:
                raise ValueError('source_changed')
            cur.execute('SELECT source_sha256,evidence FROM message_action_pi_takeover WHERE action_id=%s ORDER BY id DESC LIMIT 1', (action_id,))
            audit = cur.fetchone()
            evidence = audit.get('evidence') if audit else None
            if isinstance(evidence, str):
                evidence = json.loads(evidence)
            if not audit or audit['source_sha256'] != decision['source_sha256'] or not isinstance(evidence, dict):
                raise ValueError('takeover_evidence_missing')
            if (not isinstance(task, dict) or str(task.get('taskId')) != task_id or task.get('subject') != evidence.get('title')
                    or str(task.get('creatorId')) != owner_id or task.get('executorIds') != [owner_id]
                    or task.get('participantIds') not in ([], [owner_id])
                    or len(task.get('executorInfos') or []) != 1
                    or str(task['executorInfos'][0].get('userId')) != info_id):
                raise ValueError('task_readback_mismatch')
            due = evidence.get('due_iso')
            if due is None:
                if task.get('dueTime') not in (None, '', 0):
                    raise ValueError('due_readback_mismatch')
            else:
                stamp = datetime.fromisoformat(due)
                if stamp.tzinfo is None or task.get('dueTime') != int(stamp.timestamp() * 1000):
                    raise ValueError('due_readback_mismatch')
            timestamp = source['message_time'].isoformat() if hasattr(source['message_time'], 'isoformat') else str(source['message_time'])
            parts = ('发送人：' + source['sender_name'], '消息时间：' + timestamp,
                     'messageId：' + action['message_id'], '原文：\n' + source['text'])
            if not isinstance(comments, list) or not any(isinstance(comment, str) and all(part in comment for part in parts) for comment in comments):
                raise ValueError('source_comment_missing')
            proof = json.dumps({**evidence, 'event_type': 'external_readback_reconciliation',
                                'telegram_update_id': update_id, 'task_id': task_id,
                                'readback_creator_id': owner_id, 'readback_executor_info_id': info_id,
                                'comment_verified': True, 'previous_error': action['last_error']}, ensure_ascii=False)
            cur.execute('INSERT INTO message_action_pi_takeover(action_id,previous_version,source_sha256,evidence) VALUES(%s,%s,%s,%s)',
                        (action_id, action['updated_at'], decision['source_sha256'], proof))
            if cur.rowcount != 1:
                raise ValueError('reconciliation_audit_not_appended')
            cur.execute("UPDATE message_action SET last_error=NULL WHERE id=%s AND status='EXTERNAL_CREATED' AND external_task_id=%s AND last_error='create_readback_unverified'", (action_id, task_id))
            if cur.rowcount != 1:
                raise ValueError('action_update_failed')
            cur.execute('UPDATE message_action_telegram_decision SET applied_at=CURRENT_TIMESTAMP(6) WHERE telegram_update_id=%s AND applied_at IS NULL', (update_id,))
            if cur.rowcount != 1:
                raise ValueError('decision_update_failed')
        conn.commit()
        return True
    except BaseException:
        conn.rollback()
        raise
