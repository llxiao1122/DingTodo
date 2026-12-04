"""Execute a source-bound create through DingTodo's existing claim and readback path."""
from pi_task_identity import source_sha256
from datetime import datetime
from zoneinfo import ZoneInfo
from authorize_create import authorize_create
from prepare_create import prepare_create
from extract_create import extract
from pi_execution_candidate import apply_saved_verdict
from pi_scan_judge import attachment_only


def execute_create(processor, adapter, connection_factory, update_id, expected, extractor=extract):
    conn = connection_factory()
    try:
        authorization = authorize_create(conn, update_id, expected)
    finally:
        conn.close()
    if authorization['status'] != 'authorized':
        if authorization.get('status') == 'EXTERNAL_CREATED' and authorization.get('task_id') and not authorization.get('reconciliation_required'):
            mark_create_applied(connection_factory, update_id, expected['id'], authorization['task_id'])
        return authorization
    response = adapter.query({'view': 'message', 'conversation_id': expected['conversation_id'],
                              'message_id': expected['message_id'], 'limit': 2})
    if (not isinstance(response, dict) or response.get('view') != 'message' or response.get('matched_count') != 1
            or response.get('returned_count') != 1 or response.get('has_more') is not False
            or len(response.get('rows', [])) != 1):
        raise ValueError('source_read_unverified')
    source = response['rows'][0]
    if (source.get('conversation_id') != expected['conversation_id'] or source.get('message_id') != expected['message_id']
            or not isinstance(source.get('text'), str)
            or source_sha256(source['text']) != expected['source_sha256']):
        raise ValueError('source_changed')
    event = {'conversation_id': source['conversation_id'], 'message_id': source['message_id'],
             'text': source['text'], 'create_time': source['message_time'], 'sender': source['sender_name'],
             'sender_id': source.get('sender_id'), 'group': source['group_name'], 'context_status': 'complete'}
    if attachment_only(event):
        raise ValueError('attachment_requires_context')
    evidence = extractor(event)
    config = getattr(processor, 'runtime_config', {})
    clock = config.get('pi_clock', lambda: datetime.now(ZoneInfo('Asia/Shanghai')))
    plan = prepare_create(event, evidence, processor.self_user, clock(), config)
    result = apply_saved_verdict(processor, event, {'decision': 'CREATE', 'evidence': evidence, 'link_ref': None},
                                 title=plan['title'], due_iso=plan['due_iso'], business_key=plan['business_key'],
                                 owner_verified=True, prior_review=authorization['action'], telegram_update_id=update_id)
    if result.get('status') == 'EXTERNAL_CREATED' and result.get('task_id') and not result.get('reconciliation_required'):
        mark_create_applied(connection_factory, update_id, expected['id'], result['task_id'])
    return result


def mark_create_applied(connection_factory, update_id, action_id, task_id):
    conn = connection_factory()
    try:
        with conn.cursor() as cur:
            cur.execute('SELECT status,external_task_id,last_error FROM message_action WHERE id=%s FOR UPDATE', (action_id,))
            action = cur.fetchone()
            cur.execute('SELECT action_id,decision,applied_at FROM message_action_telegram_decision WHERE telegram_update_id=%s FOR UPDATE', (update_id,))
            decision = cur.fetchone()
            if (not action or action['status'] != 'EXTERNAL_CREATED' or str(action['external_task_id']) != str(task_id)
                    or action['last_error'] or not decision or decision['action_id'] != action_id or decision['decision'] != 'create'):
                raise ValueError('create_readback_mismatch')
            if decision['applied_at'] is None:
                cur.execute('UPDATE message_action_telegram_decision SET applied_at=CURRENT_TIMESTAMP(6) WHERE telegram_update_id=%s AND applied_at IS NULL', (update_id,))
                if cur.rowcount != 1:
                    raise ValueError('create_receipt_update_failed')
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()
