"""Run persisted create decisions once using the normal guarded production executor."""
import json
import os
from execute_create import execute_create
from reconcile_created import reconcile_from_dws
from processing_progress import cached, install, mark_failed, mark_verified, notification_terminal


def _saved_verdict_only(_event):
    raise RuntimeError('saved_verdict_only')


def build_processor(adapter):
    from dws_adapter import DwsClient
    from event_scan_runtime import EventProcessor, configure_writer_environment
    from polardb_work_writer.writer import WorkWriter
    configure_writer_environment()
    dws = DwsClient(confirmed_official_writes=True)
    owner = dws.get_self()
    if owner.get('name') != '陆明舟' or owner.get('user_id') != os.environ['DINGTODO_PI_OWNER_ID']:
        raise ValueError('owner_identity_mismatch')
    response = adapter.query({'view':'runtime_config'})
    config = response.get('config')
    if not isinstance(config, dict):
        raise ValueError('runtime_config_unavailable')
    identity = {'task_owner_id': os.environ['DINGTODO_PI_RECEIPT_OWNER_ID'],
                'executor_info_id': os.environ['DINGTODO_PI_RECEIPT_INFO_ID']}
    if not all(identity.values()):
        raise ValueError('receipt_identity_missing')
    processor = EventProcessor({**config, 'pi_receipt_identity': identity}, owner, mode='production',
                               write_ledger=True, allow_external_writes=True, dws=dws, writer=WorkWriter(),
                               pi_judge=_saved_verdict_only)
    if not processor.writer_extension_supported:
        raise ValueError('writer_contract_unavailable')
    return processor


PAUSABLE_ERRORS = frozenset((
    'deadline_expired', 'deadline_action_unbound', 'attachment_requires_context',
    'authorization_unverified', 'source_intent_unverified', 'source_span_invalid',
    'object_action_unbound', 'decision_already_applied',
    'deadline_time_not_explicit', 'deadline_role_unclear', 'possible_deadline_not_bound',
    'deadline_expired_or_ambiguous', 'source_changed', 'action_changed',
))


def pause_with_notification(db, action_id, update_id, reason):
    db.execute('BEGIN IMMEDIATE')
    try:
        db.execute('INSERT OR IGNORE INTO create_pause(action_id,reason) VALUES(?,?)', (action_id, reason))
        db.execute("INSERT OR IGNORE INTO outcome_notification(action_id,update_id,outcome,state) VALUES(?,?,?,'pending')",
                   (action_id, update_id, reason))
        db.commit()
    except BaseException:
        db.rollback()
        raise


def require_authorization(db, row):
    from telegram_decision import literal_decision, PATTERN
    receipt = db.execute('''SELECT d.actor,d.text,p.raw_text FROM handoff h
        JOIN decision_history d ON d.update_id=h.decision_update_id AND d.action_id=h.action_id
        JOIN authenticated_reply_provenance p ON p.update_id=d.update_id
        WHERE h.action_id=? AND h.decision_update_id=? AND h.delivery_state='sent'
        AND h.decision='create' AND d.decision=h.decision AND d.actor=h.decision_actor
        AND d.text=h.decision_text''', (row['action_id'], row['decision_update_id'])).fetchone()
    if receipt and str(receipt['actor']) == os.environ.get('REVIEW_TELEGRAM_USER_ID'):
        raw = receipt['raw_text'].strip()
        match = PATTERN.fullmatch(raw)
        if (match and int(match[1]) == row['action_id'] and match[2] == '建单'
                and not match[3] and receipt['text'] == ''):
            return
        if raw == receipt['text'] and literal_decision(raw) == 'create':
            return
    raise ValueError('authorization_unverified')


def apply_recorded_creates(db, adapter, connection_factory, processor_factory=build_processor):
    rows = db.execute("SELECT action_id,snapshot,decision_update_id FROM handoff WHERE decision='create' AND action_id NOT IN (SELECT action_id FROM test_only_handoff) AND action_id NOT IN (SELECT action_id FROM create_pause) ORDER BY action_id").fetchall()
    outcomes, errors = [], []
    if not rows:
        return {'outcomes': outcomes, 'errors': errors}
    processor = None
    skipped = 0
    install(db)
    for row in rows:
        try:
            prior = cached(db, 'create', row)
            if prior is not None and notification_terminal(db, 'create', row):
                if prior.get('status') != 'EXTERNAL_CREATED' or not prior.get('task_id') or prior.get('reconciliation_required'):
                    raise ValueError('invalid_create_progress')
                skipped += 1
                continue
            snapshot = json.loads(row['snapshot'])
            expected = dict(snapshot['action'], source_sha256=snapshot['source_sha256'])
            if expected['id'] != row['action_id']:
                raise ValueError('action_changed')
            require_authorization(db, row)
            if processor is None:
                processor = processor_factory(adapter)
            result = execute_create(processor, adapter, connection_factory, row['decision_update_id'], expected)
            if result.get('status') == 'EXTERNAL_CREATED' and result.get('reconciliation_required'):
                identity = processor.runtime_config['pi_receipt_identity']
                task_id = reconcile_from_dws(connection_factory, processor.dws, action_id=row['action_id'],
                                             update_id=row['decision_update_id'], owner_id=identity['task_owner_id'],
                                             info_id=identity['executor_info_id'])
                if task_id:
                    result = {'status': 'EXTERNAL_CREATED', 'task_id': task_id, 'reconciled': True}
            if result.get('status') == 'EXTERNAL_CREATED' and result.get('task_id') and not result.get('reconciliation_required'):
                mark_verified(db, 'create', row, {'status': 'EXTERNAL_CREATED', 'task_id': str(result['task_id'])})
            else:
                mark_failed(db, 'create', row)
            outcomes.append({'action_id': row['action_id'], 'result': result})
        except Exception as error:
            mark_failed(db, 'create', row)
            if str(error) in PAUSABLE_ERRORS:
                pause_with_notification(db, row['action_id'], row['decision_update_id'], str(error))
            errors.append({'action_id': row['action_id'], 'error_type': type(error).__name__, 'error': str(error)[:150]})
    result = {'outcomes': outcomes, 'errors': errors}
    if skipped:
        result['skipped_verified'] = skipped
    return result
