"""Capture manually resolved reviews only after source and outcome verification."""
import hashlib
import json
from datetime import datetime, timezone

from correction_loop import CorrectionBook
from receipt_contract import expected_from_snapshot


class PendingOutcome(ValueError):
    """A verified user decision has not yet got a safe execution outcome."""


class ManualCorrectionReader:
    def __init__(self, db, connection_factory, allowed_actor):
        self.db = db
        self.connection_factory = connection_factory
        self.allowed_actor = allowed_actor

    def verified_correction(self, decision_id):
        try:
            update_id = int(decision_id)
        except (TypeError, ValueError):
            raise ValueError('invalid_decision_id') from None
        if update_id <= 0 or str(update_id) != decision_id:
            raise ValueError('invalid_decision_id')
        row = self.db.execute('''SELECT d.*,h.snapshot,h.telegram_message_id,h.delivery_state,
            p.reply_message_id,p.telegram_timestamp,p.raw_text,m.source_hash,m.source_version,m.context_json
            FROM decision_history d JOIN handoff h ON h.action_id=d.action_id
            JOIN authenticated_reply_provenance p ON p.update_id=d.update_id
            JOIN manual_review_context m ON m.action_id=d.action_id
              AND m.source_hash=json_extract(h.snapshot,'$.source_sha256')
              AND m.source_version=json_extract(h.snapshot,'$.action.updated_at')
            LEFT JOIN test_only_handoff t ON t.action_id=d.action_id
            WHERE d.update_id=? AND t.action_id IS NULL''', (update_id,)).fetchone()
        if not row or row['actor'] != self.allowed_actor or row['delivery_state'] != 'sent' or row['decision'] not in ('create', 'ignore'):
            raise ValueError('unverified_local_receipt')
        expected = expected_from_snapshot(row['snapshot'])
        context = json.loads(row['context_json'])
        if (expected['id'] != row['action_id'] or expected['source_sha256'] != row['source_hash']
                or expected['updated_at'] != row['source_version'] or context.get('second_status') != 'not_performed'
                or not isinstance(context.get('source_text'), str)
                or hashlib.sha256(context['source_text'].encode()).hexdigest() != row['source_hash']):
            raise ValueError('decision_snapshot_mismatch')
        conn = self.connection_factory()
        try:
            with conn.cursor() as cur:
                cur.execute('SELECT telegram_update_id,action_id,telegram_user_id,telegram_reply_message_id,decision,note,source_sha256,applied_at FROM message_action_telegram_decision WHERE telegram_update_id=%s', (update_id,))
                decision = cur.fetchone()
                fields = ('telegram_update_id', 'action_id', 'telegram_user_id', 'telegram_reply_message_id', 'decision', 'note', 'source_sha256')
                values = (update_id, row['action_id'], row['actor'], row['telegram_message_id'], row['decision'], row['text'], row['source_hash'])
                if not decision or tuple(decision.get(k) for k in fields) != values:
                    raise ValueError('authoritative_receipt_mismatch')
                if decision.get('applied_at') is None:
                    raise PendingOutcome('decision_not_applied')
                cur.execute('SELECT id,status,conversation_id,message_id,external_task_id,duplicate_of_action_id,parent_action_id,last_error FROM message_action WHERE id=%s', (row['action_id'],))
                action = cur.fetchone()
                if not action or any(action.get(k) != expected.get(k) for k in ('id', 'conversation_id', 'message_id')):
                    raise ValueError('action_changed')
                cur.execute('SELECT text FROM message_inbox WHERE conversation_id=%s AND message_id=%s', (action['conversation_id'], action['message_id']))
                source = cur.fetchone()
                if not source or source.get('text') != context['source_text']:
                    raise ValueError('source_changed')
                if row['decision'] == 'ignore':
                    if action['status'] != 'IGNORED' or any(action.get(k) not in (None, '') for k in ('external_task_id', 'duplicate_of_action_id', 'parent_action_id', 'last_error')):
                        raise PendingOutcome('ignore_outcome_unverified')
                    context['execution_status'] = 'ignored_verified'
                else:
                    task_id = str(action.get('external_task_id') or '')
                    if action['status'] != 'EXTERNAL_CREATED' or not task_id or action.get('last_error'):
                        raise PendingOutcome('create_outcome_unverified')
                    cur.execute('SELECT source_sha256,evidence FROM message_action_pi_takeover WHERE action_id=%s ORDER BY id DESC LIMIT 1', (row['action_id'],))
                    audit = cur.fetchone()
                    evidence = audit.get('evidence') if audit else None
                    if isinstance(evidence, str):
                        evidence = json.loads(evidence)
                    if (not audit or audit.get('source_sha256') != row['source_hash'] or not isinstance(evidence, dict)
                            or evidence.get('event_type') != 'external_readback_reconciliation'
                            or str(evidence.get('telegram_update_id')) != str(update_id)
                            or str(evidence.get('task_id')) != task_id or evidence.get('comment_verified') is not True):
                        raise PendingOutcome('create_readback_proof_missing')
                    context['execution_status'] = 'created_reconciled'
                    context['task_id'] = task_id
        finally:
            conn.close()
        initial = {'pi_business_review': 'REVIEW', 'pi_execution_fields_unverified': 'execution_blocked',
                   'pi_judge_unavailable': 'unavailable'}.get(context.get('handoff_reason'), 'unknown')
        return {'decision_id': decision_id, 'action_id': str(row['action_id']),
                'source_sha256': row['source_hash'], 'source_version': row['source_version'],
                'actor_id': str(row['actor']), 'reply_id': str(row['reply_message_id']),
                'decision': row['decision'],
                'decided_at': datetime.fromtimestamp(row['telegram_timestamp'], timezone.utc).isoformat(),
                'initial_judgment': initial, 'second_judgment': 'not_performed',
                'context': context, 'reply_text': row['raw_text']}


def capture_manual(db, connection_factory, allowed_actor, book_path):
    reader = ManualCorrectionReader(db, connection_factory, allowed_actor)
    book = CorrectionBook(book_path, reader)
    result = {'captured': 0, 'pending': 0, 'failed': []}
    try:
        rows = db.execute('''SELECT DISTINCT d.update_id FROM decision_history d
            JOIN handoff h ON h.action_id=d.action_id
            JOIN manual_review_context m ON m.action_id=d.action_id
              AND m.source_hash=json_extract(h.snapshot,'$.source_sha256')
              AND m.source_version=json_extract(h.snapshot,'$.action.updated_at')
            WHERE d.decision IN ('create','ignore') ORDER BY d.update_id''').fetchall()
        for row in rows:
            try:
                book.ingest(str(row['update_id']))
                result['captured'] += 1
            except PendingOutcome:
                result['pending'] += 1
            except Exception as exc:
                result['failed'].append({'update_id': row['update_id'], 'error_type': type(exc).__name__})
    finally:
        book.close()
    return result
