"""Sequential execution stages for a verified Pi CREATE plan."""
import re

from pi_task_identity import source_sha256


class DuplicateRefusal:
    def __init__(self, result):
        self.result = result


def duplicate_gate(processor, event, plan):
    try:
        duplicate = processor._find_existing_business_todo(event, plan)
    except (RuntimeError, OSError, ValueError):
        return DuplicateRefusal(processor._write_ledger(event, {'decision': 'REVIEW', 'reason': 'pi_dedup_unavailable'}))
    if duplicate:
        return DuplicateRefusal(processor._write_ledger(event, {'decision': 'REVIEW', 'reason': 'pi_duplicate_needs_binding'}))
    return None


def claim_create(processor, event, plan, verdict, title, due_iso, business_key, owner,
                 prior_review, telegram_update_id):
    """Return (is_early_return, result), where result is a ledger or refusal."""
    if prior_review is not None:
        from pathlib import Path
        import pi_claim_identity
        from polardb_work_writer.writer import InvalidWriteRequest, WriteError
        if Path(pi_claim_identity.__file__).resolve().parent != Path(__file__).resolve().parent:
            raise ValueError('claim_identity_runtime_mismatch')
        try:
            claim = processor.writer.execute({
                'operation': 'claim_pi_review_create', 'action_id': prior_review['id'],
                'conversation_id': event['conversation_id'], 'message_id': event['message_id'],
                'expected_updated_at': prior_review['updated_at'],
                'expected_business_key': prior_review['business_key'],
                'source_sha256': source_sha256(event['text']),
                'telegram_update_id': telegram_update_id,
                'pi_evidence': {'title': title, 'due_iso': due_iso, 'business_key': business_key,
                                'executor_id': owner['user_id'], 'source_spans': verdict.get('evidence'),
                                **pi_claim_identity.review_sender_evidence(event, telegram_update_id)},
            })
        except (WriteError, ValueError, OSError) as exc:
            return True, {'action_id': prior_review['id'], 'status': 'REVIEW', 'reason': 'pi_takeover_not_confirmed',
                          'error': str(exc) if isinstance(exc, (WriteError, InvalidWriteRequest)) else type(exc).__name__}
        ledger = {**claim, 'created': claim.get('committed') is True}
    else:
        ledger = processor._write_ledger(event, plan)
    return False, ledger


def confirmed_claim_gate(ledger):
    action_id = ledger.get('action_id')
    if (ledger.get('ok') is not True or ledger.get('committed') is not True
            or ledger.get('created') is not True or not action_id or ledger.get('duplicate_of_action_id')
            or ledger.get('row', {}).get('status') != 'CLAIMED'):
        if (ledger.get('row', {}).get('status') == 'CLAIMED'
                and not ledger.get('row', {}).get('external_task_id')):
            return False, {**ledger, 'reconciliation_required': True}
        if ledger.get('row', {}).get('last_error') in ('create_write_started', 'create_outcome_unknown', 'create_readback_unverified'):
            return False, {**ledger, 'reconciliation_required': True}
        return False, ledger
    return True, action_id


def run_create_flow(processor, event, plan, verdict, title, due_iso, business_key, owner,
                    prior_review, telegram_update_id, *, claim, confirm, submit):
    """Return (reached_submit, result); callers own refusal and readback policy.

    Stages are passed explicitly to retain caller-local substitution seams.
    Exceptions are handled by the stages or propagate unchanged.
    """
    early, ledger = claim(processor, event, plan, verdict, title, due_iso, business_key,
                          owner, prior_review, telegram_update_id)
    if early:
        return False, ledger
    confirmed, result = confirm(ledger)
    if not confirmed:
        return False, result
    return True, submit(processor, event, plan, ledger, result)


def submit_readback_status(processor, event, plan, ledger, action_id):
    linked_id = None

    def link(task):
        nonlocal linked_id
        processor._persist_created_task(ledger, task)
        linked_id = task

    try:
        task_id = processor._write_external(
            event, plan, action_id=action_id, claim_acquired=True, test_only=False,
            on_created=link,
            on_comment_state=lambda state: processor._persist_action_status(
                action_id, 'EXTERNAL_CREATED', state, require_confirmed=True),
        )
    except (RuntimeError, OSError, ValueError) as exc:
        # Preserve the durable claim. A retry must reconcile, never submit again.
        task_id = getattr(exc, 'task_id', None)
        if not isinstance(task_id, str) or not re.fullmatch(r'[\w-]{1,100}', task_id):
            task_id = None
        status = 'EXTERNAL_CREATED' if linked_id else 'CLAIMED'
        marker = 'create_readback_unverified' if linked_id else 'create_outcome_unknown'
        processor._persist_action_status(action_id, status, marker,
                                         external_task_id=linked_id or task_id, require_confirmed=True)
        return {'action_id': action_id, 'status': status, 'reconciliation_required': True}
    processor._persist_action_status(action_id, 'EXTERNAL_CREATED', None, require_confirmed=True)
    return {'action_id': action_id, 'task_id': task_id, 'status': 'EXTERNAL_CREATED'}
