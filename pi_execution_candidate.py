"""Isolated adapter from a saved Pi verdict to DingTodo's existing execution methods."""
from datetime import datetime
from hashlib import sha256
import re

from live_runner import CHINA_TZ
from pi_scan_judge import source_view
from routing import _hash_key, assemble_faithful_title, normalize_text, parse_due_datetime


def _read_one(processor, where, values):
    # Only two internal predicates; the caller never supplies SQL.
    predicate = {'source': 'conversation_id=%s AND message_id=%s', 'action': 'id=%s'}[where]
    connection = processor.writer.connect_factory()
    try:
        with connection.cursor() as cursor:
            cursor.execute('SELECT id, status, business_key, external_task_id, last_error '
                           f', updated_at FROM message_action WHERE action_key=%s AND {predicate}', ('todo', *values))
            return cursor.fetchone()
    finally:
        connection.close()


def process_pi_event(processor, event, judge):
    prior = _read_one(processor, 'source', (event['conversation_id'], event['message_id']))
    if prior and prior['status'] in {'CLAIMED', 'EXTERNAL_CREATED'}:
        return {'action_id': prior['id'], 'status': prior['status'],
                'reconciliation_required': bool(prior['last_error']) or prior['status'] == 'CLAIMED'}
    try:
        verdict = judge(event)
    except (RuntimeError, OSError, ValueError):
        verdict = None
    if (not isinstance(verdict, dict) or set(verdict) != {'decision', 'evidence', 'link_ref'}
            or verdict['decision'] not in ('CREATE', 'IGNORE', 'REVIEW', 'LINK')):
        return apply_saved_verdict(processor, event, {'decision': 'REVIEW'}, review_reason='pi_judge_unavailable')
    decision = verdict['decision']
    if decision not in ('CREATE', 'LINK'):
        return apply_saved_verdict(processor, event, verdict, review_reason='pi_business_review')
    text = source_view(event)
    value = processor.runtime_config.get('pi_confirmed_dispatchers', {}).get(event.get('sender_id'))
    approved = (isinstance(value, dict) and value.get('name') == event.get('sender')
                and value.get('role') == 'materials_dispatch_clerk'
                and event.get('context_status') == 'complete' and not event.get('thread_context_status') == 'partial'
                and processor.writer_extension_supported)
    live_cutoff = processor.runtime_config.get('pi_live_cutoff')
    if approved and live_cutoff is not None:
        sent = datetime.fromisoformat(event['create_time'])
        sent = sent.replace(tzinfo=CHINA_TZ) if sent.tzinfo is None else sent
        approved = sent >= live_cutoff
    title = due = business_key = None
    cited = verdict.get('evidence')
    if approved and text and isinstance(cited, dict) and set(cited) == {'audience', 'object', 'action', 'deadline'}:
        audience, obj, action, deadline = (cited[k] for k in ('audience', 'object', 'action', 'deadline'))
        spans_valid = all(isinstance(s, str) and 0 < len(s.strip()) <= 100 and s in text
                          for s in (audience, obj, action))
        deadline_valid = deadline is None or (isinstance(deadline, str) and 0 < len(deadline) <= 60 and deadline in text)
        scope_valid = spans_valid and any(x in audience for x in (
            '各工班', '各位工班长', '各班组', '所有工班', '铁炉西工班', '[角色点名：工班长]'))
        scope_valid = scope_valid or (spans_valid and bool(re.fullmatch(r'各[^。；\n]{1,16}(?:和|及|、)班组', audience)))
        if scope_valid and deadline_valid:
            stamp = datetime.fromisoformat(event['create_time'])
            stamp = stamp.replace(tzinfo=CHINA_TZ) if stamp.tzinfo is None else stamp.astimezone(CHINA_TZ)
            title = assemble_faithful_title(obj, action)
            if deadline is not None:
                # A time for a distinct action must not become this task's due time.
                same_clause = any(action in clause and deadline in clause for clause in re.split(r'[。；;\n]', text))
                if same_clause:
                    _, due = parse_due_datetime(deadline, stamp.date())
                if due is None:
                    title = None
            if title:
                business_key = _hash_key('|'.join((normalize_text(title), str(processor.self_user.get('name', '')),
                    (due or '')[:10], '', stamp.date().isoformat(), normalize_text(text))))
    now = processor.runtime_config.get('pi_clock', lambda: datetime.now(CHINA_TZ))
    if live_cutoff is not None and due is not None and datetime.fromisoformat(due) <= now():
        approved = False
    target = None
    ref = verdict.get('link_ref')
    if decision == 'LINK' and isinstance(ref, str) and re.fullmatch(r'[1-9][0-9]{0,17}', ref):
        row = _read_one(processor, 'action', (int(ref),))
        if row and row['status'] == 'EXTERNAL_CREATED' and row['external_task_id'] and not row['last_error']:
            target = {'action_id': row['id'], 'task_id': row['external_task_id'], 'business_key': row['business_key']}
    return apply_saved_verdict(processor, event, verdict, title=title, due_iso=due,
                               business_key=business_key, owner_verified=approved, verified_target=target,
                               prior_review=prior if prior and prior['status'] == 'REVIEW' else None)


def apply_saved_verdict(processor, event, verdict, *, title=None, due_iso=None,
                        business_key=None, owner_verified=False, verified_target=None, prior_review=None,
                        review_reason='pi_saved_verdict'):
    """Trusted replay supplies source-bound title, deadline, and authorization, not the model."""
    from routing import build_source_comment

    if processor.mode != 'production' or not processor.write_ledger or not processor.allow_external_writes:
        raise ValueError('durable_execution_required')
    decision = verdict.get('decision') if isinstance(verdict, dict) else None
    if decision not in ('CREATE', 'IGNORE', 'REVIEW', 'LINK'):
        decision = 'REVIEW'
    owner = processor.self_user
    plan = {'decision': decision, 'reason': review_reason if decision == 'REVIEW' else 'pi_saved_verdict'}
    if decision in ('CREATE', 'LINK'):
        if not (owner_verified and owner.get('user_id') and owner.get('name') and title and business_key):
            plan.update(decision='REVIEW', reason='pi_execution_fields_unverified')
        else:
            plan.update(title=title, due_iso=due_iso, business_key=business_key,
                        executor_ids=[owner['user_id']], executor_names=[owner['name']],
                        comment=build_source_comment(event), priority=20)
    if plan['decision'] == 'LINK':
        try:
            if not verified_target or str(verdict.get('link_ref')) != str(verified_target['action_id']):
                raise ValueError('target_reference_unverified')
            target_id = verified_target['task_id']
            detail = processor.dws.get_todo(target_id)
            namespace = processor.runtime_config.get('pi_receipt_identity') or {}
            target_owner = namespace.get('task_owner_id', owner['user_id'])
            if (str(detail.get('taskId')) != target_id or detail.get('subject') != title
                    or verified_target['business_key'] != business_key
                    or detail.get('isDone') is not False
                    or detail.get('executorIds') != [target_owner]):
                raise ValueError('target_readback_mismatch')
            plan['decision'] = 'IGNORE'
        except (KeyError, RuntimeError, OSError, ValueError):
            plan = {'decision': 'REVIEW', 'reason': 'pi_link_unverified'}
    if plan['decision'] != 'CREATE':
        ledger = processor._write_ledger(event, plan)
        if decision == 'LINK' and plan['decision'] == 'IGNORE':
            if (str(ledger.get('duplicate_of_action_id')) != str(verified_target['action_id'])
                    or ledger.get('effective_external_task_id') != target_id):
                raise RuntimeError('pi_link_not_verified_in_ledger')
        return ledger

    try:
        duplicate = processor._find_existing_business_todo(event, plan)
    except (RuntimeError, OSError, ValueError):
        return processor._write_ledger(event, {'decision': 'REVIEW', 'reason': 'pi_dedup_unavailable'})
    if duplicate:
        return processor._write_ledger(event, {'decision': 'REVIEW', 'reason': 'pi_duplicate_needs_binding'})
    if prior_review is not None:
        from polardb_work_writer.writer import InvalidWriteRequest, WriteError
        try:
            claim = processor.writer.execute({
                'operation': 'claim_pi_review_create', 'action_id': prior_review['id'],
                'conversation_id': event['conversation_id'], 'message_id': event['message_id'],
                'expected_updated_at': prior_review['updated_at'],
                'expected_business_key': prior_review['business_key'],
                'source_sha256': sha256(event['text'].encode('utf-8')).hexdigest(),
                'pi_evidence': {'title': title, 'due_iso': due_iso, 'business_key': business_key,
                                'executor_id': owner['user_id'], 'source_spans': verdict.get('evidence')},
            })
        except (WriteError, ValueError, OSError) as exc:
            return {'action_id': prior_review['id'], 'status': 'REVIEW', 'reason': 'pi_takeover_not_confirmed',
                    'error': str(exc) if isinstance(exc, (WriteError, InvalidWriteRequest)) else type(exc).__name__}
        ledger = {**claim, 'created': claim.get('committed') is True}
    else:
        ledger = processor._write_ledger(event, plan)
    action_id = ledger.get('action_id')
    if (ledger.get('ok') is not True or ledger.get('committed') is not True
            or ledger.get('created') is not True or not action_id or ledger.get('duplicate_of_action_id')
            or ledger.get('row', {}).get('status') != 'CLAIMED'):
        if ledger.get('row', {}).get('last_error') in ('create_write_started', 'create_outcome_unknown', 'create_readback_unverified'):
            return {**ledger, 'reconciliation_required': True}
        return ledger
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
