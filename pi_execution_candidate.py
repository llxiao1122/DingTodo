"""Isolated adapter from a saved Pi verdict to DingTodo's existing execution methods."""
from datetime import datetime
import re

from live_runner import CHINA_TZ, calendar_gate
from department_deadline import DeadlineBlocked, department_deadline
from pi_scan_judge import confirmed_workgroup_members, source_view
from routing import assemble_faithful_title, parse_due_datetime
from pi_task_identity import pi_business_key
from pi_create_execution import duplicate_gate, claim_create, confirmed_claim_gate, submit_readback_status
from pi_create_state import already_started, verified_external
from pi_evidence_contract import deadline_evidence, valid_core_span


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


def mentions_confirmed_member(audience, text, members):
    if not valid_core_span(audience, text):
        return False
    token = r'@[\u4e00-\u9fff]{2,8}(?:\([\u4e00-\u9fff]{2,8}\))?'
    if not re.fullmatch(token + r'(?:[ \t、，,]+' + token + r')*', audience):
        return False
    for match in re.finditer(r'@([\u4e00-\u9fff]{2,8})(?:\(([\u4e00-\u9fff]{2,8})\))?', audience):
        name, label = match.groups()
        if name in members and label in (None, name) and re.search(
            r'(?<!@)' + re.escape(match[0]) + r'(?![\w(（])', text
        ):
            return True
    return False


def process_pi_event(processor, event, judge):
    prior = _read_one(processor, 'source', (event['conversation_id'], event['message_id']))
    if already_started(prior):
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
    approved = (event.get('context_status') == 'complete' and not event.get('thread_context_status') == 'partial'
                and processor.writer_extension_supported)
    live_cutoff = processor.runtime_config.get('pi_live_cutoff')
    if approved and live_cutoff is not None:
        sent = datetime.fromisoformat(event['create_time'])
        sent = sent.replace(tzinfo=CHINA_TZ) if sent.tzinfo is None else sent
        approved = sent >= live_cutoff
    title = due = business_key = None
    vague_deadline_date = None
    blocked_reason = None
    now = processor.runtime_config.get('pi_clock', lambda: datetime.now(CHINA_TZ))
    cited = verdict.get('evidence')
    if approved and text and isinstance(cited, dict) and set(cited) == {'audience', 'object', 'action', 'deadline'}:
        audience, obj, action, deadline = (cited[k] for k in ('audience', 'object', 'action', 'deadline'))
        spans_valid = all(valid_core_span(s, text) for s in (audience, obj, action))
        # The current writer binds the task to the configured owner only.
        owner_name = str(processor.self_user.get('name') or '')
        owner_audience = bool(owner_name and audience in (owner_name, '@' + owner_name,
            '@' + owner_name + '(' + owner_name + ')'))
        group_audience = audience in ('铁炉西工班', '铁炉西班组', '各工班', '各工班长', '各班组', '各班组长')
        member_audience = mentions_confirmed_member(audience, text, confirmed_workgroup_members())
        spans_valid = spans_valid and (owner_audience or group_audience or member_audience)
        deadline_valid = deadline is None or (isinstance(deadline, str) and 0 < len(deadline) <= 60 and deadline in text)
        if spans_valid and deadline_valid:
            stamp = datetime.fromisoformat(event['create_time'])
            stamp = stamp.replace(tzinfo=CHINA_TZ) if stamp.tzinfo is None else stamp.astimezone(CHINA_TZ)
            title = assemble_faithful_title(obj, action)
            if deadline is not None:
                # A time for a distinct action must not become this task's due time.
                clauses, explicit_limit, explicit_clock = deadline_evidence(text, audience, obj, action, deadline)
                resolved = None
                if clauses and explicit_limit:
                    try:
                        resolved = department_deadline(deadline, stamp, now(), processor.runtime_config,
                                                       calendar_gate=calendar_gate)
                    except DeadlineBlocked as exc:
                        blocked_reason = str(exc)
                if blocked_reason:
                    title = None
                elif resolved is not None:
                    _, due = resolved
                elif clauses and explicit_limit and explicit_clock:
                    _, due = parse_due_datetime(deadline, stamp.date())
                elif clauses and explicit_limit and not explicit_clock:
                    vague_deadline_date, _ = parse_due_datetime(deadline, stamp.date())
                    suffix = '（' + deadline + '）'
                    title = title[:80-len(suffix)] + suffix if vague_deadline_date else None
                else:
                    title = None
                if explicit_clock and due is None:
                    title = None
            if title:
                business_key = pi_business_key(title, str(processor.self_user.get('name', '')),
                    due, stamp.date().isoformat(), text)
    if blocked_reason:
        # Calendar denial may combine holidays and technical ambiguity.
        reason = 'pi_business_review' if blocked_reason in ('deadline_expired', 'deadline_nonworkday') else blocked_reason
        return apply_saved_verdict(processor, event, {'decision': 'REVIEW'}, review_reason=reason)
    if live_cutoff is not None and due is not None and datetime.fromisoformat(due) <= now():
        approved = False
    if vague_deadline_date is not None and vague_deadline_date <= now().astimezone(CHINA_TZ).date().isoformat():
        approved = False
    target = None
    ref = verdict.get('link_ref')
    if decision == 'LINK' and isinstance(ref, str) and re.fullmatch(r'[1-9][0-9]{0,17}', ref):
        row = _read_one(processor, 'action', (int(ref),))
        if verified_external(row):
            target = {'action_id': row['id'], 'task_id': row['external_task_id'], 'business_key': row['business_key']}
    return apply_saved_verdict(processor, event, verdict, title=title, due_iso=due,
                               business_key=business_key, owner_verified=approved, verified_target=target,
                               prior_review=prior if prior and prior['status'] == 'REVIEW' else None)


def apply_saved_verdict(processor, event, verdict, *, title=None, due_iso=None,
                        business_key=None, owner_verified=False, verified_target=None, prior_review=None,
                        review_reason='pi_saved_verdict', telegram_update_id=None):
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

    refusal = duplicate_gate(processor, event, plan)
    if refusal is not None:
        return refusal.result
    early, ledger = claim_create(processor, event, plan, verdict, title, due_iso, business_key,
                                 owner, prior_review, telegram_update_id)
    if early:
        return ledger
    confirmed, result = confirmed_claim_gate(ledger)
    if not confirmed:
        return result
    return submit_readback_status(processor, event, plan, ledger, result)
