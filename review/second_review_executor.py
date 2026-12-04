"""Guarded, source/version-bound execution for Pi's independent REVIEW decision.

No user decisions are synthesized. Definite Pi ignores are recorded as Pi
transitions, not human decisions. A user decision always wins a race.
"""
import fcntl
import os
import re
from datetime import datetime
from zoneinfo import ZoneInfo

from pi_task_identity import source_sha256
from pi_create_execution import claim_create, confirmed_claim_gate, submit_readback_status
from prepare_create import prepare_create
from routing import build_source_comment
from second_review_router import SafeRefusal


def source_event(adapter, candidate):
    expected = candidate['action']
    response = adapter.query({'view': 'message', 'conversation_id': expected['conversation_id'],
                              'message_id': expected['message_id'], 'limit': 2})
    if (not isinstance(response, dict) or response.get('view') != 'message'
            or response.get('matched_count') != 1 or response.get('returned_count') != 1
            or response.get('has_more') is not False or len(response.get('rows', [])) != 1):
        raise ValueError('source_read_unverified')
    source = response['rows'][0]
    if (source.get('conversation_id') != expected['conversation_id']
            or source.get('message_id') != expected['message_id']
            or not isinstance(source.get('text'), str)
            or source_sha256(source['text']) != candidate['source_sha256']):
        raise ValueError('source_changed')
    return {'conversation_id': source['conversation_id'], 'message_id': source['message_id'],
            'text': source['text'], 'create_time': source['message_time'], 'sender': source['sender_name'],
            'sender_id': source.get('sender_id'), 'group': source['group_name'], 'context_status': 'complete'}


def apply_pi_ignore(writer, candidate):
    expected = candidate['action']
    result = writer.execute({'operation': 'resolve_pi_review_ignore', 'action_id': expected['id'],
                             'conversation_id': expected['conversation_id'], 'message_id': expected['message_id'],
                             'expected_updated_at': expected['updated_at'], 'expected_business_key': expected['business_key'],
                             'source_sha256': candidate['source_sha256']})
    if result.get('ok') is not True or result.get('committed') is not True or result.get('row', {}).get('status') != 'IGNORED':
        raise ValueError('ignore_readback_unverified')
    return {'verified': True, 'status': 'IGNORED'}


class Executor:
    def __init__(self, adapter, connection_factory, processor_factory, lock_path='/var/lib/dingtodo/state/work.lock', trusted_senders=(), trusted_sender_names=(), trusted_name_conversations=()):
        self.lock_path = lock_path
        self.trusted_senders = frozenset(trusted_senders)
        self.trusted_sender_names = frozenset(trusted_sender_names)
        self.trusted_name_conversations = frozenset(trusted_name_conversations)
        self.adapter = adapter
        self.connection_factory = connection_factory
        self.processor_factory = processor_factory
        self.prepared = {}
        self.processor = None

    def validate(self, candidate, verdict):
        event = source_event(self.adapter, candidate)
        if verdict['decision'] == 'IGNORE':
            return re.fullmatch(r'\s*(?:收到|收悉|好的|知悉)[。！!\s]*', event['text']) is not None
        sender_id = event.get('sender_id')
        trusted_id = isinstance(sender_id, str) and bool(sender_id) and sender_id in self.trusted_senders
        trusted_name = (event.get('sender') in self.trusted_sender_names
                        and event.get('conversation_id') in self.trusted_name_conversations)
        if not trusted_id and not trusted_name:
            return False
        evidence = verdict.get('evidence') or {}
        audience = evidence.get('audience')
        if verdict['decision'] != 'CREATE' or audience != '李林骁':
            return False
        action = evidence.get('action')
        obj = evidence.get('object')
        deadline = evidence.get('deadline')
        if (action not in ('提交', '填写', '核对', '整理', '反馈') or not isinstance(obj, str)
                or not 2 <= len(obj) <= 30
                or re.search(r'不|无|无需|若|如|或|可|可能|暂|待|条件|请示|假设|未|转发|撤销|取消|引用|[，,、；;：:\n]', obj)):
            return False
        if deadline is not None and (not isinstance(deadline, str) or not re.match(r'^(?:截止|截至|最晚)', deadline)):
            return False
        suffix = re.escape(deadline) if deadline is not None else ''
        if re.fullmatch(r'请李林骁' + re.escape(action) + re.escape(obj) + suffix + r'[。！!\s]*', event['text']) is None:
            return False
        if self.processor is None:
            self.processor = self.processor_factory(self.adapter)
        now = self.processor.runtime_config.get('pi_clock', lambda: datetime.now(ZoneInfo('Asia/Shanghai')))()
        plan = prepare_create(event, verdict['evidence'], self.processor.self_user, now, self.processor.runtime_config)
        check = {'decision': 'CREATE', 'title': plan['title'], 'due_iso': plan['due_iso'], 'business_key': plan['business_key'],
                 'executor_ids': [self.processor.self_user['user_id']], 'executor_names': [self.processor.self_user['name']]}
        if self.processor._find_existing_business_todo(event, check):
            return False
        self.prepared[candidate['action_id']] = (event, plan)
        return True

    def execute(self, candidate, verdict):
        try:
            fd = os.open(self.lock_path, os.O_RDWR | os.O_NOFOLLOW)
        except OSError as error:
            raise SafeRefusal('work_lock_unavailable') from error
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise SafeRefusal('work_lock_busy') from error
            return self._execute_locked(candidate, verdict)
        finally:
            os.close(fd)

    def _execute_locked(self, candidate, verdict):
        if verdict['decision'] == 'IGNORE':
            if self.processor is None:
                self.processor = self.processor_factory(self.adapter)
            return apply_pi_ignore(self.processor.writer, candidate)
        event, prepared = self.prepared.pop(candidate['action_id'])
        current = source_event(self.adapter, candidate)
        if any(current.get(k) != event.get(k) for k in ('text', 'sender', 'sender_id', 'conversation_id', 'message_id')):
            raise SafeRefusal('source_identity_changed')
        processor = self.processor
        owner = processor.self_user
        plan = {'decision': 'CREATE', 'reason': 'pi_second_review', 'title': prepared['title'],
                'due_iso': prepared['due_iso'], 'business_key': prepared['business_key'],
                'executor_ids': [owner['user_id']], 'executor_names': [owner['name']],
                'comment': build_source_comment(event), 'priority': 20}
        if processor._find_existing_business_todo(event, plan):
            raise SafeRefusal('duplicate_needs_human_review')
        early, ledger = claim_create(processor, event, plan, verdict, plan['title'], plan['due_iso'],
                                     plan['business_key'], owner, candidate['action'], None)
        if early:
            raise ValueError('claim_unconfirmed')
        confirmed, result = confirmed_claim_gate(ledger)
        if not confirmed:
            raise ValueError('claim_unconfirmed')
        result = submit_readback_status(processor, event, plan, ledger, result)
        if result.get('status') != 'EXTERNAL_CREATED' or not result.get('task_id') or result.get('reconciliation_required'):
            raise ValueError('create_unverified')
        return {'verified': True, 'status': 'EXTERNAL_CREATED', 'task_id': result['task_id']}
