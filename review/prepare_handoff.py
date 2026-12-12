"""Build a source-bound handoff from an already complete authoritative read."""
from datetime import datetime
from format_handoff import render_handoff


def prepare(action, source, *, after):
    if not isinstance(action, dict) or not isinstance(source, dict):
        raise ValueError('invalid_read')
    if action.get('status') != 'REVIEW' or action.get('action_key') != 'todo':
        raise ValueError('not_todo_review')
    reason_code = action.get('last_error')
    if reason_code not in (None, '', 'pi_business_review', 'pi_judge_unavailable', 'pi_execution_fields_unverified'):
        raise ValueError('not_confirmed_business_review')
    for key in ('external_task_id', 'duplicate_of_action_id', 'parent_action_id'):
        if action.get(key) not in (None, ''):
            raise ValueError('linked_action')
    for key in ('conversation_id', 'message_id'):
        if not action.get(key) or action[key] != source.get(key):
            raise ValueError('source_identity_mismatch')
    if 'business_key' not in action or not action.get('updated_at'):
        raise ValueError('missing_version_or_key')
    created = action.get('created_at')
    if isinstance(created, str):
        created = datetime.fromisoformat(created)
    if not isinstance(created, datetime) or created < after:
        raise ValueError('outside_new_handoff_window')
    reasons = {
        'pi_execution_fields_unverified': '执行所需字段未通过验证，请人工核对；具体缺失字段未记录',
        'pi_judge_unavailable': '初判不可用，请人工核对',
        'pi_business_review': 'Pi 无法确定是否需要为您建单',
    }
    reason = reasons.get(reason_code, '初判未完成，请人工核对是否需要建单')
    action_id = int(action['id'])
    text, digest = render_handoff(action_id, source, reason)
    result = {'action_id': action_id, 'text': text, 'source_sha256': digest,
              'action': {key: action[key] for key in ('id', 'status', 'conversation_id', 'message_id', 'business_key', 'updated_at')}}
    result['_manual_context'] = {'source_text': source['text'], 'group': source['group_name'],
                                 'task_kind': 'todo', 'handoff_reason': str(reason_code or 'initial_review'),
                                 'second_status': 'not_performed'}
    return result
