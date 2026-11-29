"""Build a source-bound handoff from an already complete authoritative read."""
from datetime import datetime
from format_handoff import render_handoff


def prepare(action, source, *, after):
    if not isinstance(action, dict) or not isinstance(source, dict):
        raise ValueError('invalid_read')
    if action.get('status') != 'REVIEW' or action.get('action_key') != 'todo':
        raise ValueError('not_todo_review')
    if action.get('last_error') != 'pi_business_review':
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
    reason = 'Pi 无法确定是否需要为您建单'
    action_id = int(action['id'])
    text, digest = render_handoff(action_id, source, reason)
    return {'action_id': action_id, 'text': text, 'source_sha256': digest,
            'action': {key: action[key] for key in ('id', 'status', 'conversation_id', 'message_id', 'business_key', 'updated_at')}}
