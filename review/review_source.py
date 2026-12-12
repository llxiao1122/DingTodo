"""Shared exact-message reads for review handoff, judgment and execution."""
from pi_task_identity import source_sha256


def read_source_row(adapter, action, *, unverified='source_read_unverified'):
    response = adapter.query({'view': 'message', 'conversation_id': action['conversation_id'],
                              'message_id': action['message_id'], 'limit': 2})
    if (not isinstance(response, dict) or response.get('view') != 'message'
            or response.get('matched_count') != 1 or response.get('returned_count') != 1
            or response.get('has_more') is not False or len(response.get('rows', [])) != 1):
        raise ValueError(unverified)
    return response['rows'][0]


def read_bound_event(adapter, action, binding):
    """Read and verify the source against the action identity and bound digest."""
    source = read_source_row(adapter, action)
    if (source.get('conversation_id') != action['conversation_id']
            or source.get('message_id') != action['message_id']
            or not isinstance(source.get('text'), str)
            or source_sha256(source['text']) != binding['source_sha256']):
        raise ValueError('source_changed')
    return {'conversation_id': source['conversation_id'], 'message_id': source['message_id'],
            'text': source['text'], 'create_time': source['message_time'], 'sender': source['sender_name'],
            'sender_id': source.get('sender_id'), 'group': source['group_name'], 'context_status': 'complete'}
