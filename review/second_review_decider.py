"""Source-bound second Pi judgment. This module makes no business writes."""
from pi_scan_judge import attachment_only, make_judge
from pi_task_identity import source_sha256


def judge_candidate(adapter, candidate, judge=None):
    action = candidate['action']
    response = adapter.query({'view': 'message', 'conversation_id': action['conversation_id'],
                              'message_id': action['message_id'], 'limit': 2})
    if (not isinstance(response, dict) or response.get('view') != 'message'
            or response.get('matched_count') != 1 or response.get('returned_count') != 1
            or response.get('has_more') is not False or len(response.get('rows', [])) != 1):
        raise ValueError('source_read_unverified')
    source = response['rows'][0]
    if (source.get('conversation_id') != action['conversation_id']
            or source.get('message_id') != action['message_id']
            or not isinstance(source.get('text'), str)
            or source_sha256(source['text']) != candidate['source_sha256']):
        raise ValueError('source_changed')
    event = {'conversation_id': source['conversation_id'], 'message_id': source['message_id'],
             'text': source['text'], 'create_time': source['message_time'], 'sender': source['sender_name'],
             'sender_id': source.get('sender_id'), 'group': source['group_name'], 'context_status': 'complete'}
    context = {'group': source['group_name'], 'task_kind': 'todo', 'source_text': source['text']}
    if attachment_only(event):
        context['second_status'] = 'attachment_without_text'
        return {'decision': 'REVIEW', 'evidence': None, 'link_ref': None}, context
    try:
        result = (judge or make_judge(None))(event)
        if (not isinstance(result, dict) or set(result) != {'decision', 'evidence', 'link_ref'}
                or result['decision'] not in ('CREATE', 'IGNORE', 'REVIEW') or result['link_ref'] is not None
                or (result['decision'] != 'CREATE' and result['evidence'] is not None)):
            raise ValueError('invalid_second_verdict')
        if result['decision'] == 'CREATE' and (not isinstance(result['evidence'], dict)
                or set(result['evidence']) != {'audience', 'object', 'action', 'deadline'}):
            raise ValueError('invalid_second_evidence')
    except Exception:
        context['second_status'] = 'judge_unavailable_or_invalid'
        return {'decision': 'REVIEW', 'evidence': None, 'link_ref': None}, context
    context['second_status'] = 'judged'
    return result, context
