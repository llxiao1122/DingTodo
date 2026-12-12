"""Source-bound second Pi judgment. This module makes no business writes."""
from pi_scan_judge import attachment_only, make_judge
from review_source import read_bound_event


def judge_candidate(adapter, candidate, judge=None):
    event = read_bound_event(adapter, candidate['action'], candidate)
    context = {'group': event['group'], 'task_kind': 'todo', 'source_text': event['text']}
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
                or set(result['evidence']) not in ({'audience', 'object', 'action', 'deadline'}, {'audience', 'object', 'action', 'deadline', 'scope'})):
            raise ValueError('invalid_second_evidence')
    except Exception:
        context['second_status'] = 'judge_unavailable_or_invalid'
        return {'decision': 'REVIEW', 'evidence': None, 'link_ref': None}, context
    context['second_status'] = 'judged'
    return result, context
