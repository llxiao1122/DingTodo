"""One conservative handoff pass; callers supply adapters and transport."""
from scan_reviews import read_candidates
from review_store import refresh_unanswered, stage
from delivery import send_review


def run_cycle(db, adapter, after, token, chat_id, transport=None, second_review=None):
    candidates, errors = read_candidates(adapter, after)
    outcomes = []
    for candidate in candidates:
        aid = candidate['action_id']
        if db.execute('SELECT 1 FROM test_only_handoff WHERE action_id=?', (aid,)).fetchone():
            continue
        try:
            refresh_unanswered(db, aid, candidate)
            if second_review is not None:
                routed = second_review(candidate)
                if routed['route'] == 'COMPLETE':
                    outcomes.append({'action_id': aid, 'status': 'second_review_complete'})
                    continue
                if routed['route'] == 'BLOCKED':
                    errors.append({'action_id': aid, 'error': routed.get('reason', 'second_review_blocked')})
                    continue
                if routed['route'] not in ('HANDOFF', 'EXISTING_HANDOFF'):
                    raise ValueError('invalid_second_route')
            digest = stage(db, aid, candidate)
            kwargs = {} if transport is None else {'transport': transport}
            status = send_review(db, aid, token, chat_id, candidate['text'], expected_hash=digest, **kwargs)
            outcomes.append({'action_id': aid, 'status': status})
        except Exception as error:
            code = str(error) if isinstance(error, ValueError) else 'handoff_processing_failed'
            errors.append({'action_id': aid, 'error': code, 'error_type': type(error).__name__})
    return {'outcomes': outcomes, 'errors': errors}
