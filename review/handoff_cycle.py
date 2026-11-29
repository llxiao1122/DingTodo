"""One conservative handoff pass; callers supply adapters and transport."""
from scan_reviews import read_candidates
from review_store import stage
from delivery import send_review


def run_cycle(db, adapter, after, token, chat_id, transport=None):
    candidates, errors = read_candidates(adapter, after)
    outcomes = []
    for candidate in candidates:
        aid = candidate['action_id']
        try:
            stage(db, aid, candidate)
            kwargs = {} if transport is None else {'transport': transport}
            status = send_review(db, aid, token, chat_id, candidate['text'], **kwargs)
            outcomes.append({'action_id': aid, 'status': status})
        except (ValueError, OSError) as error:
            errors.append({'action_id': aid, 'error': str(error)})
    return {'outcomes': outcomes, 'errors': errors}
