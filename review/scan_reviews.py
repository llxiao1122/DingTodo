"""Read complete REVIEW pages and exact sources before producing candidates."""
from datetime import datetime

from prepare_handoff import prepare
from review_source import read_source_row


def read_candidates(adapter, after, max_pages=100):
    rows = []
    token = None
    seen_tokens = set()
    seen_ids = set()
    for _ in range(max_pages):
        request = {'view': 'actions', 'limit': 100, 'action_status': 'REVIEW'}
        if token:
            request['page_token'] = token
        page = adapter.query(request)
        if (not isinstance(page, dict) or page.get('view') != 'actions'
                or not isinstance(page.get('rows'), list) or type(page.get('has_more')) is not bool
                or page.get('returned_count') != len(page['rows'])):
            raise ValueError('incomplete_review_page')
        for action in page['rows']:
            aid = str(action.get('id') or '')
            if not aid or aid in seen_ids:
                raise ValueError('duplicate_action_in_scan')
            seen_ids.add(aid)
            rows.append(action)
        if not page['has_more']:
            if page.get('next_page_token') is not None:
                raise ValueError('unexpected_cursor')
            break
        token = page.get('next_page_token')
        if not isinstance(token, str) or not token or token in seen_tokens:
            raise ValueError('invalid_cursor')
        seen_tokens.add(token)
    else:
        raise ValueError('scan_limit')
    candidates = []
    errors = []
    for row in rows:
        if row.get('status') != 'REVIEW' or row.get('action_key') != 'todo' or row.get('last_error') not in (None, '', 'pi_business_review', 'pi_judge_unavailable', 'pi_execution_fields_unverified'):
            continue
        try:
            created = row.get('created_at')
            if isinstance(created, str):
                created = datetime.fromisoformat(created)
            if isinstance(created, datetime) and created < after:
                continue
            source = read_source_row(adapter, row, unverified='source_missing_or_ambiguous')
            candidates.append(prepare(row, source, after=after))
        except (ValueError, KeyError, TypeError) as error:
            if str(error) == 'outside_new_handoff_window':
                continue
            errors.append({'action_id': row.get('id'), 'error': str(error)})
    return candidates, errors
