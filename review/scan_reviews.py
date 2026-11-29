"""Read complete REVIEW pages and exact sources before producing candidates."""
from prepare_handoff import prepare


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
        if row.get('status') != 'REVIEW' or row.get('action_key') != 'todo' or row.get('last_error') != 'pi_business_review':
            continue
        try:
            response = adapter.query({'view': 'message', 'conversation_id': row['conversation_id'], 'message_id': row['message_id'], 'limit': 2})
            if (not isinstance(response, dict) or response.get('view') != 'message'
                    or response.get('matched_count') != 1 or response.get('returned_count') != 1
                    or response.get('has_more') is not False or len(response.get('rows', [])) != 1):
                raise ValueError('source_missing_or_ambiguous')
            candidates.append(prepare(row, response['rows'][0], after=after))
        except (ValueError, KeyError, TypeError) as error:
            errors.append({'action_id': row.get('id'), 'error': str(error)})
    return candidates, errors
