"""Apply only SQL-backed decisions, conservatively leaving create for its verified path."""
import json
from apply_ignore import apply_ignore
from processing_progress import cached, install, mark_failed, mark_verified, notification_terminal


def apply_recorded_ignores(db, connection_factory):
    rows = db.execute("SELECT action_id,snapshot,decision_update_id FROM handoff WHERE decision='ignore' AND action_id NOT IN (SELECT action_id FROM test_only_handoff) ORDER BY action_id").fetchall()
    results = []
    errors = []
    skipped = 0
    install(db)
    for row in rows:
        try:
            prior = cached(db, 'ignore', row)
            if prior is not None and notification_terminal(db, 'ignore', row):
                if prior.get('status') not in ('applied', 'already_applied'):
                    raise ValueError('invalid_ignore_progress')
                skipped += 1
                continue
            snapshot = json.loads(row['snapshot'])
            expected = dict(snapshot['action'], source_sha256=snapshot['source_sha256'])
            conn = connection_factory()
            try:
                applied = apply_ignore(conn, row['decision_update_id'], expected)
            finally:
                conn.close()
            outcome = {'status': 'applied' if applied else 'already_applied'}
            mark_verified(db, 'ignore', row, outcome)
            results.append({'action_id': row['action_id'], **outcome})
        except Exception as error:
            mark_failed(db, 'ignore', row)
            errors.append({'action_id': row['action_id'], 'error_type': type(error).__name__})
    result = {'outcomes': results, 'errors': errors}
    if skipped:
        result['skipped_verified'] = skipped
    return result
