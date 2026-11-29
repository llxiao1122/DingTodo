"""Apply only SQL-backed decisions, conservatively leaving create for its verified path."""
import json
from apply_ignore import apply_ignore


def apply_recorded_ignores(db, connection_factory):
    rows = db.execute("SELECT action_id,snapshot,decision_update_id FROM handoff WHERE decision='ignore' AND action_id NOT IN (SELECT action_id FROM test_only_handoff) ORDER BY action_id").fetchall()
    results = []
    errors = []
    for row in rows:
        snapshot = json.loads(row['snapshot'])
        expected = dict(snapshot['action'], source_sha256=snapshot['source_sha256'])
        try:
            conn = connection_factory()
            try:
                applied = apply_ignore(conn, row['decision_update_id'], expected)
            finally:
                conn.close()
            results.append({'action_id': row['action_id'], 'status': 'applied' if applied else 'already_applied'})
        except Exception as error:
            errors.append({'action_id': row['action_id'], 'error_type': type(error).__name__})
    return {'outcomes': results, 'errors': errors}
