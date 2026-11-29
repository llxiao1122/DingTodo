"""Replay locally durable receipts into SQL; no external task side effects."""
import json
from sql_decision import record_decision


def reconcile(db, connection_factory):
    rows = db.execute('SELECT h.snapshot,h.telegram_message_id,d.* FROM decision_history d JOIN handoff h ON h.action_id=d.action_id ORDER BY d.update_id').fetchall()
    result = {'recorded': 0, 'failed': []}
    for row in rows:
        snapshot = json.loads(row['snapshot'])
        expected = dict(snapshot['action'], source_sha256=snapshot['source_sha256'])
        evidence = {'action_id': row['action_id'], 'actor': row['actor'], 'message_id': row['telegram_message_id'],
                    'update_id': row['update_id'], 'decision': row['decision'], 'text': row['text']}
        try:
            conn = connection_factory()
            try:
                record_decision(conn, evidence, expected)
            finally:
                conn.close()
            result['recorded'] += 1
        except Exception as exc:
            result['failed'].append({'update_id': row['update_id'], 'error_type': type(exc).__name__})
    return result
