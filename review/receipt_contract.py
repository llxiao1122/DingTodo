"""Shared snapshot and SQL receipt contract."""
import json


def expected_from_snapshot(snapshot_json):
    snapshot = json.loads(snapshot_json)
    return dict(snapshot['action'], source_sha256=snapshot['source_sha256'])


def record_with_connection(connection_factory, record, evidence, expected):
    conn = connection_factory()
    try:
        record(conn, evidence, expected)
    finally:
        conn.close()
