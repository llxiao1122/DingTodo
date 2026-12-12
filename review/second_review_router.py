"""Durable second-review routing, without providing any production executor.

External execution is delegated to a source/version-checked, atomic, readback-
verifying adapter. Once entered, an unknown write outcome is never retried.
"""
import json

from correction_capture import save_handoff_reason, save_second_evidence


SCHEMA = '''
CREATE TABLE IF NOT EXISTS second_execution (
 action_id INTEGER PRIMARY KEY, state TEXT NOT NULL CHECK(state IN ('executing','complete','unknown','refused')),
 result_json TEXT
);
'''


class SafeRefusal(Exception):
    """Executor established that no write or claim was attempted."""


def install(db):
    db.executescript(SCHEMA)


def route(db, candidate, judge, validate, execute):
    if candidate.get('manual_execution_review'):
        return {'route': 'HANDOFF', 'reason': 'execution_fields_unverified'}
    action_id = candidate['action_id']
    action = candidate['action']
    existing = db.execute('SELECT verdict_json,context_json FROM second_review_evidence WHERE action_id=? AND source_sha256=? AND source_version=?',
                          (action_id, candidate['source_sha256'], action['updated_at'])).fetchone()
    if existing:
        verdict = json.loads(existing['verdict_json'])
    else:
        if db.execute('SELECT 1 FROM handoff WHERE action_id=?', (action_id,)).fetchone():
            return {'route': 'EXISTING_HANDOFF'}
        verdict, context = judge(candidate)
        save_second_evidence(db, candidate, verdict, context)
    if verdict['decision'] == 'REVIEW':
        save_handoff_reason(db, candidate, 'review')
        return {'route': 'HANDOFF', 'verdict': verdict}
    try:
        accepted = validate(candidate, verdict) is True
    except Exception:
        accepted = False
    if not accepted:
        save_handoff_reason(db, candidate, 'evidence_unverified')
        return {'route': 'HANDOFF', 'verdict': verdict, 'reason': 'evidence_unverified'}
    if execute is None:
        return {'route': 'BLOCKED', 'reason': 'executor_unconfigured'}
    db.execute('BEGIN IMMEDIATE')
    try:
        row = db.execute('SELECT state,result_json FROM second_execution WHERE action_id=?', (action_id,)).fetchone()
        if row:
            db.commit()
            if row['state'] == 'complete':
                return {'route': 'COMPLETE', 'result': json.loads(row['result_json'])}
            if row['state'] == 'refused':
                save_handoff_reason(db, candidate, 'evidence_unverified')
                return {'route': 'HANDOFF', 'reason': 'safe_refusal'}
            return {'route': 'BLOCKED', 'reason': 'execution_unknown'}
        if db.execute('SELECT 1 FROM handoff WHERE action_id=?', (action_id,)).fetchone():
            db.commit()
            return {'route': 'EXISTING_HANDOFF'}
        db.execute("INSERT INTO second_execution(action_id,state) VALUES(?,'executing')", (action_id,))
        db.commit()
    except BaseException:
        db.rollback()
        raise
    try:
        result = execute(candidate, verdict)
        if (not isinstance(result, dict) or result.get('verified') is not True
                or (verdict['decision'] == 'CREATE' and not result.get('task_id'))):
            raise ValueError('execution_unverified')
        data = json.dumps(result, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)
    except SafeRefusal:
        db.execute("UPDATE second_execution SET state='refused' WHERE action_id=? AND state='executing'", (action_id,))
        save_handoff_reason(db, candidate, 'evidence_unverified')
        return {'route': 'HANDOFF', 'reason': 'safe_refusal'}
    except Exception:
        db.execute("UPDATE second_execution SET state='unknown' WHERE action_id=? AND state='executing'", (action_id,))
        return {'route': 'BLOCKED', 'reason': 'execution_unknown'}
    db.execute("UPDATE second_execution SET state='complete',result_json=? WHERE action_id=? AND state='executing'", (data, action_id))
    return {'route': 'COMPLETE', 'result': result}
