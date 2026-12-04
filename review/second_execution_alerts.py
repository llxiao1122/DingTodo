"""Once-only warning for second-review execution results requiring reconciliation."""
import json
import urllib.error
import urllib.request


SCHEMA = '''
CREATE TABLE IF NOT EXISTS second_execution_alert (
 action_id INTEGER PRIMARY KEY,
 state TEXT NOT NULL CHECK(state IN ('pending','sending','sent','unknown'))
);
CREATE TABLE IF NOT EXISTS stale_handoff_alert (
 action_id INTEGER NOT NULL, source_hash TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending','sending','sent','unknown')),
 PRIMARY KEY(action_id,source_hash)
);
'''


def install(db):
    db.executescript(SCHEMA)


def send_pending(db, token, chat_id, transport=urllib.request.urlopen):
    if not token or type(chat_id) is not int or chat_id <= 0:
        raise ValueError('invalid_delivery_parameters')
    db.execute("INSERT OR IGNORE INTO second_execution_alert(action_id,state) SELECT action_id,'pending' FROM second_execution WHERE state IN ('unknown','executing') AND action_id NOT IN (SELECT action_id FROM test_only_handoff)")
    rows = db.execute("SELECT a.action_id FROM second_execution_alert a JOIN second_execution e ON e.action_id=a.action_id WHERE a.state='pending' AND e.state IN ('unknown','executing')").fetchall()
    results = []
    for row in rows:
        action_id = row['action_id']
        if db.execute("UPDATE second_execution_alert SET state='sending' WHERE action_id=? AND state='pending'", (action_id,)).rowcount != 1:
            continue
        body = json.dumps({'chat_id': chat_id, 'text': f'复核 #{action_id}：二次判断的执行结果尚未核验，已停止自动重试，需要人工对账。'}, ensure_ascii=False).encode()
        request = urllib.request.Request('https://api.telegram.org/bot' + token + '/sendMessage', data=body,
                                         headers={'Content-Type': 'application/json'}, method='POST')
        state = 'unknown'
        try:
            with transport(request, timeout=15) as response:
                data = json.loads(response.read(65537))
            result = data.get('result') if isinstance(data, dict) and data.get('ok') is True else None
            if isinstance(result, dict) and type(result.get('message_id')) is int and isinstance(result.get('chat'), dict) and result['chat'].get('id') == chat_id:
                state = 'sent'
        except (OSError, ValueError, TypeError, urllib.error.URLError):
            pass
        db.execute("UPDATE second_execution_alert SET state=? WHERE action_id=? AND state='sending'", (state, action_id))
        results.append({'action_id': action_id, 'state': state})
    return results


def send_stale(db, errors, token, chat_id, transport=urllib.request.urlopen):
    if not token or type(chat_id) is not int or chat_id <= 0:
        raise ValueError('invalid_delivery_parameters')
    for error in errors:
        if error.get('error') != 'stale_handoff_delivery_requires_review':
            continue
        row = db.execute('SELECT source_hash FROM handoff WHERE action_id=? AND action_id NOT IN (SELECT action_id FROM test_only_handoff)', (error['action_id'],)).fetchone()
        if row:
            db.execute("INSERT OR IGNORE INTO stale_handoff_alert VALUES(?,?,'pending')", (error['action_id'], row['source_hash']))
    rows = db.execute("SELECT a.action_id,a.source_hash FROM stale_handoff_alert a JOIN handoff h ON h.action_id=a.action_id AND h.source_hash=a.source_hash WHERE a.state='pending'").fetchall()
    results = []
    for row in rows:
        action_id, source_hash = row['action_id'], row['source_hash']
        if db.execute("UPDATE stale_handoff_alert SET state='sending' WHERE action_id=? AND source_hash=? AND state='pending'", (action_id, source_hash)).rowcount != 1:
            continue
        body = json.dumps({'chat_id': chat_id, 'text': f'复核 #{action_id}：原事项已发生变化，旧卡片不能安全用于新版本；请暂勿回复旧卡，需人工核对。'}, ensure_ascii=False).encode()
        request = urllib.request.Request('https://api.telegram.org/bot' + token + '/sendMessage', data=body,
                                         headers={'Content-Type': 'application/json'}, method='POST')
        state = 'unknown'
        try:
            with transport(request, timeout=15) as response:
                data = json.loads(response.read(65537))
            result = data.get('result') if isinstance(data, dict) and data.get('ok') is True else None
            if isinstance(result, dict) and type(result.get('message_id')) is int and isinstance(result.get('chat'), dict) and result['chat'].get('id') == chat_id:
                state = 'sent'
        except (OSError, ValueError, TypeError, urllib.error.URLError):
            pass
        db.execute("UPDATE stale_handoff_alert SET state=? WHERE action_id=? AND source_hash=? AND state='sending'", (state, action_id, source_hash))
        results.append({'action_id': action_id, 'state': state})
    return results
