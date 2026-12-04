"""Bounded, source-linked historical examples; never current authorization."""
import os
import re
import sqlite3
from datetime import datetime, timezone

from pymysql import MySQLError


def _tokens(text):
    text = re.sub(r'\s+', '', text.lower())[:600]
    return {text[i:i+2] for i in range(len(text)-1) if any('\u4e00' <= c <= '\u9fff' for c in text[i:i+2])}


def recent_cases(event, source_view, connection_factory=None):
    conversation_id, message_id = event.get('conversation_id'), event.get('message_id')
    current_text = source_view(event)
    stamp = event.get('create_time')
    if not conversation_id or not message_id or not current_text or not stamp:
        return []
    state = os.environ.get('REVIEW_STATE_DB', '/var/lib/dingtodo/telegram-review/state.sqlite3')
    try:
        moment = datetime.fromisoformat(stamp)
        if moment.tzinfo is None:
            from zoneinfo import ZoneInfo
            moment = moment.replace(tzinfo=ZoneInfo('Asia/Shanghai'))
        event_utc = moment.astimezone(timezone.utc).replace(tzinfo=None)
        local = sqlite3.connect('file:' + state + '?mode=ro', uri=True, timeout=3)
        try:
            test_ids = {row[0] for row in local.execute('SELECT action_id FROM test_only_handoff')}
        finally:
            local.close()
        if connection_factory is None:
            from polardb_work_writer.db import connect_writer
            connection_factory = connect_writer
        conn = connection_factory()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT a.id,a.conversation_id,a.message_id,m.text,d.decision,d.note,'user_decision' AS kind "
                            "FROM message_action_telegram_decision d JOIN message_action a ON a.id=d.action_id "
                            "JOIN message_inbox m ON m.conversation_id=a.conversation_id AND m.message_id=a.message_id "
                            "WHERE d.decision IN ('create','ignore') AND d.recorded_at<%s "
                            "ORDER BY d.recorded_at DESC LIMIT 200", (event_utc,))
                rows = list(cur.fetchall())
                owner_id = os.environ.get('DINGTODO_PI_RECEIPT_OWNER_ID')
                if owner_id:
                    cur.execute("SELECT DISTINCT a.id,a.conversation_id,a.message_id,m.text,'completed' AS decision,'' AS note, "
                                "'user_completion_event' AS kind FROM message_action a JOIN message_inbox m "
                                "ON m.conversation_id=a.conversation_id AND m.message_id=a.message_id JOIN work_task_event e "
                                "ON e.task_id=a.external_task_id WHERE a.status IN ('SUCCESS','EXTERNAL_CREATED') "
                                "AND e.event_type='task.self.done' AND e.actor_id=%s AND e.observed_at<%s "
                                "ORDER BY a.id DESC LIMIT 200", (owner_id,event_utc))
                    rows.extend(cur.fetchall())
        finally:
            conn.close()
        tokens = _tokens(current_text)
        candidates = []
        for row in rows:
            if row['id'] in test_ids or (row['conversation_id'] == conversation_id and row['message_id'] == message_id):
                continue
            text = source_view({'text':row['text'],'context_status':'complete'})
            if not text:
                continue
            other = _tokens(text)
            common = len(tokens & other)
            if common < 2:
                continue
            score = common / max(1, min(len(tokens),len(other)))
            if score < 0.12:
                continue
            candidates.append((score,row['id'],{'action_id':row['id'],'source':text[:600],
                               'signal':row['kind'],'decision':row['decision'],
                               'user_reply':str(row.get('note') or '')[:200]}))
        candidates.sort(key=lambda x:(x[0],x[1]),reverse=True)
        selected = []
        for signal in ('ignore', 'create', 'completed'):
            item = next((item for item in candidates if item[2]['decision'] == signal), None)
            if item is not None:
                selected.append(item)
        for item in candidates:
            if item not in selected and len(selected) < 5:
                selected.append(item)
        selected.sort(key=lambda x:(x[0],x[1]),reverse=True)
        return [item[2] for item in selected]
    except (OSError, sqlite3.Error, MySQLError, ValueError, KeyError, TypeError):
        return []
