"""Read only earlier text from the same group; never download or inspect attachments."""
from datetime import datetime, timedelta
from pymysql import MySQLError


def prior_texts(event, source_view, connection_factory=None):
    group, current_id, stamp = event.get('conversation_id'), event.get('message_id'), event.get('create_time')
    if not group or not current_id or not stamp:
        return []
    try:
        current = datetime.fromisoformat(stamp).replace(tzinfo=None)
        if connection_factory is None:
            from polardb_work_writer.db import connect_writer
            connection_factory = connect_writer
        conn = connection_factory()
        try:
            with conn.cursor() as cur:
                cur.execute('SELECT message_id,message_time,sender_name,text FROM message_inbox WHERE conversation_id=%s AND message_time >= %s AND message_time < %s ORDER BY message_time DESC,id DESC LIMIT 12', (group,current-timedelta(hours=2),current))
                rows = cur.fetchall()
        finally:
            conn.close()
        results = []
        for row in rows:
            if row['message_id'] == current_id:
                continue
            text = source_view({'text':row['text'],'context_status':'complete'})
            if text:
                results.append({'message_id':row['message_id'],'time':str(row['message_time']),
                                'sender':str(row.get('sender_name') or '')[:80],'text':text[:600]})
            if len(results) == 5:
                break
        return results
    except (MySQLError, OSError, ValueError, TypeError, KeyError):
        return []
