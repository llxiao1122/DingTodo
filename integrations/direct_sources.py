"""Read-only runtime source for direct_readonly; no connection is made on import."""
import hashlib
import json
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
VENDOR = ROOT / 'vendor'


def _dependencies():
    # Python -I omits the working directory and PYTHONPATH.
    for path in (VENDOR, ROOT):
        if str(path) not in sys.path:
            sys.path.insert(0, str(path))
    from integrations.runtime.dws import DingTalkReader, DwsClient, is_complete_ledger
    from integrations.runtime.groups import load_configured_group_ids
    from integrations.runtime.query import WorkQueryAdapter
    return WorkQueryAdapter(), load_configured_group_ids, DwsClient(), DingTalkReader(), is_complete_ledger


def _identity(client):
    user = client.get_self()
    if not isinstance(user, dict) or any(not isinstance(user.get(k), str) or not user[k].strip() for k in ('name', 'user_id')):
        raise ValueError('identity unavailable')
    if user['name'] != '示例用户':
        raise ValueError('unexpected identity')
    return user


def _scope(deps):
    query, groups, client, _, _ = deps
    user = _identity(client)
    ids = sorted(groups(query))
    return user, ids


def scope():
    user, ids = _scope(_dependencies())
    data = json.dumps([user['user_id'], user['name'], ids], ensure_ascii=False, separators=(',', ':'))
    return hashlib.sha256(data.encode()).hexdigest()


def collect(start_ms, end_ms):
    if type(start_ms) is not int or type(end_ms) is not int or start_ms < 0 or start_ms >= end_ms:
        raise ValueError('invalid window')
    deps = _dependencies()
    query, _, _, reader, complete = deps
    user, groups = _scope(deps)
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    start_time = epoch + timedelta(milliseconds=start_ms)
    end_time = epoch + timedelta(milliseconds=end_ms)
    start = start_time.isoformat()
    end = end_time.isoformat()
    sources = {}
    for group in groups:
        page = reader._read_history(['chat', '+chat-messages', '--group', group, '--start', start,
                                     '--end', end, '--order', 'asc', '--page-all', '--page-limit', '50',
                                     '--no-reactions', '--format', 'json'])
        if not isinstance(page, dict) or not complete(page) or page.get('error') or page.get('nextPageToken'):
            raise ValueError('history incomplete')
        rows = page.get('messages')
        if not isinstance(rows, list):
            raise ValueError('invalid messages')
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError('invalid message')
            mid = row.get('messageId') or row.get('message_id')
            cid = row.get('conversationId') or row.get('conversation_id')
            timestamp = row.get('createTime') or row.get('create_time')
            if not isinstance(mid, str) or not mid.strip() or cid != group or not isinstance(timestamp, str):
                raise ValueError('invalid message identity')
            moment = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
            if moment.tzinfo is None:
                if not re.fullmatch(r'\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?', timestamp):
                    raise ValueError('invalid naive message timestamp')
                moment = moment.replace(tzinfo=timezone(timedelta(hours=8)))
            if not start_time <= moment < end_time:
                continue
            text = row.get('text')
            if isinstance(text, dict):
                text = text.get('content') or text.get('text')
            kind = row.get('msgType') or row.get('msg_type')
            if kind in ('text', 'TEXT', 1, '1') and not text:
                text = row.get('content')
                if isinstance(text, dict):
                    text = text.get('content') or text.get('text')
            if isinstance(kind, bool) or kind not in (None, '', 'text', 'TEXT', 1, '1') or not isinstance(text, str) or not text.strip():
                text = '消息内容类型未支持，需核实；附件内容未读取。'
            elif row.get('resourceRefs') or row.get('resource_refs'):
                text += '\n附件内容未读取，需核实；不得推测附件内容。'
            sender = (row.get('senderId') or row.get('sender_id')
                      or row.get('senderOpenDingTalkId') or row.get('sender_open_dingtalk_id'))
            origin = '本人发出' if isinstance(sender, str) and sender == user['user_id'] else '发送者身份未知'
            for identifier in (user['user_id'], mid, *groups, sender):
                if isinstance(identifier, str) and identifier:
                    text = text.replace(identifier, '[标识]')
            local_time = moment.astimezone(timezone(timedelta(hours=8))).strftime('%Y-%m-%d %H:%M:%S %z')
            text = f'消息时间（北京时间）：{local_time}；{origin}\n{text}'
            key = json.dumps([group, mid], ensure_ascii=False, separators=(',', ':'))
            if key in sources and sources[key] != text:
                raise ValueError('message identity conflict')
            sources[key] = text
    # Query only a short exact source fragment; do not enumerate or export the todo database.
    items = {}
    for source_text in sorted(set(sources.values())):
        text = source_text.split('\n', 1)[1]
        if not 4 <= len(text) <= 80 or '\n' in text or '需核实' in text:
            continue
        result = query.query({'view': 'open_todos', 'query': text, 'limit': 10})
        if not isinstance(result, dict) or result.get('has_more') is not False or not isinstance(result.get('rows'), list):
            raise ValueError('todo lookup incomplete')
        for row in result['rows']:
            if not isinstance(row, dict) or not isinstance(row.get('title'), str) or not row['title'].strip() or row.get('id') is None:
                raise ValueError('invalid todo')
            title = row['title']
            due = row.get('due_date')
            if due is not None and (not isinstance(due, str) or not due.strip()):
                raise ValueError('invalid todo due')
            item = {'action': title, 'done_when': '完成标准未核实', 'due': due}
            key = str(row['id'])
            if key in items and items[key] != item:
                raise ValueError('todo identity conflict')
            items[key] = item
            if len(items) > 10:
                raise ValueError('too many matching todos')
    if _scope(deps) != (user, groups):
        raise ValueError('scope changed')
    return {'me': user['name'], 'items': items, 'sources': sources}
