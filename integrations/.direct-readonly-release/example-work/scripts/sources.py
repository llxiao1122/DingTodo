"""Fail-closed, read-only DWS input projection for the replay store."""
import hashlib
import json
import os
import re
import stat
import subprocess
from datetime import datetime, timezone
from pathlib import Path


class SourceError(RuntimeError):
    pass


def redact(text: str, identifiers=()) -> str:
    if not isinstance(text, str):
        raise ValueError('text must be a string')
    for value in sorted(set(identifiers), key=len, reverse=True):
        if value:
            text = text.replace(value, '[ID]')
    text = re.sub(r'-----BEGIN [^-\r\n]*PRIVATE KEY-----[\s\S]*?(?:-----END [^-\r\n]*PRIVATE KEY-----|\Z)', '[凭据]', text)
    text = re.sub(r'(?i)[a-z][a-z0-9+.-]*:(?://)?[^\s<>，。；！？、）】》]+|www\.[^\s<>，。；！？、）】》]+', '[链接]', text)
    text = re.sub(r'(?i)[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}', '[邮箱]', text)
    text = re.sub(r'(?<!\d)(?:\+?86[ -]?)?1[3-9]\d{9}(?!\d)', '[电话]', text)
    text = re.sub(r'(?<![\w-])eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+', '[凭据]', text)
    text = re.sub(r'(?i)(?:bearer\s+\S+|(?:access[_-]?token|refresh[_-]?token|api[_-]?key|app[_-]?secret|password|passwd|token|secret|密码|口令|密钥|令牌|访问令牌|凭证)\s*[:：=为是]\s*["\']?[^\s,，;；"\']+)', '[凭据]', text)
    text = text.replace('示例用户', '本人')
    return text if len(text) <= 2000 else text[:1995] + '[已截断]'


def _alias(kind: str, value: str) -> str:
    return kind + '-' + hashlib.sha256(value.encode()).hexdigest()[:20]


def _clean(obj):
    if not isinstance(obj, dict):
        raise SourceError('invalid response')
    if obj.get('error') not in (None, '') or obj.get('failures') not in (None, [], {}):
        raise SourceError('response failure')
    for key in ('partial', 'truncated', 'hasMore', 'has_more'):
        if key in obj and obj[key] not in (False, None):
            raise SourceError('incomplete response')
    if 'complete' in obj and obj['complete'] is not True:
        raise SourceError('incomplete response')
    if obj.get('failedCount', 0) not in (0, '0'):
        raise SourceError('response failure')
    reason = obj.get('stopReason')
    if reason is not None and (not isinstance(reason, str) or any(word in reason.lower() for word in ('error', 'fail', 'timeout', 'truncat', 'limit', 'deadline'))):
        raise SourceError('incomplete response')
    for key in ('nextPageToken', 'next_page_token', 'nextCursor', 'next_cursor'):
        if obj.get(key) not in (None, ''):
            raise SourceError('incomplete response')


def _run(args):
    try:
        result = subprocess.run(['/usr/local/bin/dws', *args, '--format', 'json'], capture_output=True, text=True, timeout=120, check=True)
        payload = json.loads(result.stdout)
    except (OSError, subprocess.SubprocessError, ValueError):
        raise SourceError('DWS read failed') from None
    if not isinstance(payload, dict):
        raise SourceError('invalid response')
    _clean(payload)
    if 'ok' in payload:
        if payload.get('ok') is not True or payload.get('outcome') != 'success' or 'result' in payload:
            raise SourceError('DWS read failed')
        data = payload.get('data')
    else:
        data = payload.get('result')
        if isinstance(data, dict) and 'data' in data:
            _clean(data)
            data = data['data']
    if isinstance(data, dict):
        _clean(data)
    return data


def _iso(ms):
    try:
        return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(timespec='milliseconds')
    except (ValueError, OverflowError, OSError):
        raise ValueError('invalid window') from None


def _time(value):
    if type(value) is int:
        return value
    if isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
            if dt.tzinfo is not None:
                return int(dt.timestamp() * 1000)
        except (ValueError, OverflowError, OSError):
            pass
    raise SourceError('invalid message time')


class Client:
    def __init__(self, config_path: Path):
        try:
            fd = os.open(config_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, 'r', encoding='utf-8') as f:
                mode = os.fstat(f.fileno()).st_mode
                if not stat.S_ISREG(mode) or stat.S_IMODE(mode) != 0o600:
                    raise ValueError('config must be a regular 0600 file')
                config = json.load(f)
        except (OSError, UnicodeError, json.JSONDecodeError):
            raise ValueError('invalid config') from None
        if not isinstance(config, dict) or set(config) != {'user_id', 'groups'}:
            raise ValueError('invalid config')
        user, groups = config['user_id'], config['groups']
        def valid(value):
            return isinstance(value, str) and bool(value) and value == value.strip() and not value.startswith('-') and all(c.isprintable() for c in value)
        if not valid(user) or not isinstance(groups, list) or not groups or any(not valid(g) for g in groups) or len(set(groups)) != len(groups):
            raise ValueError('invalid config')
        self._user = user
        self._groups = tuple(sorted(groups))
        self.scope = hashlib.sha256(json.dumps([user, self._groups], ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()

    def verify(self):
        rows = _run(['contact', 'user', 'get-self'])
        if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
            raise SourceError('self identity not unique')
        row = rows[0].get('orgEmployeeModel', rows[0])
        if not isinstance(row, dict) or row.get('orgUserName', row.get('name')) != '示例用户' or row.get('userId') != self._user:
            raise SourceError('self identity mismatch')
        return True

    def collect(self, start_ms: int, end_ms: int) -> list[dict]:
        if type(start_ms) is not int or type(end_ms) is not int or start_ms >= end_ms:
            raise ValueError('invalid window')
        start, end = _iso(start_ms), _iso(end_ms)
        self.verify()
        pending, ids = [], set()
        identifiers = {self._user, *self._groups}
        for group in self._groups:
            data = _run(['chat', '+chat-messages', '--group', group, '--start', start, '--end', end, '--order', 'asc', '--page-all', '--page-limit', '50', '--no-reactions'])
            if not isinstance(data, dict) or data.get('complete') is not True or data.get('hasMore') is not False or not isinstance(data.get('messages'), list):
                raise SourceError('message pagination not proven complete')
            for row in data['messages']:
                if not isinstance(row, dict) or (row.get('conversationId') or row.get('conversation_id')) != group:
                    raise SourceError('message scope mismatch')
                mid = row.get('messageId') or row.get('message_id')
                sender = row.get('senderId') or row.get('sender_id') or row.get('senderOpenDingTalkId') or row.get('sender_open_dingtalk_id')
                if not isinstance(mid, str) or not mid.strip() or (group, mid) in ids:
                    raise SourceError('invalid message identity')
                if sender is not None and (not isinstance(sender, str) or not sender.strip()):
                    raise SourceError('invalid sender identity')
                ids.add((group, mid))
                identifiers.add(mid)
                if sender:
                    identifiers.add(sender)
                timestamp = _time(row.get('createTime') or row.get('create_time'))
                kind = row.get('msgType') or row.get('msg_type')
                attachments = row.get('resourceRefs') or row.get('resource_refs') or row.get('attachments')
                text = row.get('text') if not isinstance(kind, bool) and kind in (None, '', 'text', 'TEXT', 1, '1') else None
                if isinstance(text, dict):
                    text = text.get('content') or text.get('text')
                if not text and not isinstance(kind, bool) and kind in ('text', 'TEXT', 1, '1'):
                    text = row.get('content')
                    if isinstance(text, dict):
                        text = text.get('content') or text.get('text')
                if not isinstance(text, str) or not text.strip():
                    text = '[待核实：非文字、空正文或附件]'
                elif attachments:
                    text += '\n附件内容未读取，需核实；不得推测附件内容。'
                if start_ms <= timestamp < end_ms:
                    pending.append((group, mid, sender, timestamp, text))
        return [{'id': _alias('消息', json.dumps([group, mid], ensure_ascii=False)), 'group': _alias('群', group), 'sender': '本人' if sender == self._user else _alias('成员', sender) if sender else '未知', 'time': timestamp, 'text': redact(text, identifiers)} for group, mid, sender, timestamp, text in pending]

    def todos(self, query: str) -> list[dict]:
        if not isinstance(query, str) or not query.strip() or len(query) > 100 or query != query.strip() or any(not c.isprintable() for c in query) or query.startswith('-'):
            raise ValueError('invalid query')
        self.verify()
        data = _run(['todo', '+search', '--query', query])
        if not isinstance(data, dict) or data.get('complete') is not True:
            raise SourceError('todo search incomplete')
        rows = data.get('todos', data.get('tasks'))
        if not isinstance(rows, list) or type(data.get('count')) is not int or data['count'] != len(rows) or ('todos' in data and 'tasks' in data and data['todos'] != data['tasks']):
            raise SourceError('invalid todo result')
        result = []
        for row in rows:
            if not isinstance(row, dict) or not isinstance(row.get('subject'), str) or not row['subject'].strip() or type(row.get('isDone')) is not bool:
                raise SourceError('invalid todo')
            if query.casefold() in row['subject'].casefold():
                result.append({'title': redact(row['subject'], (self._user, *self._groups)), 'status': '已完成' if row['isDone'] else '未完成'})
        return result[:10]
