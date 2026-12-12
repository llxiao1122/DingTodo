"""Once-only Telegram delivery of execution outcomes; uncertain sends are not replayed."""
import json
import urllib.error
import urllib.request


ERROR_TEXT = {
    'deadline_expired': '原期限已过，尚未建单；需人工处理期限。回复补充不会自动建单。',
    'deadline_action_unbound': '暂无法确认期限是否对应这个动作，尚未建单；需人工处理。回复补充不会自动建单。',
    'attachment_requires_context': '已收到建单决定，但原消息只有附件，缺少可核验的任务内容；尚未建单，需人工处理。回复补充不会自动建单。',
    'deadline_expired_or_ambiguous': '原期限已过或无法确定，尚未建单；需人工处理。回复补充不会自动建单。',
    'deadline_time_not_explicit': '原文没有明确截止时刻，尚未建单；需人工处理。回复补充不会自动建单。',
    'deadline_role_unclear': '原文时间是否为该事项的截止时间不明确，尚未建单；需人工处理。回复补充不会自动建单。',
    'possible_deadline_not_bound': '原文含时间信息但无法确认是否为截止时间，尚未建单；需人工处理。回复补充不会自动建单。',
    'create_extraction_incomplete': '原消息不足以提取完整任务；需要结合附件或上下文，尚未建单。',
    'create_extraction_failed': '任务内容提取失败，尚未确认建单；需要检查模型执行。',
    'source_changed': '来源已变化，已暂停执行，需重新核对。',
    'action_changed': '事项状态已变化，已暂停执行，需重新核对。',
}


def collect_outcomes(db, creates, ignores, replay=None):
    items = []
    for outcome in creates.get('outcomes', []):
        result = outcome.get('result') or {}
        if result.get('status') == 'EXTERNAL_CREATED' and result.get('task_id') and not result.get('reconciliation_required'):
            items.append((outcome['action_id'], 'created', '待办已创建并核验，任务 ID：' + str(result['task_id'])))
        elif result.get('status') == 'ATTACHMENT_IGNORED':
            items.append((outcome['action_id'], 'attachment_requires_context', ERROR_TEXT['attachment_requires_context']))
        elif result.get('reconciliation_required') or result.get('status') == 'CLAIMED':
            items.append((outcome['action_id'], 'reconciliation', '创建结果尚未核验，已停止重复提交，需要对账。'))
        else:
            items.append((outcome['action_id'], 'create_not_completed', '尚未确认待办创建，需检查执行记录。'))
    for error in creates.get('errors', []):
        code = error.get('error', '')
        items.append((error['action_id'], code if code in ERROR_TEXT else 'execution_error',
                      ERROR_TEXT.get(code, '执行遇到技术问题，尚未确认建单，需要检查。')))
    for outcome in ignores.get('outcomes', []):
        if outcome.get('status') in ('applied', 'already_applied'):
            items.append((outcome['action_id'], 'ignored', '已按您的决定标记为不建单。'))
    for error in ignores.get('errors', []):
        items.append((error['action_id'], 'ignore_execution_error', '不建单决定的执行状态异常，需要核对；未更改您的决定。'))
    results = []
    for error in (replay or {}).get('failed', []):
        if error.get('reason') not in ('action_changed', 'source_changed', 'action_not_unlinked_review', 'decision_already_final'):
            continue
        action_id, update_id = error['action_id'], error['update_id']
        row = db.execute('SELECT 1 FROM decision_history WHERE action_id=? AND update_id=? AND action_id NOT IN (SELECT action_id FROM test_only_handoff)', (action_id, update_id)).fetchone()
        if row:
            db.execute("INSERT OR IGNORE INTO outcome_notification(action_id,update_id,outcome,state) VALUES(?,?,'receipt_stale','pending')", (action_id, update_id))
            results.append((action_id, update_id, 'receipt_stale', '您的回复已收到，但原事项或决定已变化，尚未按该回复执行；请人工核对，不会擅自套用到新版本。'))
    for action_id, code, message in items:
        row = db.execute('SELECT decision_update_id FROM handoff WHERE action_id=? AND decision_update_id IS NOT NULL AND action_id NOT IN (SELECT action_id FROM test_only_handoff)', (action_id,)).fetchone()
        if row:
            update_id = row['decision_update_id']
            db.execute("INSERT OR IGNORE INTO outcome_notification(action_id,update_id,outcome,state) VALUES(?,?,?,'pending')", (action_id, update_id, code))
            results.append((action_id, update_id, code, message))
    return results


def pending_paused_outcomes(db):
    rows = db.execute("SELECT n.action_id,n.update_id,n.outcome FROM outcome_notification n "
                      "JOIN create_pause p ON p.action_id=n.action_id AND p.reason=n.outcome "
                      "WHERE n.state='pending' AND n.action_id NOT IN (SELECT action_id FROM test_only_handoff)").fetchall()
    return [(row['action_id'], row['update_id'], row['outcome'],
             ERROR_TEXT.get(row['outcome'], '尚未建单，需人工处理；回复补充不会自动建单。')) for row in rows]


def send_outcomes(db, items, token, chat_id, transport=urllib.request.urlopen):
    if not token or type(chat_id) is not int or chat_id <= 0:
        raise ValueError('invalid_delivery_parameters')
    delivered = []
    for action_id, update_id, code, message in items:
        if db.execute("UPDATE outcome_notification SET state='sending' WHERE action_id=? AND update_id=? AND outcome=? AND state='pending'", (action_id, update_id, code)).rowcount != 1:
            continue
        payload = json.dumps({'chat_id': chat_id, 'text': f'复核 #{action_id}：{message}'}, ensure_ascii=False).encode()
        request = urllib.request.Request('https://api.telegram.org/bot' + token + '/sendMessage', data=payload,
                                         headers={'Content-Type': 'application/json'}, method='POST')
        state = 'unknown'
        try:
            with transport(request, timeout=15) as response:
                body = json.loads(response.read(65537))
            result = body.get('result') if isinstance(body, dict) and body.get('ok') is True else None
            if isinstance(result, dict) and type(result.get('message_id')) is int and isinstance(result.get('chat'), dict) and result['chat'].get('id') == chat_id:
                state = 'sent'
        except (OSError, ValueError, TypeError, urllib.error.URLError):
            pass
        db.execute('UPDATE outcome_notification SET state=? WHERE action_id=? AND update_id=? AND outcome=? AND state=\'sending\'', (state, action_id, update_id, code))
        delivered.append({'action_id': action_id, 'outcome': code, 'state': state})
    return delivered
