"""REVIEW notification delivery with conservative uncertain-result handling."""
import json
import urllib.error
import urllib.request


def send_review(db, action_id, token, chat_id, text, transport=urllib.request.urlopen, expected_hash=None):
    from review_store import begin_delivery, finish_delivery
    if not token or not isinstance(chat_id, int) or not isinstance(text, str) or not text:
        raise ValueError('invalid_delivery_parameters')
    if not begin_delivery(db, action_id, expected_hash):
        return 'not_claimed'
    payload = json.dumps({'chat_id': chat_id, 'text': text}).encode('utf-8')
    request = urllib.request.Request('https://api.telegram.org/bot' + token + '/sendMessage',
                                     data=payload, headers={'Content-Type': 'application/json'}, method='POST')
    try:
        with transport(request, timeout=15) as response:
            body = json.loads(response.read(65537))
        result = body.get('result') if isinstance(body, dict) and body.get('ok') is True else None
        if (not isinstance(result, dict) or type(result.get('message_id')) is not int
                or not isinstance(result.get('chat'), dict) or result['chat'].get('id') != chat_id):
            db.execute("UPDATE handoff SET delivery_state='unknown' WHERE action_id=? AND delivery_state='sending'", (action_id,))
            return 'unknown'
        if not finish_delivery(db, action_id, result['message_id']):
            return 'unknown'
        return 'sent'
    except (OSError, ValueError, TypeError, urllib.error.URLError):
        db.execute("UPDATE handoff SET delivery_state='unknown' WHERE action_id=? AND delivery_state='sending'", (action_id,))
        return 'unknown'
