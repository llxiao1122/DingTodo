"""Strictly parse original Telegram private replies; never trust model-generated text."""
import re


PATTERN = re.compile(r'^REVIEW\s+(\d+)\s+(建单|不建单|暂不处理)(?:\s+([^\n]{1,500}))?\s*$')
DECISIONS = {'建单': 'create', '同意': 'create', '创建待办': 'create', '同意建单': 'create',
             '不建单': 'ignore', '忽略': 'ignore', '暂不处理': 'defer', '稍后处理': 'defer'}


def literal_decision(text):
    if not isinstance(text, str):
        return None
    if text in DECISIONS:
        return DECISIONS[text]
    if re.fullmatch(r'(?:这个事情)?(?:请)?(?:帮我)?(?:建|创建)(?:一个|一条)?待办(?:吧)?[。！]?', text):
        return 'create'
    return None


def parse_update(update, allowed_user):
    if not isinstance(update, dict) or type(update.get('update_id')) is not int:
        return None
    message = update.get('message')
    if not isinstance(message, dict) or any(key in message for key in ('forward_origin', 'forward_date', 'via_bot', 'edit_date')):
        return None
    sender, chat, replied = message.get('from'), message.get('chat'), message.get('reply_to_message')
    if not isinstance(sender, dict) or not isinstance(chat, dict) or not isinstance(replied, dict):
        return None
    if (type(allowed_user) is not int or allowed_user <= 0 or type(sender.get('id')) is not int
            or type(chat.get('id')) is not int or sender.get('id') != allowed_user or sender.get('is_bot') is not False
            or chat.get('id') != allowed_user or chat.get('type') != 'private'
            or type(replied.get('message_id')) is not int or type(message.get('message_id')) is not int):
        return None
    text = message.get('text')
    match = PATTERN.fullmatch(text) if isinstance(text, str) else None
    if match:
        action_id = int(match.group(1))
        if match.group(3):
            decision, detail = 'unclassified', text.strip()
        else:
            decision, detail = DECISIONS[match.group(2)], ''
    elif isinstance(text, str) and text.strip() in DECISIONS:
        action_id, decision, detail = None, DECISIONS[text.strip()], text.strip()
    elif isinstance(text, str) and 0 < len(text.strip()) <= 500:
        action_id, decision, detail = None, 'unclassified', text.strip()
    else:
        return None
    return {'action_id': action_id, 'actor': allowed_user,
            'update_id': update['update_id'], 'message_id': replied['message_id'],
            'decision': decision, 'text': detail}
