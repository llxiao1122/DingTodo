"""Render untrusted source as inert text, bound to one REVIEW action."""
from pi_task_identity import source_sha256


def render_handoff(action_id, source, reason):
    if type(action_id) is not int or action_id <= 0 or not isinstance(source, dict):
        raise ValueError('invalid_action')
    text = source.get('text')
    if not isinstance(text, str) or not text or len(text) > 8000:
        raise ValueError('source_not_displayable')
    if not isinstance(reason, str) or not reason or len(reason) > 1000:
        raise ValueError('reason_not_displayable')
    def field(key):
        value = source.get(key)
        if not isinstance(value, str) or not value or len(value) > 200 or '\n' in value:
            raise ValueError('source_metadata_invalid')
        return value
    group = field('group_name')
    sender = field('sender_name')
    time = field('message_time')
    digest = source_sha256(text)
    result = (f'待复核 REVIEW {action_id}\n群：{group}\n发件人：{sender}\n时间：{time}\n'
              f'原因：{reason}\n\n原文（仅供判断）：\n{text}\n\n'
              f'请直接回复本条消息：建单（或同意） / 不建单 / 暂不处理；也可回复 REVIEW {action_id} 加选项和说明。')
    if len(result) > 4000:
        raise ValueError('handoff_exceeds_telegram_limit')
    return result, digest
