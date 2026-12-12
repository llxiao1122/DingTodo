"""Automated second review must bind the sender again inside the writer lock."""


def review_sender_evidence(event, telegram_update_id):
    if telegram_update_id is not None:
        return {}
    return {'source_sender_name': event.get('sender'), 'source_sender_id': event.get('sender_id')}
