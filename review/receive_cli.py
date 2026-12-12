"""Controlled stdin-only bridge for the Telegram update handler."""
import json
import os
import sys
from pathlib import Path
from telegram_decision import parse_update


def main():
    raw = sys.stdin.buffer.read(1024 * 1024 + 1)
    if len(raw) > 1024 * 1024:
        raise ValueError('update_too_large')
    update = json.loads(raw)
    allowed = int(os.environ['REVIEW_TELEGRAM_USER_ID'])
    if parse_update(update, allowed) is None:
        print('not_review_reply')
        return
    from receive import receive
    from review_store import connect
    from polardb_work_writer.db import connect_writer
    db_path = Path(os.environ['REVIEW_STATE_DB'])
    if not db_path.is_absolute() or db_path.is_symlink():
        raise ValueError('invalid_state_path')
    db = connect(str(db_path))
    try:
        print(receive(db, connect_writer, update, allowed))
    finally:
        db.close()


if __name__ == '__main__':
    try:
        main()
    except ValueError as error:
        if str(error) in {'unknown_handoff', 'ambiguous_or_unknown_handoff', 'delivery_binding_mismatch', 'update_id_conflict', 'decision_already_recorded', 'source_changed', 'action_changed', 'action_not_unlinked_review', 'decision_already_final'}:
            print('rejected')
            sys.exit(0)
        print('review_receipt_failed', file=sys.stderr)
        sys.exit(1)
    except Exception:
        print('review_receipt_failed', file=sys.stderr)
        sys.exit(1)
