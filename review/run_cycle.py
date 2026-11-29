"""Single pass of the private handoff/replay worker; systemd schedules it."""
import fcntl
import json
import os
import sys
from datetime import datetime
from pathlib import Path

from apply_creates import apply_recorded_creates
from apply_decisions import apply_recorded_ignores
from handoff_cycle import run_cycle
from reconcile_receipts import reconcile
from review_store import connect


def main():
    from polardb_work_adapter.query import WorkQueryAdapter
    from polardb_work_writer.db import connect_writer
    state = Path(os.environ['REVIEW_STATE_DB'])
    if not state.is_absolute() or state.is_symlink() or not state.parent.is_dir():
        raise ValueError('invalid_state_path')
    cutoff = datetime.fromisoformat(os.environ['REVIEW_CUTOVER_LOCAL'])
    if cutoff.tzinfo is not None:
        raise ValueError('cutover_must_use_local_naive_datetime')
    actor = int(os.environ['REVIEW_TELEGRAM_USER_ID'])
    if actor <= 0:
        raise ValueError('invalid_actor')
    os.umask(0o077)
    lock_fd = os.open(str(state) + '.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        db = connect(str(state))
        try:
            replay = reconcile(db, connect_writer)
            applied = apply_recorded_ignores(db, connect_writer)
            adapter = WorkQueryAdapter()
            creates = apply_recorded_creates(db, adapter, connect_writer)
            result = run_cycle(db, adapter, cutoff, os.environ['TELEGRAM_BOT_TOKEN'], actor)
            print(json.dumps({'replay': replay, 'applied': applied, 'creates': creates, 'handoff': result}, ensure_ascii=False, default=str))
            return 1 if replay['failed'] or applied['errors'] or creates['errors'] or result['errors'] else 0
        finally:
            db.close()
    finally:
        os.close(lock_fd)


if __name__ == '__main__':
    try:
        sys.exit(main())
    except Exception as error:
        print(json.dumps({'error_type': type(error).__name__}), file=sys.stderr)
        sys.exit(1)
