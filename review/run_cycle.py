"""Single pass of the private handoff/replay worker; systemd schedules it."""
import fcntl
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path

from apply_creates import apply_recorded_creates
from apply_decisions import apply_recorded_ignores
from handoff_cycle import run_cycle
from reconcile_receipts import reconcile
from review_store import connect
from outcome_notifications import collect_outcomes, pending_paused_outcomes, send_outcomes
from correction_capture import capture_available, install as install_correction
from correction_learning import derive as derive_correction_candidates
from second_review_decider import judge_candidate
from second_review_executor import Executor as SecondExecutor
from second_review_router import install as install_second_review, route as route_second_review
from second_execution_alerts import install as install_second_alerts, send_pending as send_second_alerts, send_stale
from apply_creates import build_processor


def delivery_health(db):
    """Report durable ambiguous deliveries without retrying or exposing payloads."""
    queries = {
        'execution_unknown': "SELECT COUNT(*) FROM second_execution WHERE state IN ('executing','unknown') AND action_id NOT IN (SELECT action_id FROM test_only_handoff)",
        'handoff': "SELECT COUNT(*) FROM handoff WHERE delivery_state IN ('sending','unknown') AND action_id NOT IN (SELECT action_id FROM test_only_handoff)",
        'outcome': "SELECT COUNT(*) FROM outcome_notification WHERE state IN ('sending','unknown') AND action_id NOT IN (SELECT action_id FROM test_only_handoff)",
        'second_alert': "SELECT COUNT(*) FROM second_execution_alert WHERE state IN ('sending','unknown') AND action_id NOT IN (SELECT action_id FROM test_only_handoff)",
        'stale_alert': "SELECT COUNT(*) FROM stale_handoff_alert WHERE state IN ('sending','unknown') AND action_id NOT IN (SELECT action_id FROM test_only_handoff)",
    }
    return {name: db.execute(sql).fetchone()[0] for name, sql in queries.items()}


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
            second_enabled = os.environ.get('REVIEW_SECOND_ENABLED', '0') == '1'
            capture = {'captured': 0, 'failed': []}
            learning = {'cards': 0, 'candidates': 0, 'active_rules': 0}
            second_ready = False
            alerts_ready = False
            book = None
            timings_ms = {}
            def timed(name, callback):
                started = time.monotonic()
                try:
                    return callback()
                finally:
                    timings_ms[name] = round((time.monotonic() - started) * 1000, 1)
            replay = timed('receipt_reconcile', lambda: reconcile(db, connect_writer))
            try:
                install_second_review(db)
                install_second_alerts(db)
                alerts_ready = True
            except Exception as error:
                learning['alert_error_type'] = type(error).__name__
            if second_enabled:
                try:
                    book = Path(os.environ['REVIEW_CORRECTION_BOOK'])
                    if not book.is_absolute() or book.is_symlink() or not book.parent.is_dir():
                        raise ValueError('invalid_correction_book_path')
                    install_correction(db)
                    if not alerts_ready:
                        raise RuntimeError('second_alert_initialization_failed')
                    capture = timed('correction_capture', lambda: capture_available(db, connect_writer, actor, str(book)))
                    learning = timed('correction_learning', lambda: derive_correction_candidates(str(book)))
                    second_ready = not capture.get('failed')
                except Exception as error:
                    learning = {'cards': 0, 'candidates': 0, 'active_rules': 0, 'error_type': type(error).__name__}
            applied = timed('apply_ignores', lambda: apply_recorded_ignores(db, connect_writer))
            adapter = WorkQueryAdapter()
            creates = timed('apply_creates', lambda: apply_recorded_creates(db, adapter, connect_writer))
            second = None
            if second_enabled and second_ready:
                trusted_senders = tuple(value.strip() for value in os.environ.get('REVIEW_TRUSTED_SENDER_IDS', '').split(',') if value.strip())
                trusted_names = tuple(value.strip() for value in os.environ.get('REVIEW_TRUSTED_SENDER_NAMES', '').split(',') if value.strip())
                trusted_conversations = tuple(value.strip() for value in os.environ.get('REVIEW_TRUSTED_NAME_CONVERSATIONS', '').split(',') if value.strip())
                executor = SecondExecutor(adapter, connect_writer, build_processor, trusted_senders=trusted_senders,
                                          trusted_sender_names=trusted_names, trusted_name_conversations=trusted_conversations)
                allow_auto_write = os.environ.get('REVIEW_SECOND_AUTO_WRITE', '0') == '1'
                validator = executor.validate if allow_auto_write else lambda candidate, verdict: False
                second = lambda candidate: route_second_review(db, candidate, lambda c: judge_candidate(adapter, c), validator, executor.execute if allow_auto_write else None)
            try:
                result = timed('handoff_scan', lambda: run_cycle(db, adapter, cutoff, os.environ['TELEGRAM_BOT_TOKEN'], actor, second_review=second))
            except Exception as error:
                result = {'outcomes': [], 'errors': [{'error': 'handoff_scan_failed', 'error_type': type(error).__name__}]}
            channel_errors = {}
            def notify(name, callback):
                try:
                    return callback()
                except Exception as error:
                    channel_errors[name] = type(error).__name__
                    return []
            def notify_outcomes():
                messages = collect_outcomes(db, creates, applied, replay)
                messages.extend(pending_paused_outcomes(db))
                return send_outcomes(db, messages, os.environ['TELEGRAM_BOT_TOKEN'], actor)
            notifications = notify('outcome', notify_outcomes)
            second_alerts = notify('second', lambda: send_second_alerts(db, os.environ['TELEGRAM_BOT_TOKEN'], actor)) if alerts_ready else []
            stale_alerts = notify('stale', lambda: send_stale(db, result['errors'], os.environ['TELEGRAM_BOT_TOKEN'], actor)) if alerts_ready else []
            delivery = delivery_health(db) if alerts_ready else {'monitor_unavailable': 1}
            print(json.dumps({'replay': replay, 'capture': capture, 'learning': learning, 'degraded_to_manual': second_enabled and not second_ready, 'channel_errors': channel_errors, 'applied': applied, 'creates': creates, 'handooff': result, 'notifications': notifications, 'second_alerts': second_alerts, 'stale_alerts': stale_alerts, 'delivery_health': delivery, 'timings_ms': timings_ms}, ensure_ascii=False, default=str))
            return 1 if replay['failed'] or capture['failed'] or learning.get('error_type') or not alerts_ready or applied['errors'] or creates['errors'] or result['errors'] or channel_errors or any(delivery.values()) else 0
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
