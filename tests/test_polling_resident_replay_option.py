from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from polling_resident import build_argument_parser, run_resident


class PollingResidentReplayOptionTests(unittest.TestCase):
    def test_resident_unit_enables_event_history_replay_opt_out(self):
        args = build_argument_parser().parse_args([
            '--state-dir', '/tmp/synthetic-state',
        ])
        self.assertFalse(args.disable_event_history_replay)

        disabled = build_argument_parser().parse_args([
            '--state-dir', '/tmp/synthetic-state', '--disable-event-history-replay',
        ])
        self.assertTrue(disabled.disable_event_history_replay)

        unit = (Path(__file__).resolve().parents[1]
                / 'deploy' / 'dws-history-polling-resident.service.example').read_text()
        self.assertIn('--disable-event-history-replay', unit)

    def test_resident_leaves_event_snapshots_for_daily_recovery_when_disabled(self):
        class PendingState:
            def __init__(self):
                self.acknowledged = []

            def retain_scope(self, _group_ids):
                pass

            def ensure_pending(self, _group_ids):
                pass

            def snapshot(self):
                return {}

            def history_event_snapshot(self):
                raise AssertionError('event history snapshot must remain for daily recovery')

            def history_event_errors_snapshot(self):
                raise AssertionError('event history errors must remain for daily recovery')

            def acknowledge(self, snapshot):
                self.acknowledged.append(snapshot)

            def acknowledge_history_events(self, *_args):
                raise AssertionError('resident must not acknowledge recovery snapshots')

        class Poller:
            mode = 'production'
            write_ledger = True

            def __init__(self):
                self.history_replay_state = object()

            def run_once(self):
                if self.history_replay_state is not None:
                    raise AssertionError('resident passed event replay state to poller')
                return {
                    'status': 'COMPLETED',
                    'messages': 0,
                    'history_replay_complete': False,
                }

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            state = PendingState()
            result = run_resident(
                Poller(), state=state,
                scope_loader=lambda: ['synthetic-conversation'],
                lock_path=root / 'work.lock', max_cycles=1,
                replay_history_events=False, output=lambda _record: None,
            )

        self.assertEqual(result, 0)
        self.assertEqual(state.acknowledged, [{}])


if __name__ == '__main__':
    unittest.main()
