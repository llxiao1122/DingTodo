from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from listener_engine import AtomicPendingState
from polling_resident import (
    _following_wall_clock_scan_slot,
    _next_wall_clock_scan_slot,
    run_resident,
)


TZ = timezone(timedelta(hours=8))


class PollingScheduleAlignmentTests(unittest.TestCase):
    def test_next_slot_aligns_and_restart_skips_current_boundary(self):
        self.assertEqual(
            _next_wall_clock_scan_slot(datetime(2026, 11, 20, 8, 59, 59, tzinfo=TZ), 1800),
            datetime(2026, 11, 20, 9, 0, tzinfo=TZ),
        )
        self.assertEqual(
            _next_wall_clock_scan_slot(datetime(2026, 11, 20, 9, 11, 35, tzinfo=TZ), 1800),
            datetime(2026, 11, 20, 9, 30, tzinfo=TZ),
        )
        self.assertEqual(
            _next_wall_clock_scan_slot(datetime(2026, 11, 20, 9, 0, tzinfo=TZ), 1800),
            datetime(2026, 11, 20, 9, 30, tzinfo=TZ),
        )
        self.assertEqual(
            _next_wall_clock_scan_slot(datetime(2026, 11, 20, 17, 0, tzinfo=TZ), 1800),
            datetime(2026, 11, 21, 9, 0, tzinfo=TZ),
        )

    def test_restart_waits_for_next_slot_and_does_not_repeat_current_slot(self):
        wall = [datetime(2026, 11, 20, 9, 0, tzinfo=TZ)]
        monotonic = [100.0]
        starts = []
        waits = []

        class Poller:
            def run_once(self):
                starts.append(wall[0])
                return {"status": "COMPLETED", "messages": 0}

        def wait(seconds):
            waits.append(seconds)
            monotonic[0] += seconds
            wall[0] += timedelta(seconds=seconds)
            return False

        with tempfile.TemporaryDirectory() as directory:
            state_dir = Path(directory) / "state"
            run_resident(
                Poller(), state=AtomicPendingState(state_dir),
                scope_loader=lambda: ["synthetic-conversation"],
                lock_path=state_dir / "work.lock", interval_seconds=1800, max_cycles=1,
                monotonic=lambda: monotonic[0], wait=wait, wall_clock=lambda: wall[0],
                align_to_wall_clock=True, output=lambda _record: None,
            )

        self.assertEqual(starts, [datetime(2026, 11, 20, 9, 30, tzinfo=TZ)])
        self.assertEqual(waits, [1800.0])

    def test_crossed_slot_is_skipped_and_1730_recovery_stays_separate(self):
        self.assertEqual(
            _following_wall_clock_scan_slot(
                datetime(2026, 11, 20, 9, 0, tzinfo=TZ),
                datetime(2026, 11, 20, 9, 40, tzinfo=TZ),
                1800,
            ),
            datetime(2026, 11, 20, 10, 0, tzinfo=TZ),
        )
        self.assertEqual(
            _following_wall_clock_scan_slot(
                datetime(2026, 11, 20, 17, 0, tzinfo=TZ),
                datetime(2026, 11, 20, 17, 1, tzinfo=TZ),
                1800,
            ),
            datetime(2026, 11, 21, 9, 0, tzinfo=TZ),
        )


if __name__ == "__main__":
    unittest.main()
