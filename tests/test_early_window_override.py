import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

import live_runner
import polling_resident

CHINA = ZoneInfo("Asia/Shanghai")


class EarlyWindowOverrideTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.override_path = Path(self.temp_dir.name) / "window.json"
        self.addCleanup(self.temp_dir.cleanup)
        self.override_path.write_text(json.dumps({
            "run_date": "2026-11-20",
            "not_before": "2026-11-20T06:10:00+08:00",
            "expires_at": "2026-11-20T17:30:00+08:00",
        }))
        self.override_path.chmod(0o600)

    def test_override_is_today_only_bounded_and_root_file_only(self):
        with patch.object(live_runner, "SCAN_WINDOW_OVERRIDE_FILE", self.override_path):
            self.assertTrue(live_runner.within_execution_window(datetime(2026, 11, 20, 6, 15, tzinfo=CHINA)))
            self.assertFalse(live_runner.within_execution_window(datetime(2026, 11, 20, 6, 9, tzinfo=CHINA)))
            self.assertFalse(live_runner.within_execution_window(datetime(2026, 11, 20, 17, 30, tzinfo=CHINA)))
            self.assertFalse(live_runner.within_execution_window(datetime(2026, 11, 21, 6, 15, tzinfo=CHINA)))

    def test_resident_early_slots_rejoin_the_normal_nine_o_clock_cadence(self):
        with patch.object(polling_resident, "runtime_scan_window_override_allows", return_value=True):
            immediate = datetime(2026, 11, 20, 6, 10, tzinfo=CHINA)
            self.assertEqual(
                polling_resident._next_wall_clock_scan_slot(immediate, 1800), immediate,
            )
            self.assertEqual(
                polling_resident._following_wall_clock_scan_slot(
                    immediate, datetime(2026, 11, 20, 6, 20, tzinfo=CHINA), 1800),
                datetime(2026, 11, 20, 6, 30, tzinfo=CHINA),
            )
            self.assertEqual(
                polling_resident._following_wall_clock_scan_slot(
                    datetime(2026, 11, 20, 8, 30, tzinfo=CHINA),
                    datetime(2026, 11, 20, 8, 35, tzinfo=CHINA), 1800),
                datetime(2026, 11, 20, 9, 0, tzinfo=CHINA),
            )

    def test_symlink_or_wrong_permissions_fail_closed(self):
        with patch.object(live_runner, "SCAN_WINDOW_OVERRIDE_FILE", self.override_path):
            self.override_path.chmod(0o644)
            self.assertFalse(live_runner.within_execution_window(datetime(2026, 11, 20, 6, 15, tzinfo=CHINA)))
            self.override_path.chmod(0o600)
            link = Path(self.temp_dir.name) / "link.json"
            link.symlink_to(self.override_path)
            with patch.object(live_runner, "SCAN_WINDOW_OVERRIDE_FILE", link):
                self.assertFalse(live_runner.within_execution_window(datetime(2026, 11, 20, 6, 15, tzinfo=CHINA)))


if __name__ == "__main__":
    unittest.main()
