import sys
import unittest
from datetime import date
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import live_runner  # noqa: E402
from live_runner import (  # noqa: E402
    calendar_gate,
    max_message_cursor,
    build_planner_config,
    group_specs,
)


class LiveRunnerTests(unittest.TestCase):
    def _calendar_gate_with_root_owned_override(self, path, config, now, *, enabled=True):
        from unittest.mock import patch

        actual_lstat = live_runner.os.lstat
        actual_fstat = live_runner.os.fstat

        def root_owned(stat_result):
            return SimpleNamespace(
                st_mode=stat_result.st_mode,
                st_uid=0,
                st_dev=stat_result.st_dev,
                st_ino=stat_result.st_ino,
            )

        def fake_lstat(target):
            result = actual_lstat(target)
            return root_owned(result) if Path(target) == path else result

        with patch("live_runner.CALENDAR_OVERRIDE_FILE", path), \
                patch("live_runner.os.lstat", side_effect=fake_lstat), \
                patch("live_runner.os.fstat", side_effect=lambda fd: root_owned(actual_fstat(fd))):
            return calendar_gate(
                config,
                now.date(),
                now=now,
                allow_runtime_override=enabled,
            )

    def test_calendar_gate_accepts_only_enabled_matching_runtime_override(self):
        import json
        import os
        from datetime import datetime, timedelta, timezone
        from tempfile import TemporaryDirectory

        config = {"config_calendar": [{"dt": "2026-11-08", "day_type": "holiday"}]}
        now = datetime(2026, 11, 8, 9, 30, tzinfo=timezone(timedelta(hours=8)))
        with TemporaryDirectory() as temporary_directory:
            override_path = Path(temporary_directory) / "calendar-override.json"
            override_path.write_text(json.dumps({
                "run_date": "2026-11-08",
                "expires_at": "2026-11-08T16:30:00+08:00",
            }))
            os.chmod(override_path, 0o600)
            self.assertFalse(self._calendar_gate_with_root_owned_override(
                override_path, config, now, enabled=False
            )["allowed"])
            result = self._calendar_gate_with_root_owned_override(
                override_path, config, now
            )
        self.assertTrue(result["allowed"])
        self.assertEqual(result["reason"], "runtime_workday_override")

    def test_calendar_gate_rejects_expired_or_wrong_day_runtime_override(self):
        import json
        import os
        from datetime import datetime, timedelta, timezone
        from tempfile import TemporaryDirectory

        config = {"config_calendar": [{"dt": "2026-11-08", "day_type": "holiday"}]}
        after_expiry = datetime(2026, 11, 8, 16, 30, tzinfo=timezone(timedelta(hours=8)))
        today = datetime(2026, 11, 8, 9, 30, tzinfo=timezone(timedelta(hours=8)))
        with TemporaryDirectory() as temporary_directory:
            override_path = Path(temporary_directory) / "calendar-override.json"
            for run_date, now in (("2026-11-08", after_expiry), ("2026-11-07", today)):
                override_path.write_text(json.dumps({
                    "run_date": run_date,
                    "expires_at": "2026-11-08T16:30:00+08:00",
                }))
                os.chmod(override_path, 0o600)
                self.assertFalse(self._calendar_gate_with_root_owned_override(
                    override_path, config, now
                )["allowed"])

    def test_calendar_gate_rejects_insecure_runtime_override_file(self):
        import json
        import os
        from datetime import datetime, timedelta, timezone
        from tempfile import TemporaryDirectory

        config = {"config_calendar": [{"dt": "2026-11-08", "day_type": "holiday"}]}
        now = datetime(2026, 11, 8, 9, 30, tzinfo=timezone(timedelta(hours=8)))
        with TemporaryDirectory() as temporary_directory:
            target_path = Path(temporary_directory) / "target.json"
            target_path.write_text(json.dumps({
                "run_date": "2026-11-08",
                "expires_at": "2026-11-08T16:30:00+08:00",
            }))
            os.chmod(target_path, 0o600)
            override_path = Path(temporary_directory) / "calendar-override.json"
            override_path.symlink_to(target_path)
            self.assertFalse(self._calendar_gate_with_root_owned_override(
                override_path, config, now
            )["allowed"])

    def test_calendar_gate_allows_workday_and_shift(self):
        config = {"config_calendar": [{"dt": "2026-09-21", "day_type": "workday"}]}
        self.assertTrue(calendar_gate(config, date(2026, 9, 21))["allowed"])
        config["config_calendar"][0]["day_type"] = "weekend"
        self.assertFalse(calendar_gate(config, date(2026, 9, 21))["allowed"])

    def test_calendar_gate_stops_when_missing(self):
        self.assertFalse(calendar_gate({"config_calendar": []}, date(2026, 9, 21))["allowed"])

    def test_planner_config_does_not_claim_active_matrix_without_one(self):
        result = build_planner_config({"config_staff": [[1, "李林骁", "STALE", "leader"]]})
        self.assertFalse(result["active_routing_loaded"])
        self.assertEqual(result["staff"]["李林骁"]["user_id"], "STALE")

    def test_planner_config_loads_reviewed_current_area_matrix_and_cross_routes(self):
        result = build_planner_config(
            {
                "config_staff": [[1, "李林骁", "STALE", "leader"]],
                "config_area_duty": [
                    {"id": 5, "area_name": "杂品库", "staff_name": "杨梦卓", "cycle_start": "2026-09-01", "cycle_end": "2026-10-31", "reviewed": 1},
                    {"id": 6, "area_name": "大件库区", "staff_name": "苗笑天", "cycle_start": "2026-09-01", "cycle_end": "2026-10-31", "reviewed": 1},
                    {"id": 7, "area_name": "材料棚及办公用房", "staff_name": "谭继衡", "cycle_start": "2026-09-01", "cycle_end": "2026-10-31", "reviewed": 1},
                    {"id": 8, "area_name": "中小件区", "staff_name": "张志斌", "cycle_start": "2026-09-01", "cycle_end": "2026-10-31", "reviewed": 1},
                ],
            },
            run_date=date(2026, 9, 22),
        )
        self.assertTrue(result["active_routing_loaded"])
        self.assertEqual(result["responsibility_rules"]["hazardous_waste"], "杨梦卓")
        self.assertEqual(result["responsibility_rules"]["scrap"], "谭继衡")

    def test_max_cursor_is_time_then_message_id(self):
        messages = [
            {"create_time": "2026-09-21T09:00:00+08:00", "message_id": "m1"},
            {"create_time": "2026-09-21T09:00:00+08:00", "message_id": "m2"},
            {"create_time": "2026-09-21T10:00:00+08:00", "message_id": "m0"},
        ]
        self.assertEqual(max_message_cursor(messages), ("2026-09-21 10:00:00", "m0"))

    def test_group_specs_includes_iron_west_workgroup_when_authoritatively_enabled(self):
        config = {
            "config_group": [
                {
                    "group_name": "铁炉西工班群",
                    "conversation_id": "synthetic-conversation-01==",
                    "purpose": "todo_scan",
                },
                {
                    "group_name": "台账更新群",
                    "conversation_id": "allowed-conversation",
                    "purpose": "todo_scan",
                },
            ]
        }
        specs = group_specs(config, [])
        self.assertEqual(
            [item["conversation_id"] for item in specs],
            ["synthetic-conversation-01==", "allowed-conversation"],
        )


if __name__ == "__main__":
    unittest.main()
