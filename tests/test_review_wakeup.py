import subprocess
from unittest.mock import patch

from review_wakeup import is_new_review, wake_review_scheduler


def test_only_new_persisted_review_actions_wake_the_scheduler():
    new_action = {"created": True, "action_id": 42, "row": {"status": "REVIEW"}}
    assert is_new_review(new_action)
    assert not is_new_review({**new_action, "created": False})
    assert not is_new_review({**new_action, "row": {"status": "CLAIMED"}})
    assert not is_new_review({**new_action, "row": None})


def test_wakeup_submits_existing_service_without_waiting_for_it():
    with patch("review_wakeup.subprocess.run") as run:
        run.return_value.returncode = 0
        assert wake_review_scheduler()
        assert run.call_args.args[0] == [
            "/usr/bin/systemctl", "start", "--no-block", "cifra-review-inbox.service",
        ]
        run.side_effect = subprocess.TimeoutExpired("systemctl", 5)
        assert not wake_review_scheduler()
