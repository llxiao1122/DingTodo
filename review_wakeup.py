"""Wake the existing Cifra scheduler when a scan records new review work."""
from __future__ import annotations

import subprocess
from collections.abc import Mapping
from typing import Any


def is_new_review(action: Mapping[str, Any]) -> bool:
    row = action.get("row")
    return (
        action.get("created") is True
        and bool(action.get("action_id"))
        and isinstance(row, dict)
        and row.get("status") == "REVIEW"
    )


def wake_review_scheduler() -> bool:
    """Keep the retired Cifra confirmation scheduler from being woken by scans."""
    return False
