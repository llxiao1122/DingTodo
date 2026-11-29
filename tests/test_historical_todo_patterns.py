import json

import historical_todo_patterns as patterns


def test_same_group_requires_two_distinct_successful_tasks(tmp_path, monkeypatch):
    monkeypatch.setattr(patterns, "__file__", str(tmp_path / "historical_todo_patterns.py"))
    (tmp_path / "historical_todo_evidence.json").write_text(json.dumps({
        "台账群": {"ledger": [[100, "task1"], [101, "task2"]]},
        "其他群": {"ledger": [[100, "task1"], [102, "task1"]]},
    }))
    assert patterns.historical_evidence("台账群", "请更新资产台账")["support"] == 2
    assert patterns.historical_evidence("其他群", "请更新资产台账") is None
    assert patterns.historical_evidence("台账群", "台账已更新，请知悉") is None
    assert patterns.historical_evidence("台账群", "请尽快处理") is None
