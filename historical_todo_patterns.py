"""Match source-grounded work patterns supported by prior successful tasks."""
from __future__ import annotations

import json
from pathlib import Path
import re

PATTERNS = {
    "ledger": (r"台账|清单|统计表|记录表|表格", r"填写|填报|填入|更新|补录|补充|统计|核对|发一下"),
    "inventory": (r"盘点|库存|账实|货位|资产", r"核对|核实|盘点|记录|统计|上报|提交|反馈"),
    "inspection": (r"整改|隐患|检查问题|检查记录", r"整改|销项|复核|填报|排查|核对|更新"),
    "feedback": (r"意见|建议|结果|进展|情况|问题|需求", r"反馈|报送|提报|回下"),
    "training": (r"培训|考试|学时|学习|签到", r"参加|组织|完成|签到|报名"),
    "acceptance": (r"验收|入库|出库|退库|送检", r"验收|核对|提交|办理|登记|领取|安排"),
    "waste": (r"危废|废旧|报废|转运|处置", r"提报|反馈|核对|填写|准备|办理|拍照"),
}
DIRECTIVE = re.compile(r"请|务必|须|尽快|记得|需在|按要求|发一下|回下|截止|前完成")
NON_ACTION = re.compile(r"已完成|已处理|已经|已反馈|已更新|无需|不用|仅供|请知悉|仅知悉|了解即可|视为无意见|责罚|加倍考核|收到[。！!]*$")


def source_patterns(text: str) -> list[str]:
    if not DIRECTIVE.search(text) or NON_ACTION.search(text):
        return []
    return [
        name for name, (subject, action) in PATTERNS.items()
        if re.search(subject, text) and re.search(action, text)
    ]


def historical_evidence(group: str, clause: str) -> dict | None:
    try:
        catalog = json.loads(Path(__file__).with_name("historical_todo_evidence.json").read_text())
    except (OSError, ValueError):
        return None
    for pattern in source_patterns(clause):
        matches = catalog.get(group, {}).get(pattern, [])
        distinct_tasks = {pair[1]: pair for pair in matches}
        if len(distinct_tasks) >= 2:
            return {"pattern": pattern, "support": len(distinct_tasks), "examples": list(distinct_tasks.values())[:3]}
    return None
