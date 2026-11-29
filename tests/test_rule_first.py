from __future__ import annotations

from datetime import date
import unittest
from unittest.mock import patch

from event_worker import EventProcessor
from jev_v2 import JevV2Resolver
from routing import extract_due_candidates


class NeverResolve(JevV2Resolver):
    def __init__(self, *, new_policy: bool = True):
        super().__init__(api_key="synthetic", new_policy=new_policy)
        self.resolve_calls = 0

    def resolve(self, *args, **kwargs):
        self.resolve_calls += 1
        raise AssertionError("the deterministic attendance path must not call the model")


def _runtime() -> dict:
    return {
        "config_group": [
            {"group_name": "铁炉西工班群", "conversation_id": "synthetic-conversation", "purpose": "todo_scan"}
        ],
        "config_staff": [[1, "李林骁", "SYNTHETIC-SELF", "leader"]],
        "active_routing_loaded": True,
        "assign_to_self_only": True,
    }


def _event(text: str, message_id: str = "synthetic-attendance") -> dict:
    return {
        "conversationId": "synthetic-conversation",
        "messageId": message_id,
        "createTime": "2026-11-24 10:00:00",
        "senderId": "SYNTHETIC-OTHER",
        "text": text,
    }


def _processor(resolver: NeverResolve, **kwargs) -> EventProcessor:
    with patch.dict("os.environ", {"DINGTODO_ASSIGN_SELF_ONLY": "1"}):
        return EventProcessor(
            _runtime(),
            {"name": "李林骁", "user_id": "SYNTHETIC-SELF"},
            llm_resolver=resolver,
            business_candidate_query_complete=True,
            **kwargs,
        )


class RuleFirstTests(unittest.TestCase):
    def test_explicit_scoped_attendance_check_and_feedback_skips_model_with_image_refs(self):
        resolver = NeverResolve()
        text = (
            "[图片消息]\n[图片消息]\n以上为11月考勤。有休假需求的尽快提报。"
            "因涉及自身利益请全员仔细核对（工号、请休假时长、请休假日期、请休假类型）。"
            "核对后请今日15点前进行反馈。"
        )
        event = _event(text)
        event["resourceRefs"] = [
            {"resourceId": "synthetic-image-1", "resourceIdType": "image", "contentType": "image/jpeg"},
            {"resourceId": "synthetic-image-2", "resourceIdType": "image", "contentType": "image/jpeg"},
        ]

        processor = _processor(resolver, mode="shadow")
        plan = processor.process_batch([event])[0]

        self.assertEqual(plan["decision"], "CREATE")
        self.assertEqual(plan["reason"], "rule_first_attendance_check_feedback")
        self.assertEqual(plan["executor_names"], ["李林骁"])
        self.assertTrue(plan["title"].startswith("11月考勤"))
        self.assertIn("今日15点前进行反馈", plan["title"])
        self.assertEqual(plan["due_date"], "2026-11-24")
        self.assertEqual(plan["due_iso"], "2026-11-24T15:00:00+08:00")
        self.assertEqual(plan["rule_first_evidence"]["source"], "deterministic_rule")
        self.assertEqual(resolver.resolve_calls, 0)
        self.assertNotIn("llm_calls", processor.stats)


    def test_meeting_start_role_is_separate_from_feedback_deadline(self):
        resolver = NeverResolve()
        processor = _processor(resolver, mode="shadow")
        plan = processor.process_batch([
            _event("铁炉西工班：11月25日前检查考勤并反馈，11月26日会议开始。")
        ])[0]
        candidates = extract_due_candidates(
            "铁炉西工班：11月25日前检查考勤并反馈，11月26日会议开始。",
            date(2026, 11, 24),
            include_context=True,
        )

        self.assertEqual([candidate["role"] for candidate in candidates], ["deadline", "event"])
        self.assertEqual(plan["decision"], "CREATE")
        self.assertEqual(plan["due_date"], "2026-11-25")
        self.assertEqual(plan["due_iso"], "2026-11-25T18:00:00+08:00")
        self.assertEqual(resolver.resolve_calls, 0)


    def test_meeting_start_without_a_task_cutoff_does_not_become_due_date(self):
        resolver = NeverResolve()
        processor = _processor(resolver, mode="shadow")
        plan = processor.process_batch([
            _event("铁炉西工班：11月26日会议开始，检查考勤并反馈。")
        ])[0]

        self.assertEqual(plan["decision"], "CREATE")
        self.assertIsNone(plan["due_date"])
        self.assertIsNone(plan.get("due_iso"))
        self.assertEqual(plan["rule_first_evidence"]["due_date_basis"], "no_source_deadline")
        self.assertEqual(resolver.resolve_calls, 0)

    def test_formal_meeting_agenda_attendee_roles_do_not_make_meeting_time_a_due_date(self):
        resolver = NeverResolve()
        text = (
            "物资管理中心围绕例行管理开展专题会议议程\n"
            "一、会议时间 2026年11月25日（周三）9:00\n"
            "二、会议地点 某多功能厅\n"
            "三、主持人 主持人\n"
            "四、参会人员 物资管理中心工班长及以上全体人员；各工班另选派2名员工代表参会。\n"
            "五、会议议程：铁炉西工班会前检查考勤并反馈。"
        )
        processor = _processor(resolver, mode="shadow")
        plan = processor.process_batch([_event(text, "synthetic-formal-agenda")])[0]
        candidates = extract_due_candidates(text, date(2026, 11, 24), include_context=True)

        self.assertEqual([candidate["role"] for candidate in candidates], ["event"])
        self.assertEqual(plan["decision"], "CREATE")
        self.assertIsNone(plan["due_date"])
        self.assertIsNone(plan.get("due_iso"))
        self.assertEqual(resolver.resolve_calls, 0)


    def test_bare_attachments_and_status_only_messages_are_ignored_without_model(self):
        resolver = NeverResolve()
        attachment = _event("[附件]", "synthetic-file-only")
        attachment["resourceRefs"] = [
            {"resourceId": "synthetic-file-1", "resourceIdType": "file", "contentType": "application/pdf"}
        ]
        image = _event("[图片消息]", "synthetic-image-only")
        image["resourceRefs"] = [
            {"resourceId": "synthetic-image-only", "resourceIdType": "image", "contentType": "image/jpeg"}
        ]
        status = _event("已完成", "synthetic-status-only")

        plans = _processor(resolver, mode="shadow").process_batch([attachment, image, status])

        self.assertEqual(
            [(plan["decision"], plan["reason"]) for plan in plans],
            [
                ("IGNORE", "bare_attachment_ignored"),
                ("IGNORE", "bare_attachment_ignored"),
                ("IGNORE", "rule_first_status_only"),
            ],
        )
        self.assertEqual(resolver.resolve_calls, 0)


    def test_unknown_external_create_outcome_is_recorded_and_not_reissued(self):
        class FakeWriter:
            def __init__(self):
                self.requests = []

            def execute(self, request):
                self.requests.append(dict(request))
                if request["operation"] == "claim_action":
                    return {"created": True, "action_id": 41, "row": {"status": "CLAIMED"}}
                return {
                    "ok": True,
                    "committed": True,
                    "action_id": request.get("action_id"),
                    "row": {"status": request.get("status"), "external_task_id": request.get("external_task_id")},
                }

        class FakeDws:
            def __init__(self):
                self.create_calls = 0

            def resolve_exact(self, names):
                return {name: "SYNTHETIC-SELF" for name in names}

            def search_todos(self, query):
                return []

            def create_todo(self, plan, priority=20):
                self.create_calls += 1
                raise TimeoutError("synthetic timeout after write start")

        resolver = NeverResolve()
        writer = FakeWriter()
        dws = FakeDws()
        processor = _processor(
            resolver,
            mode="production",
            write_ledger=True,
            allow_external_writes=True,
            supervised_rollout=True,
            writer=writer,
            dws=dws,
        )
        event = _event("铁炉西工班：请检查考勤并反馈。", "synthetic-unknown-create")

        first = processor.process_batch([event])[0]
        second = processor.process_batch([event])[0]

        unknown_rows = [
            request
            for request in writer.requests
            if request["operation"] == "save_action_result"
            and request.get("last_error") == "create_outcome_unknown"
        ]
        self.assertEqual(first["decision"], "REVIEW")
        self.assertEqual(second["decision"], "IGNORE")
        self.assertEqual(second["reason"], "source_already_processed")
        self.assertEqual(len(unknown_rows), 1)
        self.assertEqual(dws.create_calls, 1)
        self.assertEqual(resolver.resolve_calls, 0)
