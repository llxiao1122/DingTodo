import unittest

import event_worker


SELF = {"name": "李林骁", "user_id": "SELF"}
BASE_EVENT = {
    "conversation_id": "synthetic-conversation",
    "message_id": "synthetic-message",
    "group": "工班长交流群",
    "create_time": "2026-11-23 16:09:21",
    "resource_refs": [],
    "context_status": "complete",
    "thread_context_status": "complete",
}


def review_plan(reason="jev_v2_resolution_failed"):
    return {
        "decision": "REVIEW",
        "reason": reason,
        "title": "",
        "warnings": [],
        "executor_names": [],
        "executor_ids": [],
        "routed_executor_names": [],
    }


class WideCreateRescueTests(unittest.TestCase):
    def test_mixed_role_and_named_cc_selects_first_clause_and_source_noon(self):
        event = {
            **BASE_EVENT,
            "text": (
                "**第一条 @工班长 @宋义昌 请于2026年11月24日中午核对设备清单并发我；"
                "第二条其他岗位请于2026年11月24日16点提交。**"
            ),
        }
        rescued = event_worker._deterministic_personal_review_rescue(
            event,
            review_plan(),
            SELF,
            [],
            assign_to_self_only=True,
        )
        self.assertIsNotNone(rescued)
        plan = rescued["plan"]
        self.assertEqual(plan["decision"], "CREATE")
        self.assertEqual(plan["executor_names"], ["李林骁"])
        self.assertEqual(plan["due_iso"], "2026-11-24T12:00:00+08:00")
        self.assertEqual(plan["review_rescue"]["omitted_other_clauses"], 1)
        self.assertNotIn("其他岗位", plan["title"])

    def test_missing_deadline_is_allowed_without_inventing_one(self):
        event = {**BASE_EVENT, "text": "@工班长 请核对设备清单并发我。"}
        rescued = event_worker._deterministic_personal_review_rescue(
            event,
            review_plan(),
            SELF,
            [],
            assign_to_self_only=True,
        )
        self.assertIsNotNone(rescued)
        self.assertIsNone(rescued["plan"]["due_date"])
        self.assertIsNone(rescued["plan"]["due_iso"])

    def test_duplicate_completion_and_two_self_clauses_stay_review(self):
        duplicate = event_worker._deterministic_personal_review_rescue(
            {**BASE_EVENT, "text": "@工班长 请核对设备清单并发我。"},
            review_plan("business_duplicate_requires_review"),
            SELF,
            [],
            assign_to_self_only=True,
        )
        completed = event_worker._deterministic_personal_review_rescue(
            {**BASE_EVENT, "text": "@工班长 已完成设备清单核对。"},
            review_plan("completion_report"),
            SELF,
            [],
            assign_to_self_only=True,
        )
        two_self = event_worker._deterministic_personal_review_rescue(
            {**BASE_EVENT, "text": "第一条@工班长核对A；第二条@工班长核对B。"},
            review_plan(),
            SELF,
            [],
            assign_to_self_only=True,
        )
        self.assertIsNone(duplicate)
        self.assertIsNone(completed)
        self.assertIsNone(two_self)
        self.assertEqual(
            event_worker._wide_create_review_retention_reason(
                review_plan("business_duplicate_requires_review")
            ),
            "existing_review_gate_business_duplicate_requires_review",
        )


if __name__ == "__main__":
    unittest.main()
