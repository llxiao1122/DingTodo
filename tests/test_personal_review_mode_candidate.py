import json
import os
import tempfile
from pathlib import Path
import sqlite3
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(__file__))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import event_worker
import historical_todo_patterns
import review_auto_process
import review_auto_schedule
import review_dispatch_send
import review_scheduler_runner
import review_wakeup
from event_worker import EventProcessor, _convert_review_to_personal_todo


class FakeWriter:
    is_durable_work_writer = True

    def __init__(self):
        self.requests = []
        self.claimed = False

    def contract_info(self):
        return {
            "contract_version": "polardb-work-writer/0.2.0",
            "schema_supported": True,
            "operations": [
                "claim_child_action", "save_assignment_audit", "link_external_task",
                "save_action_result",
            ],
        }

    def execute(self, request):
        self.requests.append(dict(request))
        operation = request["operation"]
        if operation == "claim_action":
            if self.claimed:
                return {
                    "created": False, "action_id": 1, "reason": "source_exists",
                    "row": {"status": request["status"], "business_key": request.get("business_key")},
                }
            self.claimed = True
            return {
                "created": True, "action_id": 1,
                "row": {"status": request["status"], "business_key": request.get("business_key")},
            }
        if operation == "link_external_task":
            return {
                "ok": True, "committed": True, "action_id": request["action_id"],
                "row": {"status": "EXTERNAL_CREATED", "external_task_id": request["external_task_id"]},
            }
        if operation == "save_action_result":
            return {
                "ok": True, "committed": True, "action_id": request["action_id"],
                "row": {"status": request["status"], "external_task_id": request.get("external_task_id")},
            }
        if operation == "save_assignment_audit":
            return {"ok": True, "committed": True, "action_id": request["action_id"]}
        return {"ok": True, "committed": True, "action_id": request.get("action_id")}


class FakeDws:
    def __init__(self):
        self.creates = []

    def resolve_exact(self, names):
        return {}

    def search_todos(self, query):
        return []

    def create_todo(self, plan, priority=20):
        self.creates.append((dict(plan), priority))
        return {"task_id": "task-synthetic-1"}

    def add_source_comment(self, task_id, content):
        return {"ok": True}

    def verify_source_comment(self, task_id, content):
        return None

    def get_todo(self, task_id):
        plan = self.creates[-1][0]
        return {
            "taskId": task_id,
            "subject": plan["title"],
            "isDone": False,
            "executorInfos": [{"name": "李林骁", "userId": "SELF"}],
            "priority": plan.get("priority", 20),
        }


class PersonalReviewModeCandidateTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        catalog = Path(temp) / "historical_todo_evidence.json"
        catalog.write_text(json.dumps({
            "铁炉西工班群": {"ledger": [[100, "task1"], [101, "task2"]]},
        }))
        self.enterContext(patch.object(historical_todo_patterns, "__file__", str(catalog)))
        self.runtime = {
            "config_group": [{
                "group_name": "铁炉西工班群", "conversation_id": "conv-synthetic", "purpose": "todo_scan",
            }],
            "config_staff": [[1, "李林骁", "SELF", "leader"]],
            "active_routing_loaded": True,
        }
        self.event = {
            "conversation_id": "conv-synthetic",
            "message_id": "msg-synthetic",
            "group": "铁炉西工班群",
            "sender_id": "other",
            "sender": "同事",
            "create_time": "2026-11-23 10:00:00",
            "text": "请核对设备台账，@所有人。",
            "context_status": "complete",
            "thread_context_status": "complete",
        }

    def test_review_conversion_is_self_only_and_source_bound(self):
        plan = {
            "decision": "REVIEW",
            "reason": "assignment_scope_ambiguous",
            "warnings": ["workgroup_scope_unconfirmed"],
            "missing_fields": ["workgroup_scope", "due_date"],
            "comment": "来源群：铁炉西工班群\n原文：请核对设备台账，@所有人。",
        }
        converted = _convert_review_to_personal_todo(
            self.event, plan, {"name": "李林骁", "user_id": "SELF"}, assign_to_self_only=True,
        )
        self.assertIsNotNone(converted)
        output = converted["plan"]
        self.assertEqual(output["decision"], "CREATE")
        self.assertEqual(output["executor_ids"], ["SELF"])
        self.assertIsNone(output["due_date"])
        self.assertEqual(len(output["business_key"]), 64)
        self.assertEqual(output["review_personal_todo"]["executor_scope"], "current_user_only")
        attachment_event = {
            **self.event,
            "text": "由小周负责核对设备清单，附件稍后补充。",
            "resource_refs": ["media-ref-synthetic"],
            "context_status": "partial",
            "thread_context_status": "partial",
        }
        attachment = _convert_review_to_personal_todo(
            attachment_event,
            {**plan, "reason": "manual_assignment_required"},
            {"name": "李林骁", "user_id": "SELF"},
            assign_to_self_only=True,
        )
        self.assertIsNone(attachment)
        for text in (
            "请尽快处理，@所有人。",
            "设备台账已更新，请知悉，@所有人。",
            "由小周负责，请核对设备台账，@所有人。",
        ):
            self.assertIsNone(_convert_review_to_personal_todo(
                {**self.event, "text": text}, plan, {"name": "李林骁", "user_id": "SELF"},
                assign_to_self_only=True,
            ))
        self.assertEqual(output["review_personal_todo"]["historical_evidence"]["support"], 2)
        self.assertIsNone(
            _convert_review_to_personal_todo(
                self.event,
                {**plan, "reason": "source_already_processed"},
                {"name": "李林骁", "user_id": "SELF"},
                assign_to_self_only=True,
            )
        )

    def test_production_review_uses_existing_claim_and_remote_write_gates_once(self):
        writer = FakeWriter()
        dws = FakeDws()
        with patch.dict(os.environ, {"DINGTODO_ASSIGN_SELF_ONLY": "1"}, clear=False):
            processor = EventProcessor(
                self.runtime,
                {"name": "李林骁", "user_id": "SELF"},
                mode="production",
                write_ledger=True,
                allow_external_writes=True,
                dws=dws,
                writer=writer,
            )
            plan_batch = event_worker.plan_batch
            first_call = True

            def plan_needing_review(*args, **kwargs):
                nonlocal first_call
                if first_call:
                    first_call = False
                    return {"plans": [{"decision": "REVIEW", "reason": "assignment_scope_ambiguous"}]}
                return plan_batch(*args, **kwargs)

            with patch.object(event_worker, "plan_batch", side_effect=plan_needing_review):
                first = processor.process_batch([self.event])[0]
                second = processor.process_batch([self.event])[0]
        self.assertEqual(first["decision"], "CREATE")
        self.assertEqual(first["reason"], "review_personal_todo")
        self.assertEqual(first["executor_ids"], ["SELF"])
        self.assertEqual(len(dws.creates), 1)
        self.assertEqual(second["decision"], "IGNORE")
        self.assertEqual(second["reason"], "source_already_processed")
        first_message = next(request for request in writer.requests if request["operation"] == "record_message")
        evidence = first_message["raw_payload"]["_auto_todo_decision"]["historical_evidence"]
        self.assertEqual(evidence, {
            "pattern": "ledger", "support": 2, "examples": [[100, "task1"], [101, "task2"]],
        })
        operations = [request["operation"] for request in writer.requests]
        self.assertIn("claim_action", operations)
        self.assertIn("link_external_task", operations)
        self.assertIn("save_assignment_audit", operations)

    def test_cifra_scheduler_and_chat_send_are_disabled_without_db_mutation(self):
        conn = sqlite3.connect(":memory:")
        sender_calls = []
        self.assertEqual(
            review_auto_schedule.run_tick(
                conn, None, today=None, conversation_id="c", owner_id="o", bot_open_id="b",
                sender=lambda *args: sender_calls.append(args),
            ),
            {"status": "scheduler_disabled_personal_todo_mode"},
        )
        self.assertEqual(sender_calls, [])
        self.assertEqual(
            review_scheduler_runner.run(
                conn, profile="p", bot_open_id="b", owner_open_id="o", app_id="a", lock_path="l",
            ),
            {"status": "scheduler_disabled_personal_todo_mode"},
        )
        self.assertFalse(review_wakeup.wake_review_scheduler())
        with self.assertRaisesRegex(ValueError, "review_chat_dispatch_disabled_personal_todo_mode"):
            review_dispatch_send.run(conn, SimpleNamespace(mode="send"))
        self.assertEqual(
            review_auto_process._send_once(
                conn, "batch", "ack", "text", "p", "b", "a", "o", "r", "2026-11-23 00:00:00",
            ),
            "disabled_personal_todo_mode",
        )
        self.assertEqual(
            review_auto_process._send_clarification_once(
                conn, "batch", "text", "p", "b", "o", "r", "2026-11-23 00:00:00",
            ),
            "disabled_personal_todo_mode",
        )
        self.assertEqual(conn.execute("SELECT count(*) FROM sqlite_master WHERE type='table'").fetchone()[0], 0)


if __name__ == "__main__":
    unittest.main()
