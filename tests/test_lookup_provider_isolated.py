import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "vendor"))

from integrations import autocreate_sources, lookup_provider


ANCHOR = 1767225600000  # 2026-01-01 00:00:00 UTC


def metadata_for(group="group-a", mid="msg-1", timestamp=ANCHOR, source_id="source-1"):
    return {
        source_id: {
            "source_key": autocreate_sources.source_key(group, mid),
            "group": group,
            "message_id": mid,
            "time": timestamp,
            "sender_is_self": False,
        }
    }


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat()


class FakeSource:
    def __init__(self, scope="scope-a"):
        self._scope = scope
        self.scope_calls = 0

    def scope(self):
        self.scope_calls += 1
        return self._scope


class HistoryFixture:
    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    def fake_dependencies(self):
        return ("query", "groups", "client", "reader", "complete")

    def fake_read_history(self, deps, group, start_ms, end_ms):
        self.calls.append((group, start_ms, end_ms))
        user = {"name": "示例用户", "user_id": "self-secret-id"}
        configured = ("group-a", "group-b")
        return user, configured, list(self.rows)


class LookupProviderTest(unittest.TestCase):
    def setUp(self):
        self.source = FakeSource()
        self.store = None
        self.dws = None

    def build(self, metadata=None, source=None, dws=None, store=None):
        return lookup_provider.make_lookup(
            metadata if metadata is not None else metadata_for(),
            source if source is not None else self.source,
            dws,
            store,
        )

    def test_invalid_metadata_tool_source_and_query_never_dispatch(self):
        bad_metas = [
            None,
            [],
            {"source-1": {"source_key": "x", "group": "group-a"}},
            metadata_for(group="-group"),
            metadata_for(timestamp=True),
        ]
        for metadata in bad_metas:
            with self.subTest(metadata=metadata), self.assertRaises(ValueError):
                lookup_provider.make_lookup(metadata, self.source, None, None)

        lookup = self.build()
        bad_requests = [
            ("shell", "source-1", "消防设备"),
            ("search_tasks", "unknown-source", "消防设备"),
            ("search_tasks", "source-1", ""),
            ("search_tasks", "source-1", " 消防设备"),
            ("search_tasks", "source-1", "-rf"),
            ("search_tasks", "source-1", "--query"),
            ("search_tasks", "source-1", "a/b"),
            ("search_tasks", "source-1", "消防\n设备"),
            ("search_tasks", "source-1", "x" * 61),
            ("get_work_context", "source-1", "../../secret"),
        ]
        for request in bad_requests:
            with self.subTest(request=request), self.assertRaises(ValueError):
                lookup(*request)

    def test_history_same_group_window_redaction_attachment_and_limits(self):
        rows = [
            {
                "messageId": "msg-old",
                "conversationId": "group-a",
                "createTime": iso(ANCHOR - 10 * 24 * 60 * 60 * 1000),
                "senderId": "other-secret-id",
                "msgType": "text",
                "text": "十天前消防设备检查 电话13800138000 a@b.com https://x.test token=abc",
            },
            {
                "messageId": "msg-near",
                "conversationId": "group-a",
                "createTime": iso(ANCHOR - 2 * 24 * 60 * 60 * 1000),
                "senderId": "self-secret-id",
                "msgType": "text",
                "text": "我发的消防设备说明",
            },
            {
                "messageId": "msg-file",
                "conversationId": "group-a",
                "createTime": iso(ANCHOR - 24 * 60 * 60 * 1000),
                "senderId": "other-secret-id",
                "msgType": "file",
                "text": "消防设备 附件正文不应读取",
                "resourceRefs": [{"id": "ref-secret"}],
            },
        ]
        fixture = HistoryFixture(rows)
        metadata = metadata_for()
        lookup = self.build(metadata=metadata)
        with patch.object(autocreate_sources, "_dependencies", side_effect=fixture.fake_dependencies), \
             patch.object(autocreate_sources, "_read_history", side_effect=fixture.fake_read_history):
            result = lookup("search_messages", "source-1", "消防设备")
            context = lookup("get_context", "source-1", "消防设备")
        self.assertEqual(len(fixture.calls), 1)  # cached across both tools
        group, start_ms, end_ms = fixture.calls[0]
        self.assertEqual(group, "group-a")
        self.assertEqual(end_ms, ANCHOR)
        self.assertEqual(end_ms - start_ms, 14 * 24 * 60 * 60 * 1000)
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0]["time"], ANCHOR - 2 * 24 * 60 * 60 * 1000)
        self.assertEqual(result[0]["sender"], "本人")
        self.assertEqual(result[1]["sender"], "其他成员")
        self.assertEqual(len(context), 3)
        all_json = json.dumps(result + context, ensure_ascii=False)
        for secret in ("self-secret-id", "other-secret-id", "group-a", "msg-old",
                       "13800138000", "a@b.com", "x.test", "abc", "附件正文不应读取"):
            self.assertNotIn(secret, all_json)
        self.assertIn("[电话]", all_json)
        self.assertIn("[邮箱]", all_json)
        self.assertIn("附件内容未读取", all_json)

        wrong_group = HistoryFixture([{
            "messageId": "msg-other",
            "conversationId": "group-b",
            "createTime": iso(ANCHOR - 1000),
            "senderId": "other-secret-id",
            "msgType": "text",
            "text": "消防设备 其他群不可读",
        }])
        fresh_lookup = self.build(metadata=metadata)
        with patch.object(autocreate_sources, "_dependencies", side_effect=wrong_group.fake_dependencies), \
             patch.object(autocreate_sources, "_read_history", side_effect=wrong_group.fake_read_history):
            with self.assertRaises(lookup_provider.LookupUnavailable):
                fresh_lookup("search_messages", "source-1", "消防设备")

    def test_history_failure_incomplete_and_scope_change_are_not_empty(self):
        lookup = self.build()
        with patch.object(autocreate_sources, "_dependencies", return_value=()):
            with patch.object(autocreate_sources, "_read_history",
                              side_effect=ValueError("history incomplete")):
                with self.assertRaises(lookup_provider.LookupIncomplete):
                    lookup("search_messages", "source-1", "消防")
            with patch.object(autocreate_sources, "_read_history",
                              side_effect=ValueError("command failed")):
                with self.assertRaises(lookup_provider.LookupUnavailable):
                    lookup("get_context", "source-1", "消防")

        class ChangingSource(FakeSource):
            def __init__(self):
                super().__init__("scope-a")
                self.values = iter(["scope-a", "scope-b"])

            def scope(self):
                return next(self.values)

        fixture = HistoryFixture([])
        changing = ChangingSource()
        lookup = self.build(source=changing)
        with patch.object(autocreate_sources, "_dependencies", side_effect=fixture.fake_dependencies), \
             patch.object(autocreate_sources, "_read_history", side_effect=fixture.fake_read_history):
            with self.assertRaises(lookup_provider.LookupUnavailable):
                lookup("get_context", "source-1", "消防")

    def test_history_call_budget_is_bounded(self):
        fixture = HistoryFixture([])
        metadata = {}
        for index in range(10):
            metadata.update(metadata_for(
                mid=f"msg-{index}",
                timestamp=ANCHOR + index * 1000,
                source_id=f"source-{index}",
            ))
        lookup = self.build(metadata=metadata)
        with patch.object(autocreate_sources, "_dependencies", side_effect=fixture.fake_dependencies), \
             patch.object(autocreate_sources, "_read_history", side_effect=fixture.fake_read_history):
            for index in range(lookup_provider.MAX_HISTORY_CALLS):
                self.assertEqual(lookup("get_context", f"source-{index}", "消防"), [])
            with self.assertRaises(lookup_provider.LookupUnavailable):
                lookup("get_context", "source-8", "消防")
        self.assertEqual(len(fixture.calls), lookup_provider.MAX_HISTORY_CALLS)

    def test_search_tasks_maps_redacts_bounds_and_fails_explicitly(self):
        class Dws:
            def __init__(self, rows=None, error=None):
                self.rows = rows or []
                self.error = error
                self.queries = []

            def search_todos(self, query):
                self.queries.append(query)
                if self.error:
                    raise self.error
                return self.rows

        rows = [
            {"task_id": f"task-{i}", "title": f"检查消防设备 {i} 电话13800138000",
             "done": i % 2 == 0}
            for i in range(30)
        ]
        dws = Dws(rows)
        lookup = self.build(dws=dws)
        result = lookup("search_tasks", "source-1", "消防设备")
        self.assertEqual(dws.queries, ["消防设备"])
        self.assertEqual(len(result), lookup_provider.MAX_ITEMS)
        self.assertEqual(result[0], {"title": "检查消防设备 0 电话[电话]", "status": "已完成"})
        self.assertEqual(result[1]["status"], "未完成")
        self.assertLessEqual(len(json.dumps(result, ensure_ascii=False)), lookup_provider.MAX_RESULT_CHARS)

        failing = self.build(dws=Dws(error=RuntimeError("secret failure detail")))
        with self.assertRaises(lookup_provider.LookupUnavailable):
            failing("search_tasks", "source-1", "消防设备")
        malformed = self.build(dws=Dws(rows=[{"title": "消防", "done": "no"}]))
        with self.assertRaises(lookup_provider.LookupUnavailable):
            malformed("search_tasks", "source-1", "消防")
        with self.assertRaises(lookup_provider.LookupUnavailable):
            self.build(dws=None)("search_tasks", "source-1", "消防")

    def test_search_cases_requires_case_id_redacts_and_limits(self):
        class Store:
            def __init__(self, rows=None, error=None):
                self.rows = rows if rows is not None else []
                self.error = error
                self.queries = []

            def search(self, query):
                self.queries.append(query)
                if self.error:
                    raise self.error
                return self.rows

        rows = [
            {"case_id": f"case-{i}", "title": f"消防设备 {i} 13800138000",
             "status": "open", "owner_token": "secret", "nested": {"x": 1}}
            for i in range(30)
        ]
        store = Store(rows)
        lookup = self.build(store=store)
        result = lookup("search_cases", "source-1", "消防设备")
        self.assertEqual(store.queries, ["消防设备"])
        self.assertEqual(len(result), lookup_provider.MAX_ITEMS)
        self.assertEqual(result[0]["case_id"], "case-0")
        self.assertEqual(result[0]["title"], "消防设备 0 [电话]")
        self.assertEqual(result[0]["status"], "open")
        self.assertNotIn("owner_token", result[0])
        self.assertNotIn("nested", result[0])
        self.assertNotIn("13800138000", json.dumps(result, ensure_ascii=False))

        for bad_rows in (
            [{"title": "缺 case_id"}],
            [{"case_id": ""}],
            [{"case_id": "case-1"}, {"case_id": "case-1"}, {"case_id": "case-2"}],
        ):
            if len(bad_rows) == 3:
                deduped = self.build(store=Store(bad_rows))("search_cases", "source-1", "消防")
                self.assertEqual([row["case_id"] for row in deduped], ["case-1", "case-2"])
                continue
            with self.subTest(bad_rows=bad_rows):
                with self.assertRaises(lookup_provider.LookupUnavailable):
                    self.build(store=Store(bad_rows))("search_cases", "source-1", "消防")
        with self.assertRaises(lookup_provider.LookupUnavailable):
            self.build(store=Store(error=RuntimeError("db failed")))(
                "search_cases", "source-1", "消防")
        with self.assertRaises(lookup_provider.LookupUnavailable):
            self.build(store=Store(rows={"case_id": "x"}))("search_cases", "source-1", "消防")

    def test_get_work_context_fixed_whitelist_redaction_and_missing(self):
        lookup = self.build()
        with tempfile.TemporaryDirectory() as tmp:
            fixtures = []
            contents = (
                ("工作研判规则", "本人是示例工班长；明确责任范围优先。\n\n## 调用边界\n旧接口 decide(messages, lookup, ask=None) 默认 Pi 不应重新注入"),
                ("示例工班组织与工作关系图", "示例工班由示例成员、负责人和上级职责构成；上级任务不自动转嫁工班。"),
                ("示例工班派单、轮换与交接规范", "派单、轮换和交接遵循固定职责边界。"),
            )
            for index, (title, content) in enumerate(contents):
                path = Path(tmp) / f"background-{index}.md"
                path.write_text(content, encoding="utf-8")
                fixtures.append((title, str(path)))
            with patch.object(lookup_provider, "WORK_CONTEXT_FILES", tuple(fixtures)):
                rows = lookup("get_work_context", "source-1", "消防")
            self.assertEqual(len(rows), 3)
            self.assertTrue(all(row["source"] == "获批职责背景" for row in rows))
            text = "\n".join(row["text"] for row in rows)
            self.assertIn("本人是示例工班长", text)
            self.assertIn("示例成员", text)
            self.assertNotIn("示例用户", text)
            self.assertNotIn("/PATH/TO/CONFIGURE/", text)
            self.assertNotIn("## 调用边界", text)
            self.assertNotIn("decide(messages", text)
            self.assertNotIn("默认 Pi", text)
            self.assertLessEqual(len(json.dumps(rows, ensure_ascii=False)), lookup_provider.MAX_RESULT_CHARS)

            one = Path(tmp) / "one.md"
            one.write_text("示例工班长 示例用户", encoding="utf-8")
            missing = Path(tmp) / "missing.md"
            with patch.object(lookup_provider, "WORK_CONTEXT_FILES",
                              (("存在", str(one)), ("缺失", str(missing)))):
                with self.assertRaises(lookup_provider.LookupIncomplete):
                    lookup("get_work_context", "source-1", "消防")
            with patch.object(lookup_provider, "WORK_CONTEXT_FILES",
                              (("缺失", str(missing)),)):
                with self.assertRaises(lookup_provider.LookupUnavailable):
                    lookup("get_work_context", "source-1", "消防")

    def test_get_work_context_query_prefers_relevant_paragraph_and_cuts_legacy_boundary(self):
        with tempfile.TemporaryDirectory() as tmp:
            background = Path(tmp) / "background.md"
            header = "固定头部无关内容 " + ("说明内容 " * 800)
            background.write_text(
                header + "\n\n"
                + "消防活动由示例成员组织反馈 联系电话13800138000 资料 /var/private/file.md\n\n"
                + "## 调用边界\n旧接口 decide(messages, lookup, ask=None) 默认 Pi 不应重新注入",
                encoding="utf-8",
            )
            lookup = self.build()
            with patch.object(lookup_provider, "WORK_CONTEXT_FILES",
                              (("测试背景", str(background)),)):
                rows = lookup("get_work_context", "source-1", "消防")
                fallback = lookup("get_work_context", "source-1", "不存在的主题")
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["source"], "获批职责背景")
            self.assertEqual(rows[0]["title"], "测试背景")
            text = rows[0]["text"]
            self.assertIn("消防活动由示例成员组织反馈", text)
            self.assertNotIn("固定头部无关内容", text)
            self.assertIn("[电话]", text)
            self.assertIn("[路径]", text)
            self.assertNotIn("13800138000", text)
            self.assertNotIn("/var/", text)
            self.assertNotIn("## 调用边界", text)
            self.assertNotIn("decide(messages", text)
            self.assertNotIn("默认 Pi", text)
            self.assertLessEqual(len(text), lookup_provider.MAX_BACKGROUND_CHARS)
            self.assertLessEqual(
                len(json.dumps(rows, ensure_ascii=False)),
                lookup_provider.MAX_RESULT_CHARS,
            )
            self.assertIn("固定头部无关内容", fallback[0]["text"])
            self.assertNotIn("## 调用边界", fallback[0]["text"])
            self.assertLessEqual(
                len(fallback[0]["text"]), lookup_provider.MAX_BACKGROUND_CHARS
            )

    def test_results_fit_agent_limits_even_with_many_long_messages(self):
        rows = [
            {
                "messageId": f"msg-{i}",
                "conversationId": "group-a",
                "createTime": iso(ANCHOR - (i + 1) * 1000),
                "senderId": "other-secret-id",
                "msgType": "text",
                "text": "消防设备 " + ("很长的内容 " * 400),
            }
            for i in range(100)
        ]
        fixture = HistoryFixture(rows)
        lookup = self.build()
        with patch.object(autocreate_sources, "_dependencies", side_effect=fixture.fake_dependencies), \
             patch.object(autocreate_sources, "_read_history", side_effect=fixture.fake_read_history):
            result = lookup("search_messages", "source-1", "消防设备")
        self.assertTrue(result)
        self.assertLessEqual(len(result), 100)
        self.assertLessEqual(len(result), lookup_provider.MAX_ITEMS)
        self.assertLessEqual(len(json.dumps(result, ensure_ascii=False)), 20000)
        self.assertTrue(all(isinstance(row, dict) for row in result))


if __name__ == "__main__":
    unittest.main()
