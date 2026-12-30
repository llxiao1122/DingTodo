import os
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'vendor'))

from integrations.runtime import db, dws, groups, query


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection
        self.current = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, params=()):
        self.connection.sql.append((sql, tuple(params)))
        self.current = self.connection.results.pop(0)

    def fetchone(self):
        if isinstance(self.current, dict):
            return self.current
        return self.current[0] if self.current else None

    def fetchall(self):
        if isinstance(self.current, dict):
            return [self.current]
        return list(self.current)


class FakeConnection:
    def __init__(self, results):
        self.results = list(results)
        self.sql = []
        self.closed = False

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        self.closed = True


class RuntimeIsolationTest(unittest.TestCase):
    def test_vendored_pymysql_and_no_dingtodo_modules(self):
        root_text = str(ROOT)
        code = (
            f"import sys; sys.path.insert(0, {root_text!r}); "
            "import integrations.direct_sources as s; s._dependencies(); "
            "import pymysql, integrations.runtime.db as d, integrations.runtime.dws as w; "
            "bad=[m for m,f in sys.modules.items() if getattr(f,'__file__',None) and "
            "('/PATH/TO/CONFIGURE/old-app' in str(f.__file__) or '/PATH/TO/CONFIGURE/old-workspace' in str(f.__file__))]; "
            "assert not bad, bad; "
            f"assert str(pymysql.__file__).startswith({(root_text + '/vendor/')!r}); "
            "print('ok')"
        )
        result = subprocess.run(['/usr/bin/python3', '-I', '-B', '-c', code],
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), 'ok')

    def test_db_env_only_and_local_guard(self):
        local = {'WORK_DB_HOST': '127.0.0.1', 'WORK_DB_USER': 'test',
                 'WORK_DB_PASSWORD': 'x', 'WORK_DB_DATABASE': 'work_local',
                 'WORK_DB_ALLOW_LOCAL': '1'}
        with patch.dict(os.environ, local, clear=True):
            self.assertEqual(db.db_config()['database'], 'work_local')
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ValueError):
                db.db_config()
        for change in ({'WORK_DB_DATABASE': 'other_local'},
                       {'WORK_DB_HOST': 'db.example.com'},
                       {'WORK_DB_ALLOW_LOCAL': '0'}):
            with self.subTest(change=change), patch.dict(os.environ, local | change, clear=True):
                with self.assertRaises(ValueError):
                    db.db_config()

    def test_query_views_are_select_only_and_shaped(self):
        env = {'WORK_DB_HOST': 'localhost', 'WORK_DB_USER': 'test',
               'WORK_DB_DATABASE': 'work_local', 'WORK_DB_ALLOW_LOCAL': '1'}
        group_rows = [{'id': 1, 'group_name': '合成群', 'conversation_id': 'group-a', 'purpose': 'todo_scan'}]
        results = [
            group_rows, [], [], [], [],
            {'matched_count': 1},
            [{'id': 4, 'title': '检查消防设备', 'detail': '', 'due_date': None,
              'status': '待办', 'created_at': '2026-01-01 00:00:00',
              'updated_at': '2026-01-01 00:00:00', 'task_key': 'k'}],
        ]
        conn = FakeConnection(results)
        with patch.dict(os.environ, env, clear=True), patch.object(query, 'connect', return_value=conn):
            runtime = query.WorkQueryAdapter().query({'view': 'runtime_config'})
            self.assertEqual(runtime['config']['config_group'], group_rows)
            self.assertEqual(groups.configured_group_ids(runtime), ('group-a',))
            result = query.WorkQueryAdapter().query({'view': 'open_todos', 'query': '检查消防设备', 'limit': 10})
        self.assertEqual(result['rows'][0]['id'], 4)
        self.assertIs(result['has_more'], False)
        self.assertTrue(conn.closed)
        self.assertTrue(all(sql.lstrip().upper().startswith('SELECT') for sql, _ in conn.sql))
        self.assertIn('INSTR(title,%s)>0', conn.sql[-1][0])
        self.assertIn('检查消防设备', conn.sql[-1][1])
        with self.assertRaises(ValueError):
            query.WorkQueryAdapter().query({'view': 'actions'})

    def test_group_scope_fails_closed(self):
        self.assertEqual(groups.configured_group_ids({'config': {'config_group': [
            {'conversation_id': 'a', 'purpose': 'todo_scan'},
            {'conversation_id': 'b', 'purpose': 'other'}]}}), ('a',))
        bad_payloads = [
            None,
            {'config': {}},
            {'config': {'config_group': ['bad']}},
            {'config': {'config_group': [{'conversation_id': 'a', 'purpose': 'other'}]}},
            {'config': {'config_group': [{'conversation_id': '', 'purpose': 'todo_scan'}]}},
            {'config': {'config_group': [{'conversation_id': 'a', 'purpose': 'todo_scan'},
                                         {'conversation_id': 'a', 'purpose': 'todo_scan'}]}},
        ]
        for payload in bad_payloads:
            with self.subTest(payload=payload), self.assertRaises(groups.ScopeError):
                groups.configured_group_ids(payload)
        class Broken:
            def query(self, request):
                raise RuntimeError('boom')
        with self.assertRaises(groups.ScopeError):
            groups.load_configured_group_ids(Broken())

    def test_dws_client_identity_and_read_only_surface(self):
        payload = {'result': [{'orgEmployeeModel': {'orgUserName': '示例用户', 'userId': 'u-1'}}]}
        with patch.object(dws, 'run_dws_json', return_value=payload) as run:
            self.assertEqual(dws.DwsClient().get_self(), {'name': '示例用户', 'user_id': 'u-1'})
        self.assertEqual(run.call_args.args[0], ['contact', 'user', 'get-self'])
        self.assertFalse(hasattr(dws.DwsClient, 'create_task'))
        self.assertFalse(any('create' in name.lower() for name in dir(dws.DwsClient)))
        with patch.object(dws, 'run_dws_json', return_value=[]):
            with self.assertRaises(dws.DwsError):
                dws.DwsClient().get_self()

    def test_reader_resumes_pages_offline(self):
        rows = [
            {'complete': False, 'hasMore': True, 'nextPageToken': 'next', 'stopReason': 'page_limit',
             'failedCount': 0, 'messages': [{'messageId': 'a', 'conversationId': 'group-a'}]},
            {'complete': True, 'hasMore': False, 'failedCount': 0,
             'messages': [{'messageId': 'b', 'conversationId': 'group-a'}]},
        ]
        with patch.object(dws, 'run_dws_json', side_effect=rows) as run:
            page = dws.DingTalkReader()._read_history(['chat', '+chat-messages', '--format', 'json'])
        self.assertEqual([m['messageId'] for m in page['messages']], ['a', 'b'])
        self.assertIn('--page-token', run.call_args_list[1].args[0])
        self.assertIn('next', run.call_args_list[1].args[0])
        self.assertTrue(callable(run.call_args_list[0].kwargs['accept_partial_history']))
        self.assertTrue(dws.is_complete_ledger({'complete': True, 'hasMore': False}))
        self.assertFalse(dws.is_complete_ledger({'complete': True, 'hasMore': True}))
        self.assertFalse(dws.is_complete_ledger({'complete': True, 'hasMore': False, 'failures': ['x']}))

    def test_reader_rejects_incomplete_or_conflicting_pages(self):
        stale = {'complete': True, 'hasMore': False, 'nextPageToken': 'stale', 'messages': []}
        with patch.object(dws, 'run_dws_json', return_value=stale):
            with self.assertRaises(dws.DwsReadError):
                dws.DingTalkReader()._read_history(['chat', '+chat-messages'])
        stopped = {'complete': False, 'hasMore': True, 'stopReason': 'error', 'messages': []}
        with patch.object(dws, 'run_dws_json', return_value=stopped):
            result = dws.DingTalkReader()._read_history(['chat', '+chat-messages'])
        self.assertNotIn('nextPageToken', result)
        self.assertFalse(dws.is_complete_ledger(result))
        conflicting = {'complete': False, 'hasMore': True, 'nextPageToken': 'next', 'stopReason': 'page_limit',
                       'messages': [{'messageId': 'a', 'text': 'one'}, {'messageId': 'a', 'text': 'two'}]}
        with patch.object(dws, 'run_dws_json', return_value=conflicting):
            with self.assertRaises(dws.DwsReadError):
                dws.DingTalkReader()._read_history(['chat', '+chat-messages'])


if __name__ == '__main__':
    unittest.main()
