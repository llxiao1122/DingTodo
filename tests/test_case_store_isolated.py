import json
import os
import sqlite3
import stat
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from integrations.case_store import CaseStore


SOURCE_KEY = 'src-' + 'a' * 64


def suggestion(op, action='', why='理由', evidence=None, item=None, **extra):
    if item is None and action:
        item = {'action': action, 'done_when': '完成事项', 'due': None}
    payload = {
        'op': op,
        'id': None,
        'item': item if op in ('add', 'update') else None,
        'why': why,
        'evidence': evidence or [['source-a', '消息原文']],
    }
    payload.update(extra)
    return payload


def make_batch(suggestions, *, start=1000, end=2000, relations=None,
               autocreate=None, source_ids=None, sources=None):
    batch = {
        'start': start,
        'end': end,
        'snapshot': {'me': '本人', 'items': {},
                     'sources': sources if sources is not None else {'source-a': '消息原文'}},
        'item_ids': {},
        'source_ids': source_ids if source_ids is not None else {'source-a': SOURCE_KEY},
        'suggestions': suggestions,
    }
    if autocreate is not None:
        batch['autocreate'] = autocreate
    if relations is not None:
        batch['relations'] = relations
    return batch


class CaseStoreIsolatedTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.directory = self.root / 'store'
        self.store = CaseStore(self.directory, 'scope-a')

    def test_add_search_redaction_associations_and_permissions(self):
        sensitive = '电话13800138000 邮箱a@b.com https://example.test/x token=secret123'
        batch = make_batch(
            [
                suggestion(
                    'add', action='请核实消防设备 msgSecret123456 ' + sensitive,
                    why='本人要求核实 task-raw-999 ' + sensitive,
                    evidence=[['source-a', '请核实消防设备 ' + sensitive]],
                    done_when='完成核实 ' + sensitive, due='明天'),
                suggestion('ignore', why='仅知悉 msgSecret123456'),
                suggestion('question', why='是否需要复核 13800138000'),
            ],
            autocreate=[
                {'status': 'verified', 'task_id': 'task-raw-999'},
                {'status': 'suggestion'},
                {'status': 'suggestion'},
            ],
        )
        summary = self.store.record(batch)
        self.assertTrue(summary['ok'])
        self.assertEqual(summary['cases_created'], 1)
        results = self.store.search('消防')
        self.assertEqual(len(results), 1)
        case = results[0]
        self.assertTrue(case['case_id'].startswith('case-'))
        self.assertEqual(case['status'], 'open')
        self.assertTrue(case['todo_verified'])
        self.assertEqual(case['source_count'], 1)
        self.assertTrue(case['timeline'])
        self.assertTrue(any(event['type'] == 'todo_verified' for event in case['timeline']))
        rendered = json.dumps(results, ensure_ascii=False)
        for secret in ('13800138000', 'a@b.com', 'example.test', 'secret123',
                       'msgSecret123456', 'task-raw-999', 'source-a', SOURCE_KEY,
                       'scope-a'):
            self.assertNotIn(secret, rendered)
        self.assertIn('[电话]', rendered)
        self.assertIn('[邮箱]', rendered)
        self.assertIn('[链接]', rendered)
        self.assertIn('[凭据]', rendered)
        self.assertIn('[标识]', rendered)
        self.assertEqual(self.store.search('13800138000'), [])
        raw_db = (self.directory / 'cases.sqlite').read_bytes()
        self.assertNotIn(b'task-raw-999', raw_db)
        self.assertNotIn('13800138000'.encode(), raw_db)
        self.assertEqual(stat.S_IMODE(self.directory.stat().st_mode), 0o700)
        self.assertEqual(stat.S_IMODE((self.directory / 'cases.sqlite').stat().st_mode), 0o600)
        self.assertEqual(os.stat(self.directory).st_mode & 0o077, 0)

    def test_idempotent_replay_and_no_title_auto_merge(self):
        first = make_batch([suggestion('add', action='检查消防设备')],
                           start=1000, end=2000)
        created = self.store.record(first)
        replay = self.store.record(first)
        self.assertTrue(replay['replayed'])
        self.assertEqual(replay['cases_created'], 0)
        self.assertEqual(len(self.store.search('消防')), 1)

        second = make_batch(
            [suggestion('add', action='检查消防设备', evidence=[['source-b', '另一条消息']])],
            start=2000, end=3000,
            sources={'source-b': '另一条消息'},
            source_ids={'source-b': 'src-' + 'b' * 64},
        )
        self.store.record(second)
        results = self.store.search('消防')
        self.assertEqual(len(results), 2)
        ids = {item['case_id'] for item in results}
        self.assertEqual(len(ids), 2)
        self.assertIn(created['case_ids'][0], ids)
        third = make_batch(
            [
                suggestion('add', action='相同标题', evidence=[['source-c', '消息一']]),
                suggestion('add', action='相同标题', evidence=[['source-d', '消息二']]),
            ],
            start=3000, end=4000,
            sources={'source-c': '消息一', 'source-d': '消息二'},
            source_ids={'source-c': 'src-' + 'c' * 64, 'source-d': 'src-' + 'd' * 64},
        )
        self.store.record(third)
        self.assertEqual(len(self.store.search('相同标题')), 2)

    def test_unverified_todo_not_linked_and_legacy_fallbacks(self):
        batch = make_batch(
            [{'op': 'add', 'id': None, 'item': None, 'action': '旧格式事项',
              'why': '旧格式理由', 'done_when': '完成旧格式', 'due': '周五',
              'evidence': [['source-a', '旧格式引文']]}],
            autocreate=[{'status': 'unverified', 'task_id': 'raw-unverified-id'}],
            sources={'source-a': '旧格式引文'},
            source_ids={},
        )
        self.store.record(batch)
        result = self.store.search('旧格式')[0]
        self.assertFalse(result['todo_verified'])
        self.assertEqual(result['done_when'], '完成旧格式')
        self.assertEqual(result['due'], '周五')
        conn = sqlite3.connect(self.directory / 'cases.sqlite')
        try:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM case_todos').fetchone()[0], 0)
        finally:
            conn.close()

    def test_relations_judgments_events_and_close_is_only_suggestion(self):
        base = make_batch([suggestion('add', action='检查消防设备')], start=1000, end=2000)
        case_id = self.store.record(base)['case_ids'][0]
        relation_batch = make_batch(
            [
                suggestion('update', action='复核消防设备', why='更新动作',
                           evidence=[['source-b', '请复核消防设备']],
                           item={'action': '复核消防设备', 'done_when': '完成复核', 'due': None}),
                suggestion('question', why='已开始 13800138000',
                           evidence=[['source-b', '已开始']], item=None),
                suggestion('close', why='疑似完成', evidence=[['source-b', '已完成']], item=None),
                suggestion('question', why='是否需要验收', evidence=[['source-b', '是否验收']], item=None),
                suggestion('ignore', why='仅知悉', evidence=[['source-b', '知悉']], item=None),
                {
                    'op': 'link', 'id': None, 'item': None, 'why': '旧格式关联',
                    'action': '确认旧格式动作',
                    'evidence': [['source-b', '关联']],
                },
            ],
            start=2000, end=3000,
            sources={'source-b': '关联消息'},
            source_ids={'source-b': 'src-' + 'b' * 64},
            relations=[
                {'index': 0, 'op': 'update', 'case_id': case_id},
                {'index': 1, 'op': 'progress', 'case_id': case_id},
                {'index': 2, 'op': 'close', 'case_id': case_id},
                {'index': 3, 'op': 'link', 'case_id': case_id},
            ],
        )
        summary = self.store.record(relation_batch)
        self.assertEqual(summary['cases_created'], 0)
        self.assertEqual(summary['relations'], 4)
        result = self.store.search('复核')[0]
        self.assertEqual(result['case_id'], case_id)
        self.assertEqual(result['action'], '复核消防设备')
        self.assertEqual(result['status'], 'in_progress')
        self.assertNotEqual(result['status'], 'closed')
        types = [event['type'] for event in result['timeline']]
        self.assertIn('update', types)
        self.assertIn('progress', types)
        self.assertIn('close_suggested', types)
        self.assertIn('link', types)
        self.assertNotIn('13800138000', json.dumps(result, ensure_ascii=False))

        conn = sqlite3.connect(self.directory / 'cases.sqlite')
        try:
            judgments = conn.execute(
                'SELECT suggestion_index, op, why FROM judgments ORDER BY rowid').fetchall()
            ops = [row[1] for row in judgments]
            self.assertEqual(ops.count('ignore'), 1)
            self.assertEqual(ops.count('question'), 3)
            legacy = [row for row in judgments if row[0] == 5][0]
            self.assertEqual(legacy[1], 'question')
            self.assertIn('确认旧格式动作', legacy[2])
            relation_ops = [row[0] for row in conn.execute(
                'SELECT op FROM relations ORDER BY op').fetchall()]
            self.assertEqual(sorted(relation_ops), ['close', 'link', 'progress', 'update'])
            events_before = conn.execute('SELECT COUNT(*) FROM events').fetchone()[0]
            relations_before = conn.execute('SELECT COUNT(*) FROM relations').fetchone()[0]
        finally:
            conn.close()
        replay = self.store.record(relation_batch)
        self.assertTrue(replay['replayed'])
        conn = sqlite3.connect(self.directory / 'cases.sqlite')
        try:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM events').fetchone()[0], events_before)
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM relations').fetchone()[0], relations_before)
        finally:
            conn.close()

        close_only = make_batch(
            [suggestion('add', action='待关闭事项')], start=3000, end=4000)
        close_case = self.store.record(close_only)['case_ids'][0]
        close_batch = make_batch(
            [suggestion('close', why='建议关闭', item=None)],
            start=4000, end=5000,
            relations=[{'index': 0, 'op': 'close', 'case_id': close_case}],
        )
        self.store.record(close_batch)
        closed_result = self.store.search('待关闭')[0]
        self.assertEqual(closed_result['status'], 'open')
        self.assertTrue(any(event['type'] == 'close_suggested'
                            for event in closed_result['timeline']))

    def test_invalid_batch_rolls_back_all_changes(self):
        base = make_batch([suggestion('add', action='已有事项')], start=1000, end=2000)
        case_id = self.store.record(base)['case_ids'][0]
        with self.assertRaises(ValueError):
            self.store.record(make_batch(
                [suggestion('add', action='不应出现')],
                start=2000, end=3000,
                relations=[{'index': 0, 'op': 'link', 'case_id': 'case-missing'}],
            ))
        self.assertEqual(self.store.search('不应出现'), [])
        self.assertEqual(len(self.store.search('已有事项')), 1)
        with self.assertRaises(ValueError):
            self.store.record(make_batch(
                [suggestion('add', action='不应出现二', evidence=[['unknown', '引文']])],
                start=3000, end=4000,
            ))
        self.assertEqual(self.store.search('不应出现二'), [])
        conn = sqlite3.connect(self.directory / 'cases.sqlite')
        try:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM cases').fetchone()[0], 1)
            self.assertEqual(conn.execute(
                'SELECT COUNT(*) FROM events WHERE case_id = ?', (case_id,)).fetchone()[0], 1)
        finally:
            conn.close()

    def test_scope_isolation_and_cross_scope_relation_rejected(self):
        case_id = self.store.record(
            make_batch([suggestion('add', action='范围甲事项')]))['case_ids'][0]
        other = CaseStore(self.directory, 'scope-b')
        self.assertEqual(other.search('范围甲'), [])
        with self.assertRaises(ValueError):
            other.record(make_batch(
                [suggestion('question', why='跨范围关联', item=None)],
                start=2000, end=3000,
                relations=[{'index': 0, 'op': 'link', 'case_id': case_id}],
            ))
        other.record(make_batch([suggestion('add', action='范围乙事项')],
                                start=2000, end=3000))
        self.assertEqual(len(self.store.search('范围甲')), 1)
        self.assertEqual(self.store.search('范围乙'), [])
        self.assertEqual(len(other.search('范围乙')), 1)
        self.assertEqual(other.search('范围甲'), [])

    def test_search_limits_validation_and_private_directory_rejection(self):
        for i in range(25):
            self.store.record(make_batch(
                [suggestion('add', action=f'批量事项{i:02d}')],
                start=1000 + i * 10, end=2000 + i * 10,
            ))
        default_results = self.store.search('批量事项')
        self.assertEqual(len(default_results), 20)
        self.assertEqual(len(self.store.search('批量事项', limit=100)), 25)
        self.assertEqual(len(self.store.search('批量事项', limit=50)), 25)
        for bad in ('', '   ', 'a' * 101, '换\n行'):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.store.search(bad)
        for bad in (None, 1, [], True):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.store.search(bad)
        with self.assertRaises(ValueError):
            self.store.search('批量事项', limit=True)
        insecure = self.root / 'insecure'
        insecure.mkdir(mode=0o755)
        os.chmod(insecure, 0o755)
        with self.assertRaises(ValueError):
            CaseStore(insecure, 'scope-a')
        symlink = self.root / 'link'
        symlink.symlink_to(self.directory, target_is_directory=True)
        with self.assertRaises(ValueError):
            CaseStore(symlink, 'scope-a')


if __name__ == '__main__':
    unittest.main()
