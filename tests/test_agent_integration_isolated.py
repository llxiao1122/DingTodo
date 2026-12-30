import json
import tempfile
import types
import unittest
from unittest.mock import patch

from integrations import autocreate, direct_readonly
from test_autocreate_isolated import FakeSource, bundle_for


class FakeStore:
    rows = {}

    def __init__(self, directory, scope_hash):
        self.rows = self.__class__.rows

    def record(self, batch):
        self.rows[(batch['start'], batch['end'])] = batch

    def search(self, query):
        return [{'case_id': 'case-1'}] if self.rows else []


class FakeDws:
    def __init__(self):
        self.creates = []

    def verify_create_gate(self):
        pass

    def search_todos(self, title):
        return []

    def create_todo(self, title, executor_id, **kwargs):
        self.creates.append((title, executor_id))
        return {'task_id': 'task-1'}

    def get_todo(self, task_id):
        return {'task_id': task_id, 'title': self.creates[-1][0], 'done': False,
                'executor_ids': ['self-user-1']}


class IntegrationTest(unittest.TestCase):
    def setUp(self):
        FakeStore.rows = {}
        self.source = FakeSource()
        self.dws = FakeDws()
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.responses = []
        self.calls = []
        def make_lookup(metadata, source, dws, store):
            def lookup(tool, source_id, query):
                self.calls.append((tool, source_id, query))
                return store.search(query) if tool == 'search_cases' else []
            return lookup
        modules = {'integrations.case_store': types.SimpleNamespace(CaseStore=FakeStore),
                   'integrations.lookup_provider': types.SimpleNamespace(make_lookup=make_lookup)}
        self.module_patch = patch.dict('sys.modules', modules)
        self.module_patch.start()
        self.addCleanup(self.module_patch.stop)
        original = direct_readonly.ask_candidate
        def candidate(snapshot, *, lookup):
            return original(snapshot, lookup=lookup, model_ask=lambda prompt: json.dumps(self.responses.pop(0), ensure_ascii=False))
        self.candidate_patch = patch.object(direct_readonly, 'ask_candidate', candidate)
        self.candidate_patch.start()
        self.addCleanup(self.candidate_patch.stop)
        autocreate.run(self.temp.name, source=self.source, dws=self.dws, now=1)

    def run_message(self, msgid, text, now):
        self.source.bundle = bundle_for([{'message_id': msgid, 'text': text}])
        return autocreate.run(self.temp.name, source=self.source, dws=self.dws, now=now)

    def test_direct_create_then_recalled_progress_and_replay(self):
        text = '请本人检查消防设备'
        bundle = bundle_for([{'message_id': 'one', 'text': text}])
        alias = next(iter(bundle['snapshot']['sources']))
        self.responses = [{'type': 'final', 'suggestions': [{'op': 'add', 'action': '检查消防设备',
                          'done_when': '检查完成', 'due': None, 'why': '明确指派', 'evidence': [[alias, text]]}]}]
        self.run_message('one', text, 2)
        self.assertEqual(self.dws.creates, [('检查消防设备', 'self-user-1')])
        text2 = '消防设备检查已有进展'
        alias2 = next(iter(bundle_for([{'message_id': 'two', 'text': text2}])['snapshot']['sources']))
        self.responses = [{'type': 'lookup', 'tool': 'search_cases', 'source_id': alias2, 'query': '消防设备'},
                          {'type': 'final', 'suggestions': [{'op': 'progress', 'case_id': 'case-1',
                           'action': '检查进展', 'why': '同一事项', 'evidence': [[alias2, text2]]}]}]
        self.run_message('two', text2, 3)
        batch = FakeStore.rows[(2, 3)]
        self.assertEqual(batch['relations'], [{'index': 0, 'op': 'progress', 'case_id': 'case-1'}])
        self.assertEqual(batch['suggestions'][0]['op'], 'question')
        self.assertEqual(len(self.dws.creates), 1)
        autocreate.run(self.temp.name, source=self.source, dws=self.dws, now=3)
        self.assertEqual(len(FakeStore.rows), 2)

    def test_forged_case_and_duplicate_lookup_fail_closed(self):
        text = '消防设备检查进展'
        alias = next(iter(bundle_for([{'message_id': 'one', 'text': text}])['snapshot']['sources']))
        self.responses = [{'type': 'final', 'suggestions': [{'op': 'link', 'case_id': 'invented',
                          'action': '检查进展', 'why': '关联', 'evidence': [[alias, text]]}]}]
        with self.assertRaisesRegex(ValueError, 'invalid suggestion'):
            self.run_message('one', text, 2)
        lookup = {'type': 'lookup', 'tool': 'search_cases', 'source_id': alias, 'query': '消防设备'}
        self.responses = [lookup, lookup]
        with self.assertRaisesRegex(ValueError, 'duplicate lookup'):
            self.run_message('one', text, 2)
        self.assertEqual(self.dws.creates, [])
        self.assertEqual(FakeStore.rows, {})
