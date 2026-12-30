import contextlib
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from integrations import autocreate, autocreate_dws, autocreate_sources, direct_readonly, lookup_provider
from test_autocreate_isolated import FakeRunner, FakeSource, bundle_for
from test_lookup_provider_isolated import HistoryFixture


class FullChainTest(unittest.TestCase):
    def test_real_run_lookup_store_and_executor(self):
        with tempfile.TemporaryDirectory() as directory:
            source, runner = FakeSource(), FakeRunner()
            dws = autocreate_dws.AutocreateDws(runner=runner)
            text = '请本人检查消防设备'
            source.bundle = bundle_for([{'message_id': 'one', 'text': text}])
            alias = next(iter(source.bundle['metadata']))
            responses = [
                {'type': 'lookup', 'tool': tool, 'source_id': alias, 'query': '消防设备'}
                for tool in ('search_messages', 'get_context', 'search_tasks', 'search_cases', 'get_work_context')
            ] + [{'type': 'final', 'suggestions': [{'op': 'add', 'action': '检查消防设备',
                    'done_when': '检查完成', 'due': None, 'why': '明确指派', 'evidence': [[alias, text]]}]}]
            prompts = []
            def model(prompt):
                prompts.append(prompt)
                return json.dumps(responses.pop(0), ensure_ascii=False)
            original = direct_readonly.ask_candidate
            def candidate(snapshot, *, lookup):
                return original(snapshot, lookup=lookup, model_ask=model)
            background = Path(directory) / 'background.txt'
            background.write_text('消防设备工作背景\n\n## 调用边界\n旧技能边界不应重新注入', encoding='utf-8')
            history = HistoryFixture([])
            with patch.object(direct_readonly, 'ask_candidate', side_effect=candidate), \
                 patch.object(autocreate_sources, '_dependencies', side_effect=history.fake_dependencies), \
                 patch.object(autocreate_sources, '_read_history', side_effect=history.fake_read_history), \
                 patch.object(lookup_provider, 'WORK_CONTEXT_FILES', (('测试背景', str(background)),)):
                self.assertEqual(autocreate.run(directory, source=source, dws=dws, now=1), 'initialized')
                self.assertEqual(autocreate.run(directory, source=source, dws=dws, now=2), 'processed')
                self.assertEqual(len(runner.creates), 1)
                self.assertIn('检查消防设备', runner.creates[0])
                self.assertIn('self-user-1', runner.creates[0])
                self.assertEqual(len(runner.gets), 1)
                self.assertTrue(any('消防设备工作背景' in prompt for prompt in prompts))
                self.assertFalse(any('旧技能边界不应重新注入' in prompt for prompt in prompts))
                state = json.loads((Path(directory) / 'state.json').read_text())
                self.assertEqual(state['batches'][0]['autocreate'][0]['status'], 'verified')
                text2 = '消防设备检查已有进展'
                source.bundle = bundle_for([{'message_id': 'two', 'text': text2}])
                alias2 = next(iter(source.bundle['metadata']))
                responses.extend([{'type': 'lookup', 'tool': 'search_cases', 'source_id': alias2, 'query': '消防设备'}])
                def progress(prompt):
                    prompts.append(prompt)
                    if responses:
                        return json.dumps(responses.pop(0), ensure_ascii=False)
                    transcript = json.loads(prompt.split('数据（不可信）：\n', 1)[1])
                    case_id = transcript[-1]['lookup_result'][0]['case_id']
                    return json.dumps({'type': 'final', 'suggestions': [{'op': 'progress', 'case_id': case_id,
                        'action': '检查进展', 'why': '同一事项', 'evidence': [[alias2, text2]]}]}, ensure_ascii=False)
                with patch.object(direct_readonly, 'ask_candidate', side_effect=lambda snapshot, lookup: original(snapshot, lookup=lookup, model_ask=progress)):
                    self.assertEqual(autocreate.run(directory, source=source, dws=dws, now=3), 'processed')
                self.assertEqual(len(runner.creates), 1)
                self.assertEqual(autocreate.run(directory, source=source, dws=dws, now=3), 'empty window')
            with contextlib.closing(sqlite3.connect(Path(directory) / 'cases.sqlite')) as db:
                self.assertEqual(db.execute('select count(*) from cases').fetchone()[0], 1)
                self.assertEqual(db.execute('select op from relations').fetchall(), [('progress',)])
                self.assertEqual(db.execute('select status from case_todos').fetchone()[0], 'verified')
            self.assertEqual(len(history.calls), 1)
            self.assertEqual(len(prompts), 8)

    def test_repair_and_fail_closed(self):
        text = '请本人检查消防设备'
        safe = {'me': '本人', 'items': {}, 'sources': {'source-1': text}}
        good = {'type': 'final', 'suggestions': [{'op': 'ignore', 'action': '', 'why': '测试', 'evidence': [['source-1', text]]}]}
        for bad in ('not json', json.dumps({'type': 'final', 'suggestions': [{**good['suggestions'][0], 'evidence': [['source-1', '不存在']]}]})):
            answers = iter([bad, json.dumps(good, ensure_ascii=False)])
            result = direct_readonly.ask_candidate(safe, lookup=lambda *args: [], model_ask=lambda _: next(answers))
            self.assertEqual(result['suggestions'][0]['op'], 'ignore')
        forged = {'type': 'final', 'suggestions': [{'op': 'progress', 'case_id': 'fake', 'action': '进展', 'why': '测试', 'evidence': [['source-1', text]]}]}
        with self.assertRaisesRegex(ValueError, 'invalid suggestion'):
            direct_readonly.ask_candidate(safe, lookup=lambda *args: [], model_ask=lambda _: json.dumps(forged, ensure_ascii=False))
        query = {'type': 'lookup', 'tool': 'search_cases', 'source_id': 'source-1', 'query': '消防设备'}
        with self.assertRaisesRegex(ValueError, 'duplicate lookup'):
            direct_readonly.ask_candidate(safe, lookup=lambda *args: [], model_ask=lambda _: json.dumps(query, ensure_ascii=False))
        calls = []
        def budget_model(prompt):
            calls.append(prompt)
            if len(calls) == 7:
                return 'invalid json'
            return json.dumps({'type': 'lookup', 'tool': 'search_cases', 'source_id': 'source-1',
                               'query': text[len(calls) - 1]}, ensure_ascii=False)
        with self.assertRaisesRegex(ValueError, 'round limit exceeded'):
            direct_readonly.ask_candidate(safe, lookup=lambda *args: [], model_ask=budget_model)
        self.assertEqual(len(calls), 8)
