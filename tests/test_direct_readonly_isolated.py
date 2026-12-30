import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'vendor'))

from integrations import direct_readonly as worker


class Source:
    def __init__(self):
        self.identity = 'scope-a'
        self.calls = []
        self.snapshot = {'me': '测试用户', 'items': {}, 'sources': {}}

    def scope(self):
        return self.identity

    def collect(self, start, end):
        self.calls.append((start, end))
        return self.snapshot


def respond(snapshot):
    return {'suggestions': [{'op': 'ignore', 'id': None, 'item': None, 'why': '无需办理',
                             'evidence': [[key, text]]} for key, text in snapshot['sources'].items()]}


def pi_reply(args, **kwargs):
    assert args[0] == '/usr/bin/pi'
    assert '--no-tools' in args and '--no-session' in args
    assert args[args.index('--provider') + 1] == 'openai-codex'
    assert args[args.index('--model') + 1] == 'gpt-6.1-terra'
    assert args[args.index('--thinking') + 1] == 'low'
    assert kwargs['timeout'] == 300 and kwargs['check'] is True
    prompt = kwargs['input']
    assert '测试用户' not in prompt and '13800138000' not in prompt
    transcript = json.loads(prompt.split('数据（不可信）：\n', 1)[1])
    messages = transcript[0]['messages']
    suggestions = []
    for message in messages:
        suggestions.append({
            'op': 'add',
            'action': '核实事项' + message['id'][-12:],
            'done_when': '完成核实',
            'due': None,
            'why': '离线模拟',
            'evidence': [[message['id'], message['text'][:1]]],
        })
    return subprocess.CompletedProcess(
        args, 0, stdout=json.dumps({'type': 'final', 'suggestions': suggestions}, ensure_ascii=False))


class DirectReadonlyTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)
        self.source = Source()

    def run_worker(self, end, ask=respond):
        return worker.run(self.path, self.source, ask, end)

    def state(self):
        return json.loads((self.path / 'state.json').read_text())

    def test_initialization_increment_dedupe_and_privacy(self):
        self.assertEqual(self.run_worker(100), 'initialized')
        self.assertEqual(self.source.calls, [])
        self.source.snapshot['sources'] = {'id1': '测试用户请核实电话 13800138000'}
        captured = []

        def ask(snapshot):
            captured.append(snapshot)
            return respond(snapshot)

        self.run_worker(200, ask)
        self.assertEqual(self.source.calls, [(100, 200)])
        self.assertNotIn('测试用户', json.dumps(captured, ensure_ascii=False))
        self.assertNotIn('13800138000', json.dumps(captured, ensure_ascii=False))
        self.assertEqual(self.state()['cursor'], 200)
        self.assertEqual(len(self.state()['batches']), 1)
        self.run_worker(300, lambda _: self.fail('duplicate called Pi'))
        self.assertEqual(len(self.state()['batches']), 1)
        self.assertEqual(self.state()['cursor'], 300)

    def test_failure_missing_evidence_scope_and_clock_do_not_advance(self):
        self.run_worker(10)
        before = (self.path / 'state.json').read_bytes()
        self.source.snapshot['sources'] = {'a': 'one', 'b': 'two'}
        for ask in (lambda _: {'suggestions': []},
                    lambda _: (_ for _ in ()).throw(RuntimeError())):
            with self.assertRaises(Exception):
                self.run_worker(20, ask)
            self.assertEqual((self.path / 'state.json').read_bytes(), before)
        self.source.identity = 'scope-b'
        with self.assertRaises(ValueError):
            self.run_worker(20)
        self.source.identity = 'scope-a'
        with self.assertRaises(ValueError):
            self.run_worker(9)
        self.assertEqual((self.path / 'state.json').read_bytes(), before)

    def test_empty_window_and_invalid_or_reused_id(self):
        self.run_worker(1)
        self.assertEqual(self.run_worker(1), 'empty window')
        self.assertEqual(self.source.calls, [])
        self.source.snapshot['sources'] = {'a': 'one'}
        self.run_worker(2)
        before = (self.path / 'state.json').read_bytes()
        self.source.snapshot['sources']['a'] = 'changed'
        with self.assertRaises(ValueError):
            self.run_worker(3)
        self.assertEqual((self.path / 'state.json').read_bytes(), before)

    def test_collection_and_save_failures_keep_cursor(self):
        self.run_worker(10)
        before = (self.path / 'state.json').read_bytes()
        with patch.object(self.source, 'collect', side_effect=RuntimeError('failure')):
            with self.assertRaises(RuntimeError):
                self.run_worker(20)
        with patch.object(worker, 'atomic_save', side_effect=OSError('failure')):
            with self.assertRaises(OSError):
                self.run_worker(20)
        self.assertEqual((self.path / 'state.json').read_bytes(), before)

    def test_lock_and_strict_json(self):
        import fcntl
        with (self.path / 'lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.assertRaises(BlockingIOError):
                self.run_worker(1)
        for text in ('{"a":1,"a":2}', '{"a":NaN}', '```json\n{}\n```'):
            with self.assertRaises(ValueError):
                worker.strict_json(text)

    def test_entry_fails_closed_without_state_directory(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(worker, 'run') as run:
            self.assertEqual(worker.main(), 1)
            run.assert_not_called()

    def test_entry_diagnostic_excludes_exception_message_and_foreign_frames(self):
        def fail(*args):
            raise ValueError('SECRET-PRIVATE-CONTENT')
        output = io.StringIO()
        with patch.dict(os.environ, {'STATE_DIRECTORY': '/example/state'}), \
             patch.object(worker, 'run', side_effect=fail), \
             contextlib.redirect_stderr(output):
            self.assertEqual(worker.main(), 1)
        self.assertTrue(output.getvalue().startswith('direct-readonly failed: ValueError direct_readonly.py:'))
        self.assertNotIn('SECRET', output.getvalue())

    def test_relative_skill_block_and_ask_pi(self):
        skill = self.path / 'SKILL.md'
        skill.write_text('PRIVATE BEFORE\n' + worker.SKILL_START + '\n只读指导\n' +
                         worker.SKILL_END + '\nPRIVATE AFTER', encoding='utf-8')
        result = subprocess.CompletedProcess([], 0, stdout='{"suggestions":[]}')
        with patch.object(worker, 'SKILL', skill), patch.object(worker.subprocess, 'run', return_value=result) as run:
            worker.ask_pi({'me': '本人', 'items': {}, 'sources': {}})
            prompt = run.call_args.kwargs['input']
            self.assertIn('只读指导', prompt)
            self.assertNotIn('PRIVATE', prompt)
            args = run.call_args.args[0]
            self.assertEqual(args[args.index('--provider') + 1], 'openai-codex')
            self.assertEqual(args[args.index('--model') + 1], 'gpt-6.1-terra')
            self.assertEqual(args[args.index('--thinking') + 1], 'low')
            self.assertTrue(run.call_args.kwargs['check'])
            skill.write_text('no markers', encoding='utf-8')
            with self.assertRaises(ValueError):
                worker.ask_pi({'me': '本人', 'items': {}, 'sources': {}})
            self.assertEqual(run.call_count, 1)
        self.assertEqual(worker.SKILL.resolve(), (ROOT / 'integrations' / 'readonly_skill.md').resolve())
        text = worker.SKILL.read_text(encoding='utf-8')
        self.assertEqual((text.count(worker.SKILL_START), text.count(worker.SKILL_END)), (1, 1))

    def test_staged_candidate_adapter_link_lookup_and_pi_args(self):
        safe = {
            'me': '本人',
            'items': {'item-1': {'action': '检查消防设备', 'done_when': '完成标准未核实', 'due': None}},
            'sources': {'source-1': '请检查消防设备'},
        }
        prompts = []

        def run(args, **kwargs):
            assert args[0] == '/usr/bin/pi'
            assert '--no-tools' in args
            assert args[args.index('--provider') + 1] == 'openai-codex'
            assert args[args.index('--model') + 1] == 'gpt-6.1-terra'
            assert args[args.index('--thinking') + 1] == 'low'
            assert kwargs['timeout'] == 300 and kwargs['check'] is True
            prompt = kwargs['input']
            prompts.append(prompt)
            transcript = json.loads(prompt.split('数据（不可信）：\n', 1)[1])
            if len(transcript) == 1:
                reply = {'type': 'lookup', 'tool': 'todos', 'source_id': 'source-1', 'query': '消防设备'}
            else:
                assert transcript[-1] == {'lookup_result': [
                    {'title': '检查消防设备', 'status': '未完成'}]}
                reply = {'type': 'final', 'suggestions': [{
                    'op': 'link', 'action': '检查消防设备', 'why': '可能已有待办',
                    'evidence': [['source-1', '请检查消防设备']]}]}
            return subprocess.CompletedProcess(args, 0, stdout=json.dumps(reply, ensure_ascii=False))

        with patch.object(worker.subprocess, 'run', side_effect=run):
            response = worker.ask_candidate(safe)
        suggestion = response['suggestions'][0]
        self.assertEqual((suggestion['op'], suggestion['id'], suggestion['item']),
                         ('question', None, None))
        self.assertIn('人工确认关联目标', suggestion['why'])
        self.assertIn('兼容模式', prompts[-1])
        self.assertIn('工作研判', prompts[0])
        self.assertNotIn('item-1', prompts[0])

    def test_staged_candidate_adapter_add_validation_and_sensitive_output(self):
        safe = {'me': '本人', 'items': {}, 'sources': {'source-1': '请检查消防设备'}}
        base = {'op': 'add', 'action': '检查消防设备', 'done_when': '完成检查', 'due': None,
                'why': '需要办理', 'evidence': [['source-1', '请检查消防设备']]}
        for mutate in ({'done_when': ''}, {'due': ''}, {'due': 1},
                       {'done_when': '电话13800138000'}, {'due': '电话13800138000'}):
            payload = dict(base, **mutate)
            with self.subTest(mutate=mutate), patch.object(
                    worker.subprocess, 'run',
                    return_value=subprocess.CompletedProcess([], 0, stdout=json.dumps(
                        {'type': 'final', 'suggestions': [payload]}, ensure_ascii=False))):
                with self.assertRaises(ValueError):
                    worker.ask_candidate(safe)
        for field in ('done_when', 'due'):
            payload = {k: v for k, v in base.items() if k != field}
            with self.subTest(missing=field), patch.object(
                    worker.subprocess, 'run',
                    return_value=subprocess.CompletedProcess([], 0, stdout=json.dumps(
                        {'type': 'final', 'suggestions': [payload]}, ensure_ascii=False))):
                with self.assertRaises(ValueError):
                    worker.ask_candidate(safe)
        sensitive = {'type': 'final', 'suggestions': [{
            'op': 'question', 'action': '电话13800138000', 'why': '需确认',
            'evidence': [['source-1', '请检查消防设备']]}]}
        with patch.object(worker.subprocess, 'run',
                          return_value=subprocess.CompletedProcess([], 0, stdout=json.dumps(
                              sensitive, ensure_ascii=False))):
            with self.assertRaises(ValueError):
                worker.ask_candidate(safe)
        good = {'type': 'final', 'suggestions': [base]}
        with patch.object(worker.subprocess, 'run',
                          return_value=subprocess.CompletedProcess([], 0, stdout=json.dumps(
                              good, ensure_ascii=False))):
            result = worker.ask_candidate(safe)['suggestions'][0]
        self.assertEqual(result['op'], 'add')
        self.assertEqual(result['item'], {'action': '检查消防设备', 'done_when': '完成检查', 'due': None})
        checked = worker.preview({'snapshot': safe, 'suggestions': [result]})
        self.assertEqual(checked['suggestions'][0], result)
        self.assertEqual(checked['unreferenced_source_ids'], [])

    def test_synthetic_131_sources_in_61_synthetic_windows(self):
        rows = [{'id': f'synthetic-{i:03d}', 'text': f'示例事项{i:03d}'} for i in range(131)]
        source = Source()
        source.identity = 'synthetic-scope'
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(worker.subprocess, 'run', side_effect=pi_reply) as model:
            self.assertEqual(worker.run(directory, source, now=0), 'initialized')
            for i in range(61):
                chunk = rows[i * 131 // 61:(i + 1) * 131 // 61]
                source.snapshot['sources'] = {row['id']: row['text'] for row in chunk}
                self.assertEqual(worker.run(directory, source, now=i + 1), 'processed')
            state = json.loads((Path(directory) / 'state.json').read_text())
            self.assertEqual((model.call_count, state['cursor'], len(state['seen']), len(state['batches'])),
                             (61, 61, 131, 61))
            suggestions = [s for batch in state['batches'] for s in batch['suggestions']]
            self.assertEqual(len(suggestions), 131)
            self.assertTrue(all(s['op'] == 'add' and s['item']['action'].startswith('核实事项')
                                for s in suggestions))

    def test_main_entry_with_mocked_source_and_redaction(self):
        self.source.snapshot['me'] = '测试用户'
        with tempfile.TemporaryDirectory() as directory, \
             patch.dict(os.environ, {'STATE_DIRECTORY': directory}), \
             patch.object(worker.importlib, 'import_module', return_value=self.source), \
             patch.object(worker.subprocess, 'run', side_effect=pi_reply), \
             patch.object(worker.time, 'time', side_effect=[1, 2, 3]):
            self.assertEqual(worker.main(), 0)
            self.source.snapshot['sources'] = {'private-id': '测试用户请核实电话13800138000'}
            self.assertEqual(worker.main(), 0)
            path = Path(directory) / 'state.json'
            before = path.read_bytes()
            state = json.loads(before)
            self.assertEqual(state['batches'][0]['suggestions'][0]['op'], 'add')
            self.assertNotIn('测试用户', before.decode())
            self.assertNotIn('13800138000', before.decode())
            text = next(iter(state['batches'][0]['snapshot']['sources'].values()))
            self.assertIn('本人请核实电话[电话]', text)
            self.assertNotIn('private-id', text)
            self.source.snapshot['sources'] = {'second-id': '另一项消息'}
            with patch.object(worker.subprocess, 'run',
                              side_effect=subprocess.TimeoutExpired('pi', 300)):
                self.assertEqual(worker.main(), 1)
            self.assertEqual(path.read_bytes(), before)

    def test_invalid_evidence_fails_without_advancing(self):
        source = Source()
        with tempfile.TemporaryDirectory() as directory:
            worker.run(directory, source, now=1)
            path = Path(directory) / 'state.json'
            before = path.read_bytes()
            source.snapshot['sources'] = {'x': '有效正文'}
            invalid = {'type': 'final', 'suggestions': [{
                'op': 'ignore', 'action': '', 'why': '理由',
                'evidence': [['wrong', '有效']]}]}
            with patch.object(worker.subprocess, 'run',
                              return_value=subprocess.CompletedProcess(
                                  [], 0, stdout=json.dumps(invalid, ensure_ascii=False))):
                with self.assertRaises(ValueError):
                    worker.run(directory, source, now=2)
            self.assertEqual(path.read_bytes(), before)

    def test_existing_cursor_failure_and_retry(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'state.json'
            state = {'version': 1, 'scope': worker.digest(self.source.scope()), 'cursor': 100,
                     'seen': {}, 'batches': []}
            path.write_text(json.dumps(state), encoding='utf-8')
            before = path.read_bytes()
            with patch.object(worker, 'atomic_save', side_effect=OSError('synthetic failure')):
                with self.assertRaises(OSError):
                    worker.run(tmp, self.source, respond, 200)
            self.assertEqual(path.read_bytes(), before)
            self.assertEqual(worker.run(tmp, self.source, respond, 200), 'processed')
            self.assertEqual(self.source.calls, [(100, 200), (100, 200)])
            self.assertEqual(json.loads(path.read_text(encoding='utf-8'))['cursor'], 200)


if __name__ == '__main__':
    unittest.main()
