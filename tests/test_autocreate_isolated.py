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

from integrations import autocreate, autocreate_dws, autocreate_sources
from integrations.autocreate_sources import source_key


def bundle_for(entries, self_id='self-user-1'):
    snapshot = {'me': '本人', 'items': {}, 'sources': {}}
    metadata = {}
    for entry in entries:
        group = entry.get('group', 'group-a')
        mid = entry['message_id']
        key = entry.get('source_key') or source_key(group, mid)
        alias = entry.get('alias') or ('source-' + key.split('-', 1)[1])
        text = entry['text']
        if not text.startswith('消息时间'):
            origin = '本人发出' if entry.get('sender_is_self') else '发送者非本人'
            text = f'消息时间（北京时间）：2026-01-01 08:00:00 +0800；{origin}\n{text}'
        snapshot['sources'][alias] = text
        metadata[alias] = {
            'source_key': key,
            'group': group,
            'message_id': mid,
            'time': entry.get('time', 1767225600000),
            'sender_is_self': bool(entry.get('sender_is_self', False)),
        }
    return {'snapshot': snapshot, 'metadata': metadata, 'self_user_id': self_id}


def suggestion_for(alias, quote, action, done_when='完成检查', due=None):
    return {
        'op': 'add', 'id': None,
        'item': {'action': action, 'done_when': done_when, 'due': due},
        'why': '测试建议',
        'evidence': [[alias, quote]],
    }


def ask_from_specs(specs):
    """Return an ask callback that picks a suggestion from source text."""
    def ask(snapshot):
        suggestions = []
        for alias, text in snapshot['sources'].items():
            spec = None
            for needle, candidate in specs:
                if needle in text:
                    spec = candidate
                    break
            if spec is None:
                spec = {'op': 'ignore', 'action': '', 'item': None, 'why': '仅知悉',
                        'evidence_quote': text.split('\n', 1)[-1][:4] or '消'}
            if spec['op'] == 'ignore':
                suggestions.append({
                    'op': 'ignore', 'id': None, 'item': None, 'why': spec.get('why', '仅知悉'),
                    'evidence': [[alias, spec['evidence_quote']]],
                })
            else:
                suggestions.append(suggestion_for(
                    alias, spec['evidence_quote'], spec['action'],
                    spec.get('done_when', '完成检查'), spec.get('due')))
        return {'suggestions': suggestions}
    return ask


class FakeSource:
    def __init__(self, identity='scope-a'):
        self.identity = identity
        self.self_id = 'self-user-1'
        self.calls = []
        self.exact_calls = []
        self.bundle = None
        self.exact_bundle = None
        self.exact_error = None

    def scope(self):
        return self.identity

    def self_user_id(self):
        return self.self_id

    def collect(self, start, end):
        self.calls.append((start, end))
        if isinstance(self.bundle, Exception):
            raise self.bundle
        return self.bundle

    def collect_exact(self, target):
        self.exact_calls.append(target)
        if self.exact_error is not None:
            raise self.exact_error
        return self.exact_bundle


class FakeRunner:
    """Offline strict runner for the DWS boundary; records every argv."""

    def __init__(self, gate='safe', search=None, create=None, readback=None,
                 create_hook=None):
        self.gate = gate
        self.search = search
        self.create = create
        self.readback = readback
        self.create_hook = create_hook
        self.commands = []
        self.creates = []
        self.gets = []
        self.searches = []
        self.last_create_title = None
        self.raise_on = {}

    def __call__(self, argv, timeout):
        self.commands.append(list(argv))
        is_create = argv[1:3] == ['todo', '+create']
        if '--yes' in argv:
            assert is_create and self.gate == 'safe' and argv.count('--yes') == 1, argv
        else:
            assert not is_create or self.gate != 'safe', argv
        assert argv[0] == 'dws'
        if argv[1:3] == ['schema', '--cli-path']:
            if self.gate == 'raise':
                raise subprocess.TimeoutExpired(argv, timeout)
            if self.gate == 'incomplete':
                return {'result': {'data': {'effect': 'write'}}}
            if self.gate == 'safe':
                return {'result': {'data': {
                    'effect': 'write', 'confirmation': 'user_required',
                    'idempotency': 'non_idempotent'}}}
            if self.gate == 'not_required':
                return {'result': {'data': {
                    'effect': 'write', 'confirmation': 'not_required',
                    'idempotency': 'non_idempotent'}}}
            if self.gate == 'effect_read':
                return {'result': {'data': {
                    'effect': 'read', 'confirmation': 'user_required',
                    'idempotency': 'non_idempotent'}}}
            if self.gate == 'idempotent':
                return {'result': {'data': {
                    'effect': 'write', 'confirmation': 'user_required',
                    'idempotency': 'idempotent'}}}
            if self.gate == 'confirmation_required':
                return {'result': {'data': {
                    'effect': 'write', 'confirmation': 'required',
                    'idempotency': 'non_idempotent'}}}
            if self.gate == 'missing_idempotency':
                return {'result': {'data': {
                    'effect': 'write', 'confirmation': 'user_required'}}}
            if self.gate == 'multiple_contracts':
                return {'result': {'data': {
                    'effect': 'write', 'confirmation': 'user_required',
                    'idempotency': 'non_idempotent',
                    'security': {'effect': 'write', 'confirmation': 'required',
                                 'idempotency': 'non_idempotent'}}}}
            if self.gate == 'extra_confirmation':
                return {'result': {'data': {
                    'effect': 'write', 'confirmation': 'user_required',
                    'idempotency': 'non_idempotent',
                    'nested': {'confirmation': 'not_required'}}}}
            if isinstance(self.gate, dict):
                return {'result': {'data': self.gate}}
            raise AssertionError('unknown gate')
        if argv[1:3] == ['todo', '+search']:
            self.searches.append(list(argv))
            if 'search' in self.raise_on:
                raise self.raise_on['search']
            if callable(self.search):
                return self.search(argv)
            if self.search is not None:
                return self.search
            return {'result': {'data': {'complete': True, 'count': 0, 'hasMore': False, 'todos': []}}}
        if argv[1:3] == ['todo', '+get']:
            self.gets.append(list(argv))
            if 'get' in self.raise_on:
                raise self.raise_on['get']
            if callable(self.readback):
                return self.readback(argv)
            if self.readback is not None:
                return self.readback
            task_id = argv[argv.index('--task-id') + 1]
            title = self.last_create_title or '检查'
            return {'result': {'data': {
                'taskId': task_id, 'subject': title, 'isDone': False,
                'executors': ['self-user-1']}}}
        if argv[1:3] == ['todo', '+create']:
            self.creates.append(list(argv))
            if self.create_hook is not None:
                self.create_hook(argv)
            if 'create' in self.raise_on:
                raise self.raise_on['create']
            if callable(self.create):
                return self.create(argv)
            if self.create is not None:
                return self.create
            title = argv[argv.index('--title') + 1]
            self.last_create_title = title
            return {'result': {'data': {'taskId': 'task-1'}}}
        raise AssertionError('unexpected argv: ' + repr(argv))


class AutocreateIsolatedTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)

    def state(self, directory=None):
        return json.loads((Path(directory or self.path) / 'state.json').read_text(encoding='utf-8'))

    def intents(self, directory=None):
        p = Path(directory or self.path) / 'intents.json'
        if not p.exists():
            return None
        return json.loads(p.read_text(encoding='utf-8'))

    def test_due_argv_and_local_original(self):
        cases = [('2026-12-30下班前', False), ('2026-12-30', False),
                 ('2026-02-30T12:00+08:00', False), ('2026-12-30T12:00', False),
                 ('2026-12-30T12:00+08:00', True), ('2026-12-30T04:00:05Z', True)]
        for index, (due, passed) in enumerate(cases):
            with self.subTest(due=due):
                directory = self.path / str(index)
                source = FakeSource()
                source.bundle = bundle_for([{'message_id': 'm', 'text': '@本人 请核实消防器材'}])
                ask = ask_from_specs([('消防器材', {'op': 'add', 'evidence_quote': '请核实消防器材',
                                                    'action': '核实消防器材', 'due': due})])
                runner = FakeRunner()
                dws = autocreate_dws.AutocreateDws(runner=runner)
                autocreate.run(directory, source, ask, dws, now=1000)
                autocreate.run(directory, source, ask, dws, now=2000)
                batch = self.state(directory)['batches'][0]
                self.assertEqual(batch['suggestions'][0]['item']['due'], due)
                self.assertEqual(batch['autocreate'][0]['due_passed'], passed)
                self.assertEqual('--due' in runner.creates[0], passed)
                if passed:
                    self.assertEqual(runner.creates[0][runner.creates[0].index('--due') + 1], due)
        for invalid in ('--yes', '2026-01-01\t', '\x00'):
            runner = FakeRunner()
            with self.assertRaises(ValueError):
                autocreate_dws.create_todo('任务', 'self-user-1', due=invalid, runner=runner)
            self.assertEqual(runner.commands, [])

    def test_uncertain_reason_allowlist_and_readback_self(self):
        for label, failure in [('timeout', subprocess.TimeoutExpired('secret', 1)),
                               ('command_failed', subprocess.CompletedProcess([], 1, '', 'secret'))]:
            with self.subTest(label=label):
                directory = self.path / label
                source = FakeSource()
                source.bundle = bundle_for([{'message_id': 'm', 'text': '@本人 请核实消防器材'}])
                ask = ask_from_specs([('消防器材', {'op': 'add', 'evidence_quote': '请核实消防器材', 'action': '核实消防器材'})])
                runner = FakeRunner(create=(lambda argv, value=failure: value))
                if label == 'timeout':
                    runner.raise_on['create'] = failure
                dws = autocreate_dws.AutocreateDws(runner=runner)
                autocreate.run(directory, source, ask, dws, now=1000)
                autocreate.run(directory, source, ask, dws, now=2000)
                intent = self.intents(directory)['intents'][0]
                self.assertEqual(intent['reason'], label)
                self.assertNotIn('secret', json.dumps(intent))
                source.bundle = bundle_for([{'message_id': 'm2', 'text': '@本人 请核实消防器材'}])
                autocreate.run(directory, source, ask, dws, now=3000)
                self.assertEqual(len(runner.creates), 1)
        runner = FakeRunner(readback={'result': {'data': {'taskId': 'task-1', 'subject': '核实消防器材',
                                                           'isDone': False, 'executors': ['other']}}})
        source = FakeSource()
        source.bundle = bundle_for([{'message_id': 'm', 'text': '@本人 请核实消防器材'}])
        ask = ask_from_specs([('消防器材', {'op': 'add', 'evidence_quote': '请核实消防器材', 'action': '核实消防器材'})])
        dws = autocreate_dws.AutocreateDws(runner=runner)
        autocreate.run(self.path, source, ask, dws, now=1000)
        autocreate.run(self.path, source, ask, dws, now=2000)
        self.assertEqual(self.intents()['intents'][0]['reason'], 'readback_executor_mismatch')

    def test_fresh_only_initialization_and_cursor(self):
        source = FakeSource()
        source.bundle = bundle_for([{'message_id': 'm1', 'text': '@本人 请核实消防器材'}])
        source.exact_bundle = None
        ask = ask_from_specs([('消防器材', {'op': 'add', 'evidence_quote': '请核实消防器材',
                                            'action': '核实消防器材'})])
        runner = FakeRunner(gate='safe')
        dws = autocreate_dws.AutocreateDws(runner=runner)
        self.assertEqual(autocreate.run(self.path, source, ask, dws, now=1000), 'initialized')
        self.assertEqual(source.calls, [])
        st = self.state()
        self.assertEqual(st['cursor'], 1000)
        self.assertEqual(st['seen'], {})
        self.assertEqual(st['batches'], [])
        self.assertEqual(autocreate.run(self.path, source, ask, dws, now=1000), 'empty window')
        self.assertEqual(source.calls, [])
        self.assertEqual(autocreate.run(self.path, source, ask, dws, now=2000), 'processed')
        self.assertEqual(source.calls, [(1000, 2000)])
        self.assertEqual(self.state()['cursor'], 2000)
        self.assertEqual(len(self.intents()['intents']), 1)
        self.assertEqual(self.intents()['intents'][0]['status'], 'verified')

    def test_eligibility_patterns_and_auto_create_only_eligible(self):
        # Direct deterministic eligibility checks.
        def check(text, expected, sender_is_self=False, op='add'):
            key = source_key('g', 'm')
            alias = 'source-' + key.split('-', 1)[1]
            snap = {'me': '本人', 'items': {}, 'sources': {alias: '消息时间（北京时间）：2026-01-01 08:00:00 +0800；发送者\n' + text}}
            meta = {alias: {'source_key': key, 'group': 'g', 'message_id': 'm',
                            'time': 1, 'sender_is_self': sender_is_self}}
            sug = suggestion_for(alias, text[:2], '测试行动')
            if op == 'question':
                sug['op'] = 'question'
                sug['item'] = None
            record = autocreate.evaluate_eligibility(sug, snap, meta)
            self.assertEqual(record['eligible'], expected, (text, record))

        check('@本人 请核实消防器材', True)
        check('本人负责落实消防检查', True)
        check('@工班长 请组织示例专项检查', True)
        check('各总库、各班组 @工班长 请落实示例专项检查', True)
        check('@示例成员 请核实消防器材', False)
        check('各班组已完成检查，请知悉', False)
        check('各总库、各班组 @工班长 示例专项检查已完成，请知悉', False)
        check('@工班长 是否需要检查消防器材？', False)
        check('@本人 请核实消防器材', False, sender_is_self=True)
        check('@本人 请核实消防器材', False, op='question')

        # Full flow: one eligible add and one ineligible add; only eligible creates.
        source = FakeSource()
        source.bundle = bundle_for([
            {'message_id': 'eligible-1', 'text': '@工班长 请落实示例专项检查'},
            {'message_id': 'other-1', 'text': '@示例成员 请核实消防器材'},
        ])
        ask = ask_from_specs([
            ('示例专项检查', {'op': 'add', 'evidence_quote': '请落实示例专项检查',
                        'action': '落实示例专项检查'}),
            ('消防器材', {'op': 'add', 'evidence_quote': '请核实消防器材',
                        'action': '核实消防器材'}),
        ])
        runner = FakeRunner(gate='safe')
        dws = autocreate_dws.AutocreateDws(runner=runner)
        with patch.object(autocreate.time, 'time', return_value=1):
            self.assertEqual(autocreate.run(self.path, source, ask, dws, now=100), 'initialized')
        self.assertEqual(autocreate.run(self.path, source, ask, dws, now=200), 'processed')
        self.assertEqual(len(runner.creates), 1)
        self.assertIn('--executors', runner.creates[0])
        self.assertEqual(runner.creates[0][runner.creates[0].index('--executors') + 1], 'self-user-1')
        self.assertEqual(runner.creates[0][-1], '--yes')
        self.assertEqual(runner.creates[0].count('--yes'), 1)
        st = self.state()
        outcomes = st['batches'][0]['autocreate']
        by_op = {o['status']: o for o in outcomes}
        self.assertIn('verified', by_op)
        self.assertIn('suggestion', by_op)
        self.assertEqual(len(self.intents()['intents']), 1)

    def test_schema_mismatch_or_missing_auth_blocks_before_intent_and_create(self):
        mismatches = ('not_required', 'effect_read', 'idempotent',
                      'confirmation_required', 'missing_idempotency',
                      'multiple_contracts', 'extra_confirmation',
                      'incomplete', 'raise')
        for gate in mismatches:
            directory = self.path / gate
            source = FakeSource()
            source.bundle = bundle_for([{'message_id': 'm1', 'text': '@本人 请核实消防器材'}])
            ask = ask_from_specs([('消防器材', {'op': 'add', 'evidence_quote': '请核实消防器材',
                                                'action': '核实消防器材'})])
            runner = FakeRunner(gate=gate)
            dws = autocreate_dws.AutocreateDws(runner=runner)
            autocreate.run(directory, source, ask, dws, now=1000)
            result = autocreate.run(directory, source, ask, dws, now=2000)
            self.assertEqual(result, 'processed', gate)
            self.assertEqual(runner.creates, [], gate)
            self.assertEqual(runner.searches, [], gate)
            self.assertTrue(all('--yes' not in cmd for cmd in runner.commands), gate)
            self.assertFalse((directory / 'intents.json').exists(), gate)
            outcomes = self.state(directory)['batches'][0]['autocreate']
            self.assertEqual((outcomes[0]['status'], outcomes[0]['reason']),
                             ('blocked', 'confirmation_gate_unverified'), gate)
            self.assertEqual(outcomes[0]['create_attempted'], False, gate)

        # Direct boundary call also fails closed and never passes --yes on mismatch.
        for gate in ('not_required', 'effect_read', 'idempotent',
                     'confirmation_required', 'missing_idempotency',
                     'multiple_contracts', 'extra_confirmation'):
            runner2 = FakeRunner(gate=gate)
            with self.subTest(gate=gate), self.assertRaises(autocreate_dws.GateBlocked) as caught:
                autocreate_dws.create_todo('核实消防器材', 'self-user-1',
                                           self_executor_id='self-user-1', runner=runner2)
            self.assertEqual(caught.exception.reason, 'confirmation_gate_unverified')
            self.assertEqual(runner2.creates, [])
            self.assertTrue(all('--yes' not in cmd for cmd in runner2.commands))

        # Even the exact schema cannot assign anyone else or accept a flag-like title.
        runner3 = FakeRunner(gate='safe')
        with self.assertRaises(ValueError):
            autocreate_dws.create_todo('核实消防器材', 'other-user',
                                       self_executor_id='self-user-1', runner=runner3)
        with self.assertRaises(ValueError):
            autocreate_dws.create_todo('--yes', 'self-user-1',
                                       self_executor_id='self-user-1', runner=runner3)
        self.assertEqual(runner3.commands, [])

    def test_authorized_full_flow_intent_before_create_and_readback(self):
        source = FakeSource()
        source.bundle = bundle_for([{'message_id': 'm1', 'text': '@本人 请核实消防器材'}])
        action = '核实消防器材'
        ask = ask_from_specs([('消防器材', {'op': 'add', 'evidence_quote': '请核实消防器材',
                                            'action': action})])
        intent_seen = {}

        def create_hook(argv):
            intents_path = self.path / 'intents.json'
            self.assertTrue(intents_path.exists(), 'intent must exist before create')
            data = json.loads(intents_path.read_text(encoding='utf-8'))
            intent_seen.update(data['intents'][-1])
            self.assertEqual(intent_seen['status'], 'pending_create')

        runner = FakeRunner(gate='safe', create_hook=create_hook)
        dws = autocreate_dws.AutocreateDws(runner=runner)
        autocreate.run(self.path, source, ask, dws, now=1000)
        self.assertEqual(autocreate.run(self.path, source, ask, dws, now=2000), 'processed')
        self.assertEqual(len(runner.creates), 1)
        self.assertEqual(len(runner.gets), 1)
        self.assertEqual(intent_seen['normalized_title'], autocreate.normalize_title(action))
        self.assertEqual(runner.commands[0], [
            'dws', 'schema', '--cli-path', 'todo +create', '--compact', '--format', 'json'])
        self.assertEqual(runner.searches[0], [
            'dws', 'todo', '+search', '--query', action, '--max-pages', '40', '--format', 'json'])
        create = runner.creates[0]
        self.assertEqual(create[1:6], ['todo', '+create', '--title', action, '--executors'])
        self.assertEqual(create[6], 'self-user-1')
        self.assertEqual(create[-1], '--yes')
        self.assertEqual(create.count('--yes'), 1)
        self.assertNotIn('--yes', runner.searches[0])
        self.assertEqual(runner.gets[0], [
            'dws', 'todo', '+get', '--task-id', 'task-1', '--format', 'json'])
        for command in runner.commands:
            if command[1:3] != ['todo', '+create']:
                self.assertNotIn('--yes', command)
        intents = self.intents()
        self.assertEqual(intents['intents'][0]['status'], 'verified')
        self.assertEqual(intents['intents'][0]['task_id'], 'task-1')
        outcome = self.state()['batches'][0]['autocreate'][0]
        self.assertEqual((outcome['status'], outcome['eligible']), ('verified', True))
        self.assertEqual(outcome['task_id'], 'task-1')

    def test_no_retry_after_timeout_or_uncertain_outcome(self):
        source = FakeSource()
        source.bundle = bundle_for([{'message_id': 'm1', 'text': '@本人 请核实消防器材'}])
        action = '核实消防器材'
        ask = ask_from_specs([('消防器材', {'op': 'add', 'evidence_quote': '请核实消防器材',
                                            'action': action})])
        runner = FakeRunner(gate='safe')
        runner.raise_on['create'] = subprocess.TimeoutExpired('dws', 60)
        dws = autocreate_dws.AutocreateDws(runner=runner)
        autocreate.run(self.path, source, ask, dws, now=1000)
        self.assertEqual(autocreate.run(self.path, source, ask, dws, now=2000), 'processed')
        self.assertEqual(len(runner.creates), 1)
        intents = self.intents()
        self.assertEqual(intents['intents'][0]['status'], 'create_uncertain')
        outcome = self.state()['batches'][0]['autocreate'][0]
        self.assertEqual((outcome['status'], outcome['reason']), ('blocked', 'create_uncertain'))

        # A later fresh message with the same normalized title must not retry.
        source.bundle = bundle_for([{'message_id': 'm2', 'text': '@工班长 请核实新消防器材'}])
        ask2 = ask_from_specs([('消防', {'op': 'add', 'evidence_quote': '请核实新消防器材',
                                         'action': action})])
        self.assertEqual(autocreate.run(self.path, source, ask2, dws, now=3000), 'processed')
        self.assertEqual(len(runner.creates), 1)
        self.assertEqual(len(self.intents()['intents']), 1)
        outcome2 = self.state()['batches'][-1]['autocreate'][0]
        self.assertEqual(outcome2['status'], 'duplicate')
        self.assertEqual(outcome2['duplicate_reason'], 'local_intent')

    def test_readback_mismatch_stays_unverified_and_no_retry(self):
        source = FakeSource()
        source.bundle = bundle_for([{'message_id': 'm1', 'text': '@本人 请核实消防器材'}])
        action = '核实消防器材'
        ask = ask_from_specs([('消防器材', {'op': 'add', 'evidence_quote': '请核实消防器材',
                                            'action': action})])

        def mismatched_readback(argv):
            task_id = argv[argv.index('--task-id') + 1]
            return {'result': {'data': {
                'taskId': task_id, 'subject': '不同的标题', 'isDone': False,
                'executors': ['self-user-1']}}}

        runner = FakeRunner(gate='safe', readback=mismatched_readback)
        dws = autocreate_dws.AutocreateDws(runner=runner)
        autocreate.run(self.path, source, ask, dws, now=1000)
        autocreate.run(self.path, source, ask, dws, now=2000)
        self.assertEqual(len(runner.creates), 1)
        intent = self.intents()['intents'][0]
        self.assertEqual(intent['status'], 'unverified')
        self.assertEqual(intent['reason'], 'readback_title_mismatch')
        outcome = self.state()['batches'][0]['autocreate'][0]
        self.assertEqual((outcome['status'], outcome['reason']),
                         ('unverified', 'readback_title_mismatch'))
        source.bundle = bundle_for([{'message_id': 'm2', 'text': '@本人 请核实消防器材'}])
        autocreate.run(self.path, source, ask, dws, now=3000)
        self.assertEqual(len(runner.creates), 1)

    def test_dws_title_duplicate_blocks_create(self):
        source = FakeSource()
        source.bundle = bundle_for([{'message_id': 'm1', 'text': '@本人 请核实消防器材'}])
        action = '核实消防器材'
        ask = ask_from_specs([('消防器材', {'op': 'add', 'evidence_quote': '请核实消防器材',
                                            'action': action})])

        def search_payload(argv):
            return {'result': {'data': {
                'complete': True, 'count': 1, 'hasMore': False,
                'todos': [{'taskId': 'task-dup', 'subject': '请核实消防器材（补充）',
                           'isDone': False}]}}}

        runner = FakeRunner(gate='safe', search=search_payload)
        dws = autocreate_dws.AutocreateDws(runner=runner)
        autocreate.run(self.path, source, ask, dws, now=1000)
        autocreate.run(self.path, source, ask, dws, now=2000)
        self.assertEqual(runner.creates, [])
        self.assertIsNone(self.intents())
        outcome = self.state()['batches'][0]['autocreate'][0]
        self.assertEqual(outcome['status'], 'duplicate')
        self.assertEqual(outcome['duplicate_reason'], 'dws_title_duplicate')

    def test_search_incomplete_or_failure_blocks_create(self):
        action = '核实消防器材'
        for label, runner in (
            ('incomplete', FakeRunner(gate='safe', search={'result': {'data': {
                'complete': False, 'count': 1, 'hasMore': True,
                'todos': [{'taskId': 't', 'subject': '其他', 'isDone': False}]}}})),
            ('count_mismatch', FakeRunner(gate='safe', search={'result': {'data': {
                'complete': True, 'count': 2, 'hasMore': False, 'todos': []}}})),
            ('failure', FakeRunner(gate='safe')),
        ):
            if label == 'failure':
                runner.raise_on['search'] = subprocess.TimeoutExpired('dws', 60)
            directory = self.path / label
            source = FakeSource()
            source.bundle = bundle_for([{'message_id': 'm1', 'text': '@本人 请核实消防器材'}])
            ask = ask_from_specs([('消防器材', {'op': 'add', 'evidence_quote': '请核实消防器材',
                                                'action': action})])
            dws = autocreate_dws.AutocreateDws(runner=runner)
            autocreate.run(directory, source, ask, dws, now=1000)
            autocreate.run(directory, source, ask, dws, now=2000)
            self.assertEqual(runner.creates, [], label)
            self.assertFalse((directory / 'intents.json').exists(), label)
            outcome = json.loads((directory / 'state.json').read_text())['batches'][0]['autocreate'][0]
            self.assertEqual((outcome['status'], outcome['reason']),
                             ('blocked', 'dedupe_unverified'), label)
        # Boundary itself rejects inconsistent proofs.
        for payload in (
            {'result': {'data': {'complete': True, 'count': 0, 'hasMore': True, 'todos': []}}},
            {'result': {'data': {'complete': True, 'count': 0, 'hasMore': False, 'todos': [],
                                 'nextPageToken': 'next'}}},
            {'result': {'data': {'complete': True, 'count': 0, 'hasMore': False, 'todos': [],
                                 'failures': ['x']}}},
            {'result': {'data': {'complete': True, 'count': 1, 'hasMore': False,
                                 'todos': [{'taskId': 't', 'subject': '标题'}]}}},
        ):
            with self.subTest(payload=payload), self.assertRaises(autocreate_dws.DedupeUnverified):
                autocreate_dws.search_todos('q', runner=lambda argv, timeout, p=payload: p)

    def test_created_self_readback_requires_independent_evidence(self):
        detail = {'taskId': 'task-1', 'subject': '核实消防器材', 'isDone': False,
                  'creatorId': '123', 'executorIds': ['123'],
                  'creatorInfo': {'userId': 123}, 'executorInfos': [{'userId': 123}]}
        identity = {'success': True, 'result': [{'orgEmployeeModel': {'userId': 'self-user-1'}}]}
        created = {'ok': True, 'data': {'created': [{'taskId': 'task-1', 'subject': '核实消防器材'}]}}

        def verify(row=detail, self_payload=identity, listing=created, expected='self-user-1'):
            def runner(argv, timeout):
                if argv[1:3] == ['todo', '+get']:
                    return {'ok': True, 'data': row}
                if argv[1:4] == ['contact', 'user', 'get-self']:
                    return self_payload
                if argv[1:3] == ['todo', '+created-todos']:
                    return listing
                raise AssertionError(argv)
            return autocreate_dws.AutocreateDws(runner=runner).get_todo('task-1', expected)

        self.assertEqual(verify()['executor_ids'], ['self-user-1'])
        cases = [
            {'expected': 'impostor'},
            {'row': {k: v for k, v in detail.items() if k != 'creatorId'}},
            {'row': {**detail, 'creatorId': '456'}},
            {'row': {**detail, 'creatorInfo': {'userId': 456}}},
            {'row': {**detail, 'creatorInfo': {'userId': 123, 'user': {'userId': 456}}}},
            {'row': {**detail, 'executorInfos': [{'userId': 456}]}},
            {'row': {**detail, 'executorIds': ['123', '456']}},
            {'self_payload': {'success': True, 'result': []}},
            {'listing': {'ok': True, 'data': {'created': []}}},
            {'listing': {'ok': True, 'data': {'created': [{'taskId': 'other', 'subject': '核实消防器材'}]}}},
            {'listing': {'ok': True, 'data': {'created': [{'taskId': 'task-1', 'subject': '不同标题'}]}}},
        ]
        for case in cases:
            with self.subTest(case=case), self.assertRaises(autocreate_dws.TodoReadError):
                verify(**case)

    def test_autocreate_passes_expected_self_for_created_list_readback(self):
        source = FakeSource()
        source.bundle = bundle_for([{'message_id': 'm1', 'text': '@本人 请核实消防器材'}])
        action = '核实消防器材'
        ask = ask_from_specs([('核实消防器材', {'op': 'add', 'evidence_quote': '@本人 请核实消防器材',
                                             'action': action})])
        base = FakeRunner(readback={'ok': True, 'data': {
            'taskId': 'task-1', 'subject': action, 'isDone': False,
            'creatorId': '123', 'executorIds': ['123'],
            'creatorInfo': {'userId': 123}, 'executorInfos': [{'userId': 123}]}})

        def runner(argv, timeout):
            if argv[1:4] == ['contact', 'user', 'get-self']:
                return {'success': True, 'result': [{'orgEmployeeModel': {'userId': 'self-user-1'}}]}
            if argv[1:3] == ['todo', '+created-todos']:
                return {'ok': True, 'data': {'created': [{'taskId': 'task-1', 'subject': action}]}}
            return base(argv, timeout)

        client = autocreate_dws.AutocreateDws(runner=runner)
        autocreate.run(self.path, source, ask, client, now=1000)
        autocreate.run(self.path, source, ask, client, now=2000)
        self.assertEqual(self.intents()['intents'][0]['status'], 'verified')

    def test_search_stage_uses_bounded_strict_detail(self):
        row = {'taskId': 'task-1', 'subject': '核实消防器材', 'finalStatusStage': 0}
        search = {'ok': True, 'outcome': 'success', 'data': {
            'complete': True, 'count': 1, 'todos': [row]}}
        detail = {'ok': True, 'outcome': 'success', 'data': {
            'taskId': 'task-1', 'subject': '核实消防器材', 'isDone': False}}
        runner = FakeRunner(search=search, readback=detail)
        client = autocreate_dws.AutocreateDws(runner=runner)
        self.assertEqual(client.search_todos('核实消防器材'), [
            {'task_id': 'task-1', 'title': '核实消防器材', 'done': False}])
        self.assertEqual(autocreate._search_duplicate(client, '核实消防器材'), ('duplicate', 'task-1'))
        for changed in ({**detail['data'], 'taskId': 'other'},
                        {**detail['data'], 'subject': '其他'},
                        {**detail['data'], 'done': True},
                        {k: v for k, v in detail['data'].items() if k != 'isDone'}):
            with self.subTest(changed=changed), self.assertRaises(autocreate_dws.DedupeUnverified):
                autocreate_dws.AutocreateDws(runner=FakeRunner(
                    search=search, readback={'ok': True, 'data': changed})).search_todos('x')
        for changed in ({**row, 'isDone': False}, {**row, 'done': False},
                        {**row, 'finalStatusStage': '0'}, {**row, 'taskId': '--yes'}):
            payload = {'ok': True, 'data': {'complete': True, 'count': 1, 'todos': [changed]}}
            with self.subTest(row=changed), self.assertRaises(autocreate_dws.DedupeUnverified):
                autocreate_dws.AutocreateDws(runner=FakeRunner(search=payload)).search_todos('x')
        rows = [{**row, 'taskId': str(i)} for i in range(41)]
        payload = {'ok': True, 'data': {'complete': True, 'count': 41, 'todos': rows}}
        def matching_detail(argv):
            return {'ok': True, 'data': {'taskId': argv[argv.index('--task-id') + 1],
                                        'subject': row['subject'], 'isDone': False}}
        runner = FakeRunner(search=payload, readback=matching_detail)
        with self.assertRaises(autocreate_dws.DedupeUnverified):
            autocreate_dws.AutocreateDws(runner=runner).search_todos('x')
        self.assertEqual(len(runner.gets), 40)

    def test_local_intent_source_duplicate_blocks_create(self):
        source = FakeSource()
        source.bundle = bundle_for([{'message_id': 'm1', 'text': '@本人 请核实消防器材'}])
        action = '核实消防器材'
        ask = ask_from_specs([('消防器材', {'op': 'add', 'evidence_quote': '请核实消防器材',
                                            'action': action})])
        runner = FakeRunner(gate='safe')
        dws = autocreate_dws.AutocreateDws(runner=runner)
        autocreate.run(self.path, source, ask, dws, now=1000)
        autocreate.run(self.path, source, ask, dws, now=2000)
        self.assertEqual(len(runner.creates), 1)
        existing_key = source_key('group-a', 'm1')
        # Synthetic new alias but overlapping durable source key.
        source.bundle = bundle_for([{
            'message_id': 'm-new', 'alias': 'source-newsourcealias',
            'source_key': existing_key, 'text': '@本人 请核实另一消防器材'}])
        ask2 = ask_from_specs([('消防', {'op': 'add', 'evidence_quote': '请核实另一消防器材',
                                         'action': '另一项消防核实'})])
        autocreate.run(self.path, source, ask2, dws, now=3000)
        self.assertEqual(len(runner.creates), 1)
        outcome = self.state()['batches'][-1]['autocreate'][0]
        self.assertEqual(outcome['status'], 'duplicate')
        self.assertEqual(outcome['duplicate_reason'], 'local_intent')
        self.assertEqual(outcome['reason'], 'local_intent_source_overlap')

    def _rejudge_fixture(self, directory):
        source = FakeSource()
        bundle = bundle_for([{
            'group': autocreate.REJUDGE_TARGET['group'],
            'message_id': autocreate.REJUDGE_TARGET['message_id'],
            'time': autocreate.REJUDGE_TARGET['timestamp_ms'],
            'text': '各总库、各班组 @工班长 请落实示例专项检查',
        }])
        source.exact_bundle = bundle
        alias = next(iter(bundle['snapshot']['sources']))
        ask = ask_from_specs([('示例专项检查', {
            'op': 'add', 'evidence_quote': '请落实示例专项检查',
            'action': '组织落实示例专项检查'})])
        # State must remain untouched; use a preexisting state with a known cursor.
        (Path(directory) / 'state.json').write_text(json.dumps({
            'version': 1, 'scope': 'main-scope', 'cursor': 4242,
            'seen': {'x': 'y'}, 'batches': []}, ensure_ascii=False), encoding='utf-8')
        return source, ask, alias

    def test_rejudge_preview_and_apply_protected_duplicate_no_writes(self):
        source, ask, _ = self._rejudge_fixture(self.path)
        before_state = (self.path / 'state.json').read_bytes()
        runner = FakeRunner(gate='safe')
        dws = autocreate_dws.AutocreateDws(runner=runner)
        summary = autocreate.rejudge(self.path, apply=False, source=source, ask=ask, dws=dws)
        self.assertTrue(summary['ok'])
        self.assertEqual(summary['mode'], 'preview')
        self.assertIs(summary['executed'], False)
        self.assertIs(summary['cursor_unchanged'], True)
        self.assertEqual(summary['manual_task_id'], '90000000001')
        self.assertIs(summary['dedupe']['duplicate'], True)
        self.assertEqual(summary['dedupe']['reason'], 'protected_manual_task')
        self.assertEqual(summary['dedupe']['manual_task_id'], '90000000001')
        self.assertEqual(len(source.exact_calls), 1)
        self.assertEqual(source.calls, [])  # never mass replay/window collect
        target = source.exact_calls[0]
        self.assertEqual(target['group'], autocreate.REJUDGE_TARGET['group'])
        self.assertEqual(target['message_id'], autocreate.REJUDGE_TARGET['message_id'])
        self.assertEqual(target['timestamp_ms'], autocreate.REJUDGE_TARGET['timestamp_ms'])
        self.assertEqual(runner.creates, [])
        self.assertTrue(all('--yes' not in cmd for cmd in runner.commands))
        self.assertEqual((self.path / 'state.json').read_bytes(), before_state)
        self.assertFalse((self.path / 'intents.json').exists())

        # Even --apply with a mocked safe schema must not write or create.
        summary_apply = autocreate.rejudge(self.path, apply=True, source=source, ask=ask, dws=dws)
        self.assertTrue(summary_apply['ok'])
        self.assertIs(summary_apply['executed'], False)
        self.assertIs(summary_apply['cursor_unchanged'], True)
        self.assertEqual(summary_apply['manual_task_id'], '90000000001')
        self.assertEqual(summary_apply['dedupe']['reason'], 'protected_manual_task')
        self.assertEqual(runner.creates, [])
        self.assertEqual((self.path / 'state.json').read_bytes(), before_state)
        self.assertFalse((self.path / 'intents.json').exists())
        self.assertEqual(source.calls, [])

    def test_rejudge_fails_closed_on_missing_extra_or_mismatched_target(self):
        def base_bundle():
            return bundle_for([{
                'group': autocreate.REJUDGE_TARGET['group'],
                'message_id': autocreate.REJUDGE_TARGET['message_id'],
                'time': autocreate.REJUDGE_TARGET['timestamp_ms'],
                'text': '@工班长 请落实示例专项检查',
            }])

        ask = ask_from_specs([('示例专项检查', {
            'op': 'add', 'evidence_quote': '请落实示例专项检查',
            'action': '组织落实示例专项检查'})])
        cases = []
        # missing source
        missing = base_bundle()
        missing['snapshot']['sources'] = {}
        missing['metadata'] = {}
        cases.append(('missing', missing))
        # extra source
        extra = base_bundle()
        extra2 = base_bundle()['snapshot']['sources']
        # add second distinct source using a new mid
        extra_bundle = bundle_for([
            {'group': autocreate.REJUDGE_TARGET['group'],
             'message_id': autocreate.REJUDGE_TARGET['message_id'],
             'time': autocreate.REJUDGE_TARGET['timestamp_ms'],
             'text': '@工班长 请落实示例专项检查'},
            {'message_id': 'other-mid', 'text': '@工班长 请落实其他事项'},
        ])
        cases.append(('extra', extra_bundle))
        # missing marker
        no_marker = base_bundle()
        for alias in no_marker['snapshot']['sources']:
            no_marker['snapshot']['sources'][alias] = no_marker['snapshot']['sources'][alias].replace(
                '示例专项检查', '其他检查')
        cases.append(('marker', no_marker))
        # wrong source key
        wrong_key = base_bundle()
        for alias, meta in wrong_key['metadata'].items():
            meta['source_key'] = source_key('other-group', 'other-mid')
        cases.append(('source_key', wrong_key))
        for label, bundle in cases:
            directory = self.path / label
            directory.mkdir()
            (directory / 'state.json').write_text(json.dumps({
                'version': 1, 'scope': 's', 'cursor': 9, 'seen': {}, 'batches': []}))
            before = (directory / 'state.json').read_bytes()
            source = FakeSource()
            source.exact_bundle = bundle
            runner = FakeRunner(gate='safe')
            summary = autocreate.rejudge(directory, apply=True, source=source, ask=ask,
                                         dws=autocreate_dws.AutocreateDws(runner=runner))
            self.assertFalse(summary['ok'], label)
            self.assertEqual(summary['error'], 'rejudge_failed', label)
            self.assertIs(summary['executed'], False, label)
            self.assertIs(summary['cursor_unchanged'], True, label)
            self.assertEqual((directory / 'state.json').read_bytes(), before, label)
            self.assertFalse((directory / 'intents.json').exists(), label)
            self.assertEqual(runner.creates, [], label)
            self.assertEqual(source.calls, [], label)

        # collect_exact raising is also fail closed.
        source = FakeSource()
        source.exact_error = ValueError('target missing')
        directory = self.path / 'raises'
        directory.mkdir()
        summary = autocreate.rejudge(directory, apply=False, source=source, ask=ask,
                                     dws=autocreate_dws.AutocreateDws(runner=FakeRunner()))
        self.assertFalse(summary['ok'])
        self.assertIs(summary['executed'], False)
        self.assertFalse((directory / 'intents.json').exists())

    def test_cli_rejects_yes_force_and_unknown_flags(self):
        for argv in (['--yes'], ['run', '--yes'], ['--force'], ['run', '--force'],
                     ['rejudge', '--yes'], ['rejudge', '--force'], ['rejudge', '--apply', '--yes'],
                     ['rejudge', 'extra'], ['unknown']):
            with self.subTest(argv=argv):
                stdout = __import__('io').StringIO()
                with patch('sys.stdout', stdout):
                    code = autocreate.main(argv)
                self.assertNotEqual(code, 0)
                payload = json.loads(stdout.getvalue())
                self.assertFalse(payload.get('ok', False))
                self.assertEqual(payload.get('error'), 'invalid_arguments')

    def test_skill_sync_contains_canonical_rule(self):
        candidate = ROOT / 'integrations' / '.direct-readonly-release' / 'example-work' / 'SKILL.md'
        text = candidate.read_text(encoding='utf-8')
        self.assertIn('各总库', text)
        self.assertIn('@工班长', text)
        self.assertIn('示例物资总库', text)
        self.assertIn('不得猜测日期等未提供事实', text)

    def test_dws_boundary_get_normalization_and_aliases(self):
        payload = {'result': {'data': {'todo': {
            'taskId': 90000000001, 'subject': '检查消防', 'isDone': False,
            'executorIds': ['self-user-1']}}}}
        result = autocreate_dws.get_todo(
            '90000000001', expected_executor_id='self-user-1',
            runner=lambda argv, timeout: payload)
        self.assertEqual(result, {
            'task_id': '90000000001', 'title': '检查消防', 'done': False,
            'executor_ids': ['self-user-1']})
        with self.assertRaises(autocreate_dws.TodoReadError):
            autocreate_dws.get_todo(
                '90000000001', runner=lambda argv, timeout: {'result': {'data': {
                    'taskId': '90000000001', 'subject': 'x', 'isDone': False}}})
        with self.assertRaises(autocreate_dws.TodoReadError):
            autocreate_dws.get_todo(
                '90000000001', expected_executor_id='me', runner=lambda argv, timeout: payload)
        with self.assertRaises(autocreate_dws.TodoReadError):
            autocreate_dws.get_todo(
                'wrong-id', runner=lambda argv, timeout: payload)

    def test_sources_collect_redaction_metadata_and_attachment_note(self):
        class Q:
            def query(self, request):
                if request.get('view') == 'runtime_config':
                    return {'config': {'config_group': [
                        {'conversation_id': 'group-a', 'purpose': 'todo_scan'}]}}
                return {'has_more': False, 'rows': []}

        class Client:
            def get_self(self):
                return {'name': '示例用户', 'user_id': 'self-secret-id'}

        rows = [
            {'messageId': 'msg-secret-id', 'conversationId': 'group-a',
             'createTime': '2026-01-01T00:00:00+00:00',
             'senderId': 'self-secret-id', 'msgType': 'text',
             'text': '@self-secret-id 示例用户 请核实 @工班长 电话13800138000 '
                     'a@b.com https://example.test/x token=abc123'},
            {'messageId': 'msg-attach', 'conversationId': 'group-a',
             'createTime': '2026-01-01T00:00:01+00:00',
             'senderId': 'sender-secret-id', 'msgType': 'text',
             'text': '请看附件', 'resourceRefs': [{'id': 'r1'}]},
        ]

        class Reader:
            def __init__(self, page):
                self.page = page
                self.calls = []

            def _read_history(self, args):
                self.calls.append(args)
                return self.page

        reader = Reader({'complete': True, 'hasMore': False, 'messages': rows})
        deps = (Q(), lambda _: ('group-a',), Client(), reader,
                lambda p: p.get('complete') is True and p.get('hasMore') is False)
        with patch.object(autocreate_sources, '_dependencies', return_value=deps):
            bundle = autocreate_sources.collect(1767225600000, 1767225602000)
        snapshot = bundle['snapshot']
        self.assertEqual(snapshot['me'], '本人')
        self.assertEqual(snapshot['items'], {})
        self.assertEqual(len(snapshot['sources']), 2)
        all_text = '\n'.join(snapshot['sources'].values())
        for secret in ('self-secret-id', 'msg-secret-id', 'group-a', 'sender-secret-id',
                       '13800138000', 'a@b.com', 'https://example.test', 'abc123', '示例用户'):
            self.assertNotIn(secret, all_text)
        self.assertIn('@本人', all_text)
        self.assertIn('@工班长', all_text)
        self.assertIn('本人', all_text)
        self.assertIn('[电话]', all_text)
        self.assertIn('[邮箱]', all_text)
        self.assertIn('附件内容未读取', all_text)
        key = source_key('group-a', 'msg-secret-id')
        metas = list(bundle['metadata'].values())
        meta_self = next(m for m in metas if m['message_id'] == 'msg-secret-id')
        self.assertEqual(meta_self['source_key'], key)
        self.assertTrue(meta_self['source_key'].startswith('src-'))
        self.assertEqual(meta_self['time'], 1767225600000)
        self.assertIs(meta_self['sender_is_self'], True)
        self.assertTrue(any(not m['sender_is_self'] for m in metas))
        self.assertIn('--page-all', reader.calls[0])

    def test_sources_collect_exact_window_marker_and_missing_extra(self):
        class Q:
            def query(self, request):
                return {'config': {'config_group': [
                    {'conversation_id': 'group-a', 'purpose': 'todo_scan'}]}}

        class Client:
            def get_self(self):
                return {'name': '示例用户', 'user_id': 'self-user'}

        target_ts = 1767225600000
        target = {'group': 'group-a', 'message_id': 'msg-target',
                  'timestamp_ms': target_ts, 'marker': '示例专项检查'}

        class Reader:
            def __init__(self, rows):
                self.rows = rows
                self.calls = []

            def _read_history(self, args):
                self.calls.append(args)
                return {'complete': True, 'hasMore': False, 'messages': self.rows}

        def make_deps(rows):
            reader = Reader(rows)
            deps = (Q(), lambda _: ('group-a',), Client(), reader,
                    lambda p: p.get('complete') is True and p.get('hasMore') is False)
            return deps, reader

        from datetime import datetime, timezone
        iso = datetime.fromtimestamp(target_ts / 1000, timezone.utc).isoformat()
        row = {'messageId': 'msg-target', 'conversationId': 'group-a',
               'createTime': iso, 'senderId': 'other-user', 'msgType': 'text',
               'text': '请落实示例专项检查'}
        deps, reader = make_deps([row])
        with patch.object(autocreate_sources, '_dependencies', return_value=deps):
            bundle = autocreate_sources.collect_exact(target)
        self.assertEqual(len(bundle['snapshot']['sources']), 1)
        self.assertEqual(len(bundle['metadata']), 1)
        meta = next(iter(bundle['metadata'].values()))
        self.assertEqual(meta['source_key'], source_key('group-a', 'msg-target'))
        self.assertEqual(meta['time'], target_ts)
        self.assertIn('示例专项检查', next(iter(bundle['snapshot']['sources'].values())))
        args = reader.calls[0]
        start = args[args.index('--start') + 1]
        end = args[args.index('--end') + 1]
        self.assertLess(start, end)
        self.assertEqual(args[args.index('--group') + 1], 'group-a')

        # Missing target or missing marker fails closed.
        deps_missing, _ = make_deps([])
        with patch.object(autocreate_sources, '_dependencies', return_value=deps_missing):
            with self.assertRaises(ValueError):
                autocreate_sources.collect_exact(target)
        bad = dict(row, text='没有标记')
        deps_bad, _ = make_deps([bad])
        with patch.object(autocreate_sources, '_dependencies', return_value=deps_bad):
            with self.assertRaises(ValueError):
                autocreate_sources.collect_exact(target)
        # Duplicate target rows fail closed.
        deps_dup, _ = make_deps([row, row])
        with patch.object(autocreate_sources, '_dependencies', return_value=deps_dup):
            with self.assertRaises(ValueError):
                autocreate_sources.collect_exact(target)
        # Wrong/non-configured group fails closed.
        target_bad = dict(target, group='other-group')
        deps_other, _ = make_deps([row])
        with patch.object(autocreate_sources, '_dependencies', return_value=deps_other):
            with self.assertRaises(ValueError):
                autocreate_sources.collect_exact(target_bad)


if __name__ == '__main__':
    unittest.main()
