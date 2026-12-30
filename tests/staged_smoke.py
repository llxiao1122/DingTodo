#!/usr/bin/env python3
"""Offline staged smoke test: temp state, fake source/DWS/model only."""
import json
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'vendor'))

from integrations import autocreate, autocreate_dws
from integrations.autocreate_sources import source_key


def make_bundle(entries, self_id='smoke-self'):
    snapshot = {'me': '本人', 'items': {}, 'sources': {}}
    metadata = {}
    for group, mid, timestamp, text, sender_is_self in entries:
        key = source_key(group, mid)
        alias = 'source-' + key.split('-', 1)[1]
        origin = '本人发出' if sender_is_self else '发送者非本人'
        snapshot['sources'][alias] = (
            f'消息时间（北京时间）：2026-01-01 08:00:00 +0800；{origin}\n{text}')
        metadata[alias] = {
            'source_key': key, 'group': group, 'message_id': mid,
            'time': timestamp, 'sender_is_self': sender_is_self,
        }
    return {'snapshot': snapshot, 'metadata': metadata, 'self_user_id': self_id}


class SmokeSource:
    def __init__(self):
        self.collect_calls = []
        self.exact_calls = []
        self.bundle = None
        self.exact_bundle = None

    def scope(self):
        return 'smoke-scope'

    def self_user_id(self):
        return 'smoke-self'

    def collect(self, start, end):
        self.collect_calls.append((start, end))
        return self.bundle

    def collect_exact(self, target):
        self.exact_calls.append(dict(target))
        return self.exact_bundle


class SmokeRunner:
    def __init__(self):
        self.commands = []
        self.creates = []
        self.authoritative_title = None

    def __call__(self, argv, timeout):
        self.commands.append(list(argv))
        is_create = argv[1:3] == ['todo', '+create']
        if '--yes' in argv:
            if not is_create or argv.count('--yes') != 1:
                raise AssertionError('--yes only on authorized create')
        elif is_create:
            raise AssertionError('create must carry fixed --yes')
        if argv[0] != 'dws':
            raise AssertionError('unexpected executable')
        if argv[1:3] == ['schema', '--cli-path']:
            return {'result': {'data': {
                'effect': 'write', 'confirmation': 'user_required',
                'idempotency': 'non_idempotent'}}}
        if argv[1:3] == ['todo', '+search']:
            return {'result': {'data': {
                'complete': True, 'count': 0, 'hasMore': False, 'todos': []}}}
        if argv[1:3] == ['todo', '+create']:
            self.creates.append(list(argv))
            self.authoritative_title = argv[argv.index('--title') + 1]
            return {'result': {'data': {'taskId': 'smoke-task-1'}}}
        if argv[1:3] == ['todo', '+get']:
            task_id = argv[argv.index('--task-id') + 1]
            return {'result': {'data': {
                'taskId': task_id,
                'subject': self.authoritative_title,
                'isDone': False,
                'executors': ['smoke-self'],
            }}}
        raise AssertionError('unexpected command')


def smoke_ask(snapshot):
    suggestions = []
    for alias, text in snapshot['sources'].items():
        if '示例专项检查' in text:
            suggestions.append({
                'op': 'add', 'id': None,
                'item': {'action': '组织落实示例专项检查',
                         'done_when': '完成专项检查组织落实', 'due': None},
                'why': '冒烟测试：历史受保护消息',
                'evidence': [[alias, '请落实示例专项检查']],
            })
        else:
            suggestions.append({
                'op': 'add', 'id': None,
                'item': {'action': '核实消防器材',
                         'done_when': '完成核实', 'due': None},
                'why': '冒烟测试：明确本人指派',
                'evidence': [[alias, '请核实消防器材']],
            })
    return {'suggestions': suggestions}


def main():
    summary = {'ok': False}
    with tempfile.TemporaryDirectory() as tmp:
        state_dir = Path(tmp) / 'state'
        source = SmokeSource()
        runner = SmokeRunner()
        dws = autocreate_dws.AutocreateDws(runner=runner)

        result_init = autocreate.run(
            state_dir, source=source, ask=smoke_ask, dws=dws, now=1000)
        assert result_init == 'initialized', result_init
        assert source.collect_calls == []

        source.bundle = make_bundle([
            ('smoke-group', 'smoke-mid-1', 2000, '@本人 请核实消防器材', False),
        ])
        result_run = autocreate.run(
            state_dir, source=source, ask=smoke_ask, dws=dws, now=2000)
        assert result_run == 'processed', result_run
        assert len(runner.creates) == 1
        assert runner.creates[0][-1] == '--yes'
        assert runner.creates[0].count('--yes') == 1
        for command in runner.commands:
            if command[1:3] != ['todo', '+create']:
                assert '--yes' not in command, command
        state = json.loads((state_dir / 'state.json').read_text(encoding='utf-8'))
        intents = json.loads((state_dir / 'intents.json').read_text(encoding='utf-8'))
        assert state['cursor'] == 2000
        assert intents['intents'][0]['status'] == 'verified'
        assert state['batches'][0]['autocreate'][0]['status'] == 'verified'

        count_before_rejudge = len(source.collect_calls)
        source.exact_bundle = make_bundle([
            (autocreate.REJUDGE_TARGET['group'], autocreate.REJUDGE_TARGET['message_id'],
             autocreate.REJUDGE_TARGET['timestamp_ms'],
             '@工班长 请落实示例专项检查', False),
        ])
        rejudge = autocreate.rejudge(
            state_dir, apply=False, source=source, ask=smoke_ask, dws=dws)
        assert rejudge['ok'] is True, rejudge
        assert rejudge['executed'] is False
        assert rejudge['cursor_unchanged'] is True
        assert rejudge['manual_task_id'] == '90000000001'
        assert rejudge['dedupe']['duplicate'] is True
        assert rejudge['dedupe']['reason'] == 'protected_manual_task'
        assert len(source.collect_calls) == count_before_rejudge
        assert len(runner.creates) == 1

        summary = {
            'ok': True,
            'initialized': result_init,
            'fresh_run': result_run,
            'fresh_created': len(runner.creates),
            'intent_status': intents['intents'][0]['status'],
            'cursor': state['cursor'],
            'rejudge': {
                'ok': rejudge['ok'],
                'mode': rejudge['mode'],
                'executed': rejudge['executed'],
                'cursor_unchanged': rejudge['cursor_unchanged'],
                'duplicate': rejudge['dedupe']['duplicate'],
                'reason': rejudge['dedupe']['reason'],
                'manual_task_id': rejudge['manual_task_id'],
                'collect_exact_calls': len(source.exact_calls),
            },
            'saw_yes_flag': any('--yes' in cmd for cmd in runner.commands),
            'yes_only_on_create': all(
                ('--yes' in cmd) == (cmd[1:3] == ['todo', '+create'])
                for cmd in runner.commands),
        }
    print(json.dumps(summary, ensure_ascii=False, separators=(',', ':')))
    return 0


if __name__ == '__main__':
    try:
        sys.exit(main())
    except Exception as exc:
        print(json.dumps({'ok': False, 'error': type(exc).__name__}, ensure_ascii=False))
        sys.exit(1)
