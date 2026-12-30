import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'vendor'))

from integrations import direct_sources as source


class Query:
    def __init__(self):
        self.requests = []

    def query(self, request):
        self.requests.append(request)
        return {'has_more': False, 'rows': [{'id': 4, 'title': '示例工作事项', 'detail': '', 'due_date': None}]}


class Client:
    def get_self(self):
        return {'name': '示例用户', 'user_id': 'test-user'}


class Reader:
    def __init__(self, page):
        self.page = page
        self.calls = []

    def _read_history(self, args):
        self.calls.append(args)
        return self.page


def message(mid, time, text, **extra):
    return {'messageId': mid, 'conversationId': 'group-a', 'createTime': time,
            'text': text, 'msgType': 'text', **extra}


def fixture(rows):
    query = Query()
    reader = Reader({'complete': True, 'hasMore': False, 'messages': rows})
    complete = lambda page: page.get('complete') is True and page.get('hasMore') is False
    return query, lambda _: ('group-a',), Client(), reader, complete


class DirectSourcesTest(unittest.TestCase):
    def test_half_open_window_and_relevant_todo(self):
        deps = fixture([
            message('a', '2026-01-01T00:00:00+00:00', '示例工作事项'),
            message('b', '2026-01-01T00:00:01+00:00', '边界消息'),
        ])
        with patch.object(source, '_dependencies', return_value=deps):
            snapshot = source.collect(1767225600000, 1767225601000)
        self.assertEqual(list(snapshot['sources'].values()),
                         ['消息时间（北京时间）：2026-01-01 08:00:00 +0800；发送者身份未知\n示例工作事项'])
        self.assertEqual(snapshot['items']['4']['action'], '示例工作事项')
        self.assertIn('未核实', snapshot['items']['4']['done_when'])
        self.assertEqual(deps[0].requests[0]['query'], '示例工作事项')
        self.assertIn('--page-all', deps[3].calls[0])

    def test_naive_timestamps_and_millisecond_window(self):
        rows = [
            message('before', '2026-01-01 07:59:59.999', '窗口之前'),
            message('start', '2026-01-01 08:00:00.001', '窗口开始'),
            message('last', '2026-01-01T08:00:00.999', '窗口末尾'),
            message('end', '2026-01-01 08:00:01.000', '窗口之后'),
            message('offset', '2026-01-01T01:00:00.500+01:00', '显式偏移'),
        ]
        with patch.object(source, '_dependencies', return_value=fixture(rows)):
            snapshot = source.collect(1767225600001, 1767225601000)
        self.assertEqual(len(snapshot['sources']), 3)
        self.assertTrue(all(any(text.endswith(expected) for text in snapshot['sources'].values())
                            for expected in ('窗口开始', '窗口末尾', '显式偏移')))

    def test_naive_ambiguous_timestamp_rejected(self):
        for timestamp in ('2026-01-01', '20260101', '2026-01-01 08:00', '2026-01-01X08:00:00'):
            with self.subTest(timestamp=timestamp), \
                 patch.object(source, '_dependencies', return_value=fixture([message('x', timestamp, '文本')])):
                with self.assertRaises(ValueError):
                    source.collect(1767225600000, 1767225601000)

    def test_identity_sender_and_details(self):
        deps = fixture([message('message-secret', '2026-01-01T00:00:00+00:00', '示例工作事项',
                                senderId='test-user')])
        deps[0].query = lambda _: {'has_more': False, 'rows': [
            {'id': 4, 'title': '示例工作事项', 'detail': '不应发送的详情', 'due_date': None}]}
        with patch.object(source, '_dependencies', return_value=deps):
            result = source.collect(1767225600000, 1767225601000)
        self.assertIn('本人发出', next(iter(result['sources'].values())))
        self.assertNotIn('不应发送的详情', str(result))
        self.assertNotIn('message-secret', next(iter(result['sources'].values())))
        deps[2].get_self = lambda: {'name': '其他人', 'user_id': 'test-user'}
        with patch.object(source, '_dependencies', return_value=deps), self.assertRaises(ValueError):
            source.collect(1767225600000, 1767225601000)

    def test_unsupported_and_no_attachment_guess(self):
        deps = fixture([message('x', '2026-01-01T00:00:00+00:00', None, msgType='file')])
        with patch.object(source, '_dependencies', return_value=deps):
            result = source.collect(1767225600000, 1767225601000)
        self.assertIn('需核实', next(iter(result['sources'].values())))
        self.assertEqual(deps[0].requests, [])

    def test_reader_message_shapes_and_attachment_boundary(self):
        rows = [
            message('a', '2026-01-01T00:00:00+00:00', {'content': '普通正文'}),
            dict(message('b', '2026-01-01T00:00:00+00:00', '缺少类型的正文'), msgType=None),
            dict(message('c', '2026-01-01T00:00:00+00:00', None), msgType=1,
                 content={'content': '内容字段正文'}),
            dict(message('d', '2026-01-01T00:00:00+00:00', '不应泄露附件内容'), msgType='file',
                 content='附件秘密'),
        ]
        with patch.object(source, '_dependencies', return_value=fixture(rows)):
            result = source.collect(1767225600000, 1767225601000)
        texts = list(result['sources'].values())
        for expected in ('普通正文', '缺少类型的正文', '内容字段正文'):
            self.assertTrue(any(expected in text for text in texts))
        self.assertNotIn('附件秘密', str(result))
        self.assertNotIn('不应泄露附件内容', str(result))
        self.assertIn('附件内容未读取', texts[-1])

    def test_incomplete_and_wrong_scope_block(self):
        deps = fixture([])
        deps[3].page['hasMore'] = True
        with patch.object(source, '_dependencies', return_value=deps), self.assertRaises(ValueError):
            source.collect(1767225600000, 1767225601000)
        deps = fixture([dict(message('x', '2026-01-01T00:00:00+00:00', '文本'), conversationId='other')])
        with patch.object(source, '_dependencies', return_value=deps), self.assertRaises(ValueError):
            source.collect(1767225600000, 1767225601000)

    def test_scope_stability_and_change(self):
        deps = fixture([])
        with patch.object(source, '_dependencies', return_value=deps):
            self.assertEqual(source.scope(), source.scope())
            original = source.scope()
        altered = list(deps)
        altered[1] = lambda _: ('another-group',)
        with patch.object(source, '_dependencies', return_value=tuple(altered)):
            self.assertNotEqual(original, source.scope())
        calls = iter([('group-a',), ('other',)])
        altered[1] = lambda _: next(calls)
        with patch.object(source, '_dependencies', return_value=tuple(altered)), self.assertRaises(ValueError):
            source.collect(1767225600000, 1767225601000)

    def test_todo_identity_and_limit_boundaries(self):
        deps = fixture([
            message('a', '2026-01-01T00:00:00+00:00', '示例工作'),
            message('b', '2026-01-01T00:00:00+00:00', '完整长度事项'),
        ])
        query = deps[0]
        rows_by_query = {
            '示例工作': [{'id': 1, 'title': '示例工作', 'due_date': None}],
            '完整长度事项': [{'id': 2, 'title': '完整长度事项', 'due_date': '2026-01-02'}],
        }
        query.query = lambda req: {'has_more': False, 'rows': rows_by_query.get(req['query'], [])}
        with patch.object(source, '_dependencies', return_value=deps):
            result = source.collect(1767225600000, 1767225601000)
        self.assertEqual(set(result['items']), {'1', '2'})
        bad = fixture([message('a', '2026-01-01T00:00:00+00:00', '示例工作')])
        bad[0].query = lambda _: {'has_more': True, 'rows': []}
        with patch.object(source, '_dependencies', return_value=bad), self.assertRaises(ValueError):
            source.collect(1767225600000, 1767225601000)


if __name__ == '__main__':
    unittest.main()
