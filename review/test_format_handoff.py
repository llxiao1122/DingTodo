import unittest
from format_handoff import render_handoff


class FormatTest(unittest.TestCase):
    def test_preserves_source_and_identifies_action(self):
        text, digest = render_handoff(7, {'group_name':'群', 'sender_name':'甲', 'message_time':'2026-01-01', 'text':'传达通知'}, '对象不明')
        self.assertIn('传达通知', text)
        self.assertIn('REVIEW 7', text)
        self.assertEqual(len(digest), 64)

    def test_rejects_missing_and_truncated_source(self):
        for text in ('', 'x' * 5000):
            with self.assertRaises(ValueError):
                render_handoff(7, {'group_name':'群', 'sender_name':'甲', 'message_time':'2026-01-01', 'text':text}, '对象不明')


if __name__ == '__main__': unittest.main()
