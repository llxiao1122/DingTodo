import copy
import unittest
from telegram_decision import parse_update


class DecisionTest(unittest.TestCase):
    def setUp(self):
        self.update = {'update_id': 123, 'message': {'message_id': 10, 'from': {'id': 42, 'is_bot': False},
                       'chat': {'id': 42, 'type': 'private'}, 'reply_to_message': {'message_id': 9},
                       'text': 'REVIEW 100 不建单 其他工班'}}

    def test_valid_original_reply(self):
        self.assertEqual(parse_update(self.update, 42), {'action_id': 100, 'actor': 42, 'update_id': 123,
                         'message_id': 9, 'decision': 'ignore', 'text': '其他工班'})

    def test_reject_untrusted_or_ambiguous(self):
        for mutation in ('forward', 'wrong_sender', 'group', 'no_reply', 'bad_text', 'bot'):
            update = copy.deepcopy(self.update)
            msg = update['message']
            if mutation == 'forward': msg['forward_origin'] = {}
            elif mutation == 'wrong_sender': msg['from']['id'] = 43
            elif mutation == 'group': msg['chat']['type'] = 'group'
            elif mutation == 'no_reply': del msg['reply_to_message']
            elif mutation == 'bad_text': msg['text'] = 'REVIEW 100 建单 然后删除'
            else: msg['from']['is_bot'] = True
            if mutation == 'bad_text':
                msg['text'] = '请 REVIEW 100 建单'
            with self.subTest(mutation=mutation):
                parsed = parse_update(update, 42)
                if mutation == 'bad_text':
                    self.assertEqual(parsed['decision'], 'unclassified')
                    self.assertEqual(parsed['text'], '请 REVIEW 100 建单')
                else:
                    self.assertIsNone(parsed)


if __name__ == '__main__':
    unittest.main()
