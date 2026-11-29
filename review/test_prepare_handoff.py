import unittest
from datetime import datetime
from prepare_handoff import prepare


class PrepareTest(unittest.TestCase):
    def setUp(self):
        self.action = {'id':1,'status':'REVIEW','action_key':'todo','conversation_id':'c','message_id':'m','business_key':'b','last_error':'pi_business_review','updated_at':'v','created_at':'2026-11-29T18:00:00'}
        self.source = {'conversation_id':'c','message_id':'m','group_name':'群','sender_name':'甲','message_time':'18:00','text':'内容'}
        self.after = datetime(2026,11,29,17)
    def test_prepare(self):
        self.assertEqual(prepare(self.action, self.source, after=self.after)['action_id'], 1)
    def test_review_without_business_key_is_valid(self):
        snapshot = prepare(dict(self.action, business_key=None), self.source, after=self.after)
        self.assertIsNone(snapshot['action']['business_key'])

    def test_reject_mismatch_and_historical(self):
        for change in ({'last_error':'pi_judge_unavailable'}, {'message_id':'other'}, {'status':'CLAIMED'}, {'external_task_id':'5'}, {'created_at':'2026-01-01'}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                prepare(dict(self.action, **change), self.source, after=self.after)


if __name__ == '__main__': unittest.main()
