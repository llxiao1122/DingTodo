import unittest
from datetime import datetime
from zoneinfo import ZoneInfo
from prepare_create import prepare_create


class PrepareCreateTest(unittest.TestCase):
    def setUp(self):
        self.event = {'text':'请各工班长传达安全通知。', 'context_status':'complete', 'create_time':'2026-11-29T10:00:00'}
        self.evidence = {'audience':'各工班长','object':'安全通知','action':'传达','deadline':None}
        self.user = {'user_id':'self-id','name':'李林骁'}
        self.now = datetime(2026,11,29,11,tzinfo=ZoneInfo('Asia/Shanghai'))
    def test_source_bound_self_task(self):
        result = prepare_create(self.event,self.evidence,self.user,self.now)
        self.assertTrue(result['title'])
        self.assertIsNone(result['due_iso'])
        self.assertTrue(result['business_key'])
    def test_rejects_hallucination_wrong_user_and_unbound_date(self):
        with self.assertRaisesRegex(ValueError,'source_span_invalid'):
            prepare_create(self.event,dict(self.evidence,action='完成'),self.user,self.now)
        with self.assertRaisesRegex(ValueError,'object_action_unbound'):
            prepare_create(dict(self.event,text='请各工班长传达会议精神。安全通知另行下发。'),self.evidence,self.user,self.now)
        with self.assertRaisesRegex(ValueError,'self_identity_unverified'):
            prepare_create(self.event,self.evidence,{'user_id':'x','name':'他人'},self.now)
        with self.assertRaisesRegex(ValueError,'possible_deadline_not_bound'):
            prepare_create(dict(self.event,text='请各工班长传达安全通知，截止11月30日。'),self.evidence,self.user,self.now)
