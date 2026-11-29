import unittest
from datetime import datetime
from scan_reviews import read_candidates


class Adapter:
    def __init__(self, bad=False): self.bad = bad
    def query(self, request):
        if request['view'] == 'actions':
            assert request['action_status'] == 'REVIEW'
            row = {'id':1,'status':'REVIEW','action_key':'todo','conversation_id':'c','message_id':'m','business_key':'b','last_error':'pi_business_review','updated_at':'v','created_at':'2026-11-29T18:00:00'}
            return {'view':'actions','rows':[row], 'returned_count':1,'has_more':self.bad,'next_page_token':None}
        source = {'conversation_id':'c','message_id':'m','group_name':'群','sender_name':'甲','message_time':'18:00','text':'内容'}
        return {'view':'message','rows':[source], 'returned_count':1,'matched_count':1,'has_more':False}


class ScanTest(unittest.TestCase):
    def test_complete_scan(self):
        candidates, errors = read_candidates(Adapter(), datetime(2026,11,29,17))
        self.assertEqual(len(candidates), 1)
        self.assertEqual(errors, [])
    def test_incomplete_scan_fails_before_return(self):
        with self.assertRaisesRegex(ValueError, 'invalid_cursor'):
            read_candidates(Adapter(True), datetime(2026,11,29,17))


if __name__ == '__main__': unittest.main()
