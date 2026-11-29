import hashlib
import unittest
from unittest.mock import patch
from execute_create import execute_create


class StubConnection:
    def close(self): pass


class StubAdapter:
    def __init__(self, text): self.text = text
    def query(self, request):
        return {'view':'message','matched_count':1,'returned_count':1,'has_more':False,'rows':[{'conversation_id':'c','message_id':'m','text':self.text,'message_time':'2026-11-29T10:00:00','sender_name':'张','group_name':'群'}]}


class StubProcessor:
    self_user = {'name':'李林骁','user_id':'self'}


class ExecuteCreateTest(unittest.TestCase):
    def test_authorized_create_uses_existing_claim_path(self):
        text = '请各工班长传达安全通知。'
        expected = {'id':1,'conversation_id':'c','message_id':'m','source_sha256':hashlib.sha256(text.encode()).hexdigest()}
        evidence = {'audience':'各工班长','object':'安全通知','action':'传达','deadline':None}
        prior = {'id':1,'status':'REVIEW','updated_at':'v','business_key':None}
        with patch('execute_create.authorize_create',return_value={'status':'authorized','action':prior}), patch('execute_create.apply_saved_verdict',return_value={'status':'EXTERNAL_CREATED'}) as execute:
            result = execute_create(StubProcessor(), StubAdapter(text), StubConnection, 42, expected, lambda event: evidence)
            self.assertEqual(result['status'], 'EXTERNAL_CREATED')
            self.assertEqual(execute.call_args.kwargs['prior_review'], prior)
            self.assertTrue(execute.call_args.kwargs['owner_verified'])
    def test_claimed_stops_without_repeating_external_write(self):
        with patch('execute_create.authorize_create',return_value={'status':'CLAIMED','reconciliation_required':True}), patch('execute_create.apply_saved_verdict') as execute:
            result = execute_create(StubProcessor(), StubAdapter('x'), StubConnection, 42, {})
            self.assertTrue(result['reconciliation_required'])
            execute.assert_not_called()
