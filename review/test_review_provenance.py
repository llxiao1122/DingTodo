import importlib.util
import unittest
from unittest.mock import patch
from pathlib import Path


class ProvenanceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = Path(__file__).parent.parent / 'pi_execution_candidate.py'
        spec = importlib.util.spec_from_file_location('review_pi_execution', path)
        cls.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.module)

    def test_failed_and_invalid_judgments_are_not_business_review(self):
        event = {'conversation_id':'c', 'message_id':'m'}
        for judge in (lambda _: None, lambda _: (_ for _ in ()).throw(OSError('offline'))):
            with self.subTest(judge=judge), patch.object(self.module, '_read_one', return_value=None), patch.object(self.module, 'apply_saved_verdict') as apply:
                self.module.process_pi_event(object(), event, judge)
                self.assertEqual(apply.call_args.kwargs['review_reason'], 'pi_judge_unavailable')

    def test_valid_review_is_business_review(self):
        with patch.object(self.module, '_read_one', return_value=None), patch.object(self.module, 'apply_saved_verdict') as apply:
            self.module.process_pi_event(object(), {'conversation_id':'c','message_id':'m'}, lambda _: {'decision':'REVIEW','evidence':None,'link_ref':None})
            self.assertEqual(apply.call_args.kwargs['review_reason'], 'pi_business_review')
