import importlib.util
import subprocess
import unittest
from pathlib import Path
from unittest.mock import patch


class JudgeFailureTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location('candidate_judge', Path(__file__).parent.parent / 'pi_scan_judge.py')
        cls.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.module)

    def test_failed_request_not_returned_as_business_review(self):
        judge = self.module.make_judge({})
        event = {'text':'内容', 'context_status':'complete', 'create_time':'2026-11-29T18:00:00'}
        with patch.object(self.module.subprocess, 'run', side_effect=subprocess.TimeoutExpired('pi', 60)):
            with self.assertRaisesRegex(RuntimeError, 'pi_judgment_failed'):
                judge(event)
        with self.assertRaisesRegex(ValueError, 'source_unavailable_for_judgment'):
            judge(dict(event, context_status='partial'))
