import json
import unittest
from datetime import datetime
from handoff_cycle import run_cycle
from review_store import connect
from test_scan_reviews import Adapter


class Response:
    def __enter__(self): return self
    def __exit__(self, *args): pass
    def read(self, limit): return json.dumps({'ok':True,'result':{'message_id':88,'chat':{'id':42}}}).encode()


class CycleTest(unittest.TestCase):
    def test_rescan_never_sends_twice(self):
        db = connect(':memory:')
        calls = []
        def send(request, timeout):
            calls.append(request)
            return Response()
        args = (db, Adapter(), datetime(2026,11,29,17), 'test-token', 42, send)
        self.assertEqual(run_cycle(*args)['outcomes'][0]['status'], 'sent')
        self.assertEqual(run_cycle(*args)['outcomes'][0]['status'], 'not_claimed')
        self.assertEqual(len(calls), 1)
        db.close()

    def test_incomplete_scan_never_sends(self):
        db = connect(':memory:')
        with self.assertRaises(ValueError):
            run_cycle(db, Adapter(True), datetime(2026,11,29,17), 'test-token', 42, lambda *a, **k: self.fail('sent'))
        db.close()
