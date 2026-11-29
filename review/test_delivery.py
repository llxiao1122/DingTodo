import io
import json
import tempfile
import unittest
from pathlib import Path
import delivery
import review_store


class DeliveryTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = review_store.connect(str(Path(self.tmp.name) / 'state.db'))
        self.addCleanup(self.db.close)
        review_store.stage(self.db, 1, {'text': 'example'})

    def test_success_is_not_sent_twice(self):
        calls = []
        def transport(request, timeout):
            calls.append(json.loads(request.data))
            return io.BytesIO(b'{"ok":true,"result":{"message_id":44,"chat":{"id":42}}}')
        self.assertEqual(delivery.send_review(self.db, 1, 'secret', 42, 'review', transport), 'sent')
        self.assertEqual(delivery.send_review(self.db, 1, 'secret', 42, 'review', transport), 'not_claimed')
        self.assertEqual(len(calls), 1)

    def test_ambiguous_network_failure_not_retried(self):
        def fail(request, timeout):
            raise TimeoutError('unknown')
        self.assertEqual(delivery.send_review(self.db, 1, 'secret', 42, 'review', fail), 'unknown')
        self.assertEqual(delivery.send_review(self.db, 1, 'secret', 42, 'review', fail), 'not_claimed')
        self.assertEqual(self.db.execute('SELECT delivery_state FROM handoff').fetchone()[0], 'sending')


if __name__ == '__main__':
    unittest.main()
