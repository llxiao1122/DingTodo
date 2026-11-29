import hashlib
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path
import review_store as store
from receive import receive
from reconcile_receipts import reconcile
from test_sql_decision import Connection


class ReceiveTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = store.connect(str(Path(self.tmp.name)/'state.db'))
        self.addCleanup(self.db.close)
        self.sql = Connection()
        self.sql.close = lambda: None
        snapshot = {'action': self.sql.action, 'source_sha256': hashlib.sha256(self.sql.text.encode()).hexdigest()}
        store.stage(self.db, 1, snapshot)
        store.begin_delivery(self.db, 1)
        store.finish_delivery(self.db, 1, 44)
        self.update = {'update_id': 123, 'message': {'message_id': 10, 'from': {'id': 42, 'is_bot': False}, 'chat': {'id': 42, 'type': 'private'}, 'reply_to_message': {'message_id': 44}, 'text': 'REVIEW 1 不建单 原因'}}

    def test_receipt_and_replay(self):
        self.assertEqual(receive(self.db,lambda: self.sql,self.update,42), 'recorded')
        self.assertEqual(receive(self.db,lambda: self.sql,self.update,42), 'recorded')
        self.assertEqual(len(self.sql.events), 1)
        self.assertEqual(self.db.execute('SELECT count(*) FROM decision_history').fetchone()[0], 1)

    def test_connection_failure_receipt_recovers_without_user_repeating(self):
        def unavailable():
            raise OSError('offline')
        with self.assertRaises(OSError):
            receive(self.db, unavailable, self.update, 42)
        self.assertEqual(reconcile(self.db, lambda: self.sql), {'recorded': 1, 'failed': []})
        self.assertEqual(len(self.sql.events), 1)

    def test_plain_agreement_is_bound_to_replied_handoff(self):
        self.update['message']['text'] = '同意'
        self.assertEqual(receive(self.db, lambda: self.sql, self.update, 42), 'recorded')
        self.assertEqual(self.db.execute('SELECT decision FROM handoff WHERE action_id=1').fetchone()[0], 'create')
        self.assertEqual(receive(self.db, lambda: self.sql, self.update, 42), 'recorded')
        self.assertEqual(len(self.sql.events), 1)

    def test_natural_reply_uses_classifier_once_and_replays_recorded_result(self):
        self.update['message']['text'] = '这个事情帮我建一个待办吧'
        with patch('receive.classify_reply', return_value='create') as classify:
            self.assertEqual(receive(self.db, lambda: self.sql, self.update, 42), 'recorded')
            self.assertEqual(receive(self.db, lambda: self.sql, self.update, 42), 'recorded')
            self.assertEqual(classify.call_count, 1)
        self.assertEqual(len(self.sql.events), 1)

    def test_unclear_reply_does_not_record(self):
        self.update['message']['text'] = '如果明天还没做再说'
        with patch('receive.classify_reply', return_value=None):
            self.assertEqual(receive(self.db, lambda: self.sql, self.update, 42), 'clarify')
        self.assertEqual(len(self.sql.events), 0)

    def test_sql_failure_never_claims_recorded(self):
        self.sql.text = 'changed'
        with self.assertRaisesRegex(ValueError, 'source_changed'):
            receive(self.db,lambda: self.sql,self.update,42)
        self.assertEqual(self.db.execute('SELECT count(*) FROM decision_history').fetchone()[0], 1)
        self.assertEqual(len(self.sql.events), 0)
        self.sql.text = '原文'
        self.assertEqual(receive(self.db,lambda: self.sql,self.update,42), 'recorded')


if __name__ == '__main__': unittest.main()
