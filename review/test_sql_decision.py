import hashlib
import unittest
from datetime import datetime
from sql_decision import record_decision


class Cursor:
    def __init__(self, conn):
        self.conn = conn
        self.result = None
        self.rowcount = 0
    def __enter__(self): return self
    def __exit__(self, *args): return False
    def execute(self, query, args):
        if query.startswith('SELECT id,status'):
            self.result = self.conn.action.copy()
        elif query.startswith('SELECT text'):
            self.result = {'text': self.conn.text}
        elif query.startswith('SELECT telegram_update_id'):
            self.result = self.conn.events.get(args[0])
        elif query.startswith('SELECT decision'):
            self.result = next(({'decision': x['decision']} for x in self.conn.events.values() if x['action_id'] == args[0] and x['decision'] != 'defer'), None)
        elif query.startswith('INSERT INTO'):
            keys = ('telegram_update_id','action_id','telegram_user_id','telegram_reply_message_id','decision','note','source_sha256')
            self.conn.events[args[0]] = dict(zip(keys, args))
            self.rowcount = 1
        else: raise AssertionError(query)
    def fetchone(self): return self.result


class Connection:
    def __init__(self):
        self.action = dict(id=1, status='REVIEW', conversation_id='c', message_id='m', business_key='b', updated_at='v', external_task_id=None, duplicate_of_action_id=None, parent_action_id=None)
        self.text = '原文'
        self.events = {}
        self.commits = 0
        self.rollbacks = 0
    def cursor(self): return Cursor(self)
    def commit(self): self.commits += 1
    def rollback(self): self.rollbacks += 1


class DecisionSqlTest(unittest.TestCase):
    def setUp(self):
        self.conn = Connection()
        self.expected = dict(self.conn.action, source_sha256=hashlib.sha256(self.conn.text.encode()).hexdigest())
        self.evidence = dict(action_id=1, actor=42, message_id=8, update_id=9, decision='ignore', text='说明')
    def test_idempotent_and_final(self):
        self.assertTrue(record_decision(self.conn, self.evidence, self.expected))
        self.assertFalse(record_decision(self.conn, self.evidence, self.expected))
        with self.assertRaisesRegex(ValueError, 'decision_already_final'):
            record_decision(self.conn, dict(self.evidence, update_id=10, decision='create'), self.expected)
        self.assertEqual(len(self.conn.events), 1)
        self.assertEqual(self.conn.rollbacks, 1)
    def test_committed_receipt_replays_after_action_changes(self):
        self.assertTrue(record_decision(self.conn, self.evidence, self.expected))
        self.conn.action['status'] = 'IGNORED'
        self.conn.action['updated_at'] = 'later'
        self.assertFalse(record_decision(self.conn, self.evidence, self.expected))
        with self.assertRaisesRegex(ValueError, 'update_conflict'):
            record_decision(self.conn, dict(self.evidence, decision='create'), self.expected)

    def test_stale_and_changed_source_fail_closed(self):
        self.conn.action['updated_at'] = 'new'
        with self.assertRaisesRegex(ValueError, 'action_changed'):
            record_decision(self.conn, self.evidence, self.expected)
        self.conn.action['updated_at'] = 'v'
        self.conn.text = 'changed'
        with self.assertRaisesRegex(ValueError, 'source_changed'):
            record_decision(self.conn, self.evidence, self.expected)
        self.assertEqual(self.conn.events, {})
    def test_datetime_matches_json_adapter_iso(self):
        self.conn.action['updated_at'] = datetime(2026, 11, 29, 18, 0, 0, 123456)
        self.expected['updated_at'] = '2026-11-29T18:00:00.123456'
        self.assertTrue(record_decision(self.conn, self.evidence, self.expected))

    def test_defer_then_final(self):
        self.assertTrue(record_decision(self.conn, dict(self.evidence, decision='defer'), self.expected))
        self.assertTrue(record_decision(self.conn, dict(self.evidence, update_id=10), self.expected))
        self.assertEqual(len(self.conn.events), 2)


if __name__ == '__main__': unittest.main()
