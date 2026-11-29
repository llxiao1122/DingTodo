"""Run only against an explicitly configured disposable MySQL container."""
import hashlib
import os
import threading
import unittest
from pathlib import Path

try:
    import pymysql
except ImportError:
    pymysql = None
from sql_decision import record_decision
from apply_ignore import apply_ignore
from authorize_create import authorize_create
from apply_decisions import apply_recorded_ignores
from review_store import connect as local_connect, stage, begin_delivery, finish_delivery, record_decision as local_decision


@unittest.skipUnless(os.environ.get('REVIEW_TEST_MYSQL_PORT') and pymysql, 'disposable mysql not configured')
class MysqlTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.kw = dict(host='127.0.0.1', port=int(os.environ['REVIEW_TEST_MYSQL_PORT']), user='root', password='', database='review_test', cursorclass=pymysql.cursors.DictCursor, autocommit=True)
        db = pymysql.connect(**cls.kw)
        with db.cursor() as cur:
            cur.execute('CREATE TABLE message_action (id BIGINT PRIMARY KEY,status VARCHAR(30),conversation_id VARCHAR(100),message_id VARCHAR(100),business_key VARCHAR(100),updated_at VARCHAR(100),external_task_id VARCHAR(100),duplicate_of_action_id BIGINT,parent_action_id BIGINT,last_error VARCHAR(100)) ENGINE=InnoDB')
            cur.execute('CREATE TABLE message_inbox (conversation_id VARCHAR(100),message_id VARCHAR(100),text TEXT, PRIMARY KEY(conversation_id,message_id)) ENGINE=InnoDB')
            cur.execute(Path(__file__).with_name('review_decision.sql').read_text())
        db.close()

    def test_apply_ignore_atomic_and_idempotent(self):
        conn = pymysql.connect(**dict(self.kw, autocommit=False))
        with conn.cursor() as cur:
            cur.execute("INSERT INTO message_action VALUES (2,'REVIEW','c2','m2',NULL,'v',NULL,NULL,NULL,'pi_business_review')")
            cur.execute("INSERT INTO message_inbox VALUES ('c2','m2','hello')")
        conn.commit()
        expected = dict(id=2,status='REVIEW',conversation_id='c2',message_id='m2',business_key=None,updated_at='v',source_sha256=hashlib.sha256(b'hello').hexdigest())
        record_decision(conn, dict(action_id=2,actor=42,message_id=5,update_id=22,decision='ignore',text=''), expected)
        local = local_connect(':memory:')
        stage(local, 2, {'action': {key: value for key, value in expected.items() if key != 'source_sha256'}, 'source_sha256': expected['source_sha256']})
        begin_delivery(local, 2)
        finish_delivery(local, 2, 5)
        local_decision(local, 2, 42, 42, 22, 5, 'ignore', '')
        factory = lambda: pymysql.connect(**dict(self.kw, autocommit=False))
        self.assertEqual(apply_recorded_ignores(local, factory)['outcomes'][0]['status'], 'applied')
        self.assertEqual(apply_recorded_ignores(local, factory)['outcomes'][0]['status'], 'already_applied')
        local.close()
        with conn.cursor() as cur:
            cur.execute('SELECT status FROM message_action WHERE id=2')
            self.assertEqual(cur.fetchone()['status'], 'IGNORED')
        conn.close()

    def test_ignore_rejects_changed_source_without_status_change(self):
        conn = pymysql.connect(**dict(self.kw, autocommit=False))
        with conn.cursor() as cur:
            cur.execute("INSERT INTO message_action VALUES (3,'REVIEW','c3','m3',NULL,'v',NULL,NULL,NULL,'pi_business_review')")
            cur.execute("INSERT INTO message_inbox VALUES ('c3','m3','hello')")
        conn.commit()
        expected = dict(id=3,status='REVIEW',conversation_id='c3',message_id='m3',business_key=None,updated_at='v',source_sha256=hashlib.sha256(b'hello').hexdigest())
        record_decision(conn, dict(action_id=3,actor=42,message_id=5,update_id=33,decision='ignore',text=''), expected)
        with conn.cursor() as cur:
            cur.execute("UPDATE message_inbox SET text='changed' WHERE conversation_id='c3'")
        conn.commit()
        with self.assertRaisesRegex(ValueError, 'source_changed'):
            apply_ignore(conn, 33, expected)
        with conn.cursor() as cur:
            cur.execute('SELECT status FROM message_action WHERE id=3')
            self.assertEqual(cur.fetchone()['status'], 'REVIEW')
            cur.execute('SELECT applied_at FROM message_action_telegram_decision WHERE telegram_update_id=33')
            self.assertIsNone(cur.fetchone()['applied_at'])
        conn.close()

    def test_create_authorization_checks_source_and_never_repeats_claim(self):
        conn = pymysql.connect(**dict(self.kw, autocommit=False))
        with conn.cursor() as cur:
            cur.execute("INSERT INTO message_action VALUES (4,'REVIEW','c4','m4',NULL,'v',NULL,NULL,NULL,'pi_business_review')")
            cur.execute("INSERT INTO message_inbox VALUES ('c4','m4','hello')")
        conn.commit()
        expected = dict(id=4,status='REVIEW',conversation_id='c4',message_id='m4',business_key=None,updated_at='v',source_sha256=hashlib.sha256(b'hello').hexdigest())
        record_decision(conn, dict(action_id=4,actor=42,message_id=5,update_id=44,decision='create',text='同意'), expected)
        self.assertEqual(authorize_create(conn, 44, expected)['status'], 'authorized')
        with conn.cursor() as cur:
            cur.execute("UPDATE message_inbox SET text='changed' WHERE conversation_id='c4'")
        conn.commit()
        with self.assertRaisesRegex(ValueError, 'source_changed'):
            authorize_create(conn, 44, expected)
        with conn.cursor() as cur:
            cur.execute("UPDATE message_action SET status='CLAIMED',business_key='new' WHERE id=4")
        conn.commit()
        self.assertTrue(authorize_create(conn, 44, expected)['reconciliation_required'])
        conn.close()

    def test_concurrent_conflicting_final_decisions(self):
        db = pymysql.connect(**self.kw)
        with db.cursor() as cur:
            cur.execute("INSERT INTO message_action VALUES (1,'REVIEW','c','m','b','v',NULL,NULL,NULL,NULL)")
            cur.execute("INSERT INTO message_inbox VALUES ('c','m','hello')")
        db.close()
        expected = dict(id=1,status='REVIEW',conversation_id='c',message_id='m',business_key='b',updated_at='v',source_sha256=hashlib.sha256(b'hello').hexdigest())
        barrier = threading.Barrier(2)
        outcomes = []
        def execute(update, decision):
            conn = pymysql.connect(**dict(self.kw, autocommit=False))
            try:
                barrier.wait()
                try:
                    record_decision(conn, dict(action_id=1,actor=42,message_id=5,update_id=update,decision=decision,text=''), expected)
                    outcomes.append('ok')
                except ValueError as exc:
                    outcomes.append(str(exc))
            finally:
                conn.close()
        workers = [threading.Thread(target=execute, args=(1,'create')),threading.Thread(target=execute,args=(2,'ignore'))]
        for worker in workers: worker.start()
        for worker in workers: worker.join()
        self.assertCountEqual(outcomes, ['ok','decision_already_final'])
        db = pymysql.connect(**self.kw)
        with db.cursor() as cur:
            cur.execute('SELECT COUNT(*) AS n FROM message_action_telegram_decision WHERE action_id=1')
            self.assertEqual(cur.fetchone()['n'], 1)
        db.close()
