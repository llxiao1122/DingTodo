import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path
import review_store as store


class StoreTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = store.connect(str(Path(self.tmp.name) / 'state.sqlite'))
        self.addCleanup(self.db.close)
        store.stage(self.db, 1, {'source': 'example'})

    def test_once_and_identity_binding(self):
        self.assertTrue(store.begin_delivery(self.db, 1))
        self.assertFalse(store.begin_delivery(self.db, 1))
        self.assertTrue(store.finish_delivery(self.db, 1, 44))
        with self.assertRaises(ValueError):
            store.record_decision(self.db, 1, 99, 42, 100, 44, 'create', 'yes')
        with self.assertRaises(ValueError):
            store.record_decision(self.db, 1, 42, 42, 100, 45, 'create', 'yes')
        self.assertTrue(store.record_decision(self.db, 1, 42, 42, 100, 44, 'create', 'yes'))
        self.assertFalse(store.record_decision(self.db, 1, 42, 42, 100, 44, 'create', 'yes'))
        with self.assertRaises(ValueError):
            store.record_decision(self.db, 1, 42, 42, 101, 44, 'ignore', 'no')
        self.assertTrue(store.begin_apply(self.db, 1))
        self.assertFalse(store.begin_apply(self.db, 1))

    def test_defer_can_be_followed_by_final_decision_with_history(self):
        store.begin_delivery(self.db, 1)
        store.finish_delivery(self.db, 1, 44)
        self.assertTrue(store.record_decision(self.db, 1, 42, 42, 100, 44, 'defer', '稍后'))
        self.assertFalse(store.begin_apply(self.db, 1))
        self.assertTrue(store.record_decision(self.db, 1, 42, 42, 101, 44, 'ignore', '不需要'))
        self.assertFalse(store.record_decision(self.db, 1, 42, 42, 100, 44, 'defer', '稍后'))
        self.assertEqual(self.db.execute('SELECT count(*) FROM decision_history').fetchone()[0], 2)
        self.assertTrue(store.begin_apply(self.db, 1))

    def test_concurrent_delivery_claim_has_single_winner(self):
        path = str(Path(self.tmp.name) / 'state.sqlite')
        barrier = threading.Barrier(2)
        results = []
        def claim():
            db = store.connect(path)
            try:
                barrier.wait()
                results.append(store.begin_delivery(db, 1))
            finally:
                db.close()
        threads = [threading.Thread(target=claim) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertCountEqual(results, [True, False])

    def test_source_change_and_crash_fail_closed(self):
        with self.assertRaises(ValueError):
            store.stage(self.db, 1, {'source': 'changed'})
        self.assertTrue(store.begin_delivery(self.db, 1))
        self.assertFalse(store.begin_delivery(self.db, 1))
        with self.assertRaises(ValueError):
            store.record_decision(self.db, 1, 42, 42, 100, 44, 'ignore', 'no')


if __name__ == '__main__':
    unittest.main()
