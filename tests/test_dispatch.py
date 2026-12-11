import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from dispatch.store import initialize, record_dispatch
from dispatch.webhooks import accept_delivery


class DispatchTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / "dispatch.sqlite3"
        initialize(self.db)

    def rows(self):
        with closing(sqlite3.connect(self.db)) as conn:
            return conn.execute(
                "SELECT id, tenant_id, event_id, order_id FROM dispatch_requests ORDER BY id"
            ).fetchall()

    def test_accepts_delivery(self):
        dispatch_id = accept_delivery(self.db, {
            "tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"
        })
        self.assertEqual(self.rows(), [(dispatch_id, "north", "evt-1", "order-1")])

    def test_accepts_distinct_orders(self):
        a = record_dispatch(self.db, "north", "evt-1", "order-1")
        b = record_dispatch(self.db, "north", "evt-2", "order-2")
        self.assertNotEqual(a, b)
        self.assertEqual(len(self.rows()), 2)

    def test_rejects_missing_fields(self):
        with self.assertRaises(ValueError):
            accept_delivery(self.db, {"tenant_id": "north", "event_id": "evt-1"})
        self.assertEqual(self.rows(), [])

    def test_initialization_preserves_existing_data(self):
        a = record_dispatch(self.db, "north", "evt-1", "order-1")
        initialize(self.db)
        self.assertEqual(self.rows(), [(a, "north", "evt-1", "order-1")])

    def test_deduplicates_after_restart(self):
        # Record a dispatch, simulate restart (re-initialize), then record again
        id1 = record_dispatch(self.db, "north", "evt-restart", "order-restart")
        initialize(self.db)
        id2 = record_dispatch(self.db, "north", "evt-restart", "order-restart")
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_deduplicates_same_tenant_event(self):
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        id2 = record_dispatch(self.db, "north", "evt-1", "order-1")
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_allows_same_event_different_tenant(self):
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        id2 = record_dispatch(self.db, "south", "evt-1", "order-2")
        self.assertNotEqual(id1, id2)
        self.assertEqual(len(self.rows()), 2)

    def test_allows_same_order_different_event(self):
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        id2 = record_dispatch(self.db, "north", "evt-2", "order-1")
        self.assertNotEqual(id1, id2)
        self.assertEqual(len(self.rows()), 2)

    def test_returns_earliest_id_for_historical_duplicates(self):
        # Manually insert duplicates to simulate historical data
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute(
                "INSERT INTO dispatch_requests (id, tenant_id, event_id, order_id) VALUES (10, 'north', 'evt-1', 'order-1')"
            )
            conn.execute(
                "INSERT INTO dispatch_requests (id, tenant_id, event_id, order_id) VALUES (20, 'north', 'evt-1', 'order-1')"
            )
            conn.commit()
        
        # Now try to record it again
        res = record_dispatch(self.db, "north", "evt-1", "order-1")
        self.assertEqual(res, 10)
        # Ensure no new record was created
        self.assertEqual(len(self.rows()), 2)

    def test_concurrent_deduplication(self):
        import concurrent.futures
        
        def task():
            return record_dispatch(self.db, "north", "evt-conc", "order-conc")
        
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as executor:
            results = list(executor.map(lambda f: f(), [task]*20))
            
        self.assertEqual(len(set(results)), 1)
        with closing(sqlite3.connect(self.db)) as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM dispatch_requests WHERE event_id = 'evt-conc'"
            ).fetchone()[0]
            self.assertEqual(count, 1)


if __name__ == "__main__":
    unittest.main()
