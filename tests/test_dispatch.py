import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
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

    def test_idempotency(self):
        """Repeated deliveries with same tenant and event must return same ID."""
        payload = {
            "tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"
        }
        id1 = accept_delivery(self.db, payload)
        id2 = accept_delivery(self.db, payload)
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_idempotency_across_restart(self):
        """Repeated deliveries after a 'process restart' must return same ID."""
        payload = {
            "tenant_id": "north", "event_id": "evt-restart", "order_id": "order-restart"
        }
        # First run: create record
        id1 = accept_delivery(self.db, payload)
        
        # Simulate restart: accept_delivery opens a fresh connection to the same DB file
        id2 = accept_delivery(self.db, payload)
        
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_idempotency_with_historical_duplicates(self):
        """If duplicates exist, use the earliest ID."""
        # Manually insert duplicates
        with closing(sqlite3.connect(self.db)) as conn:
            with conn:
                conn.execute(
                    "INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)",
                    ("north", "evt-1", "order-1")
                )
                conn.execute(
                    "INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)",
                    ("north", "evt-1", "order-1")
                )
        
        rows = self.rows()
        earliest_id = rows[0][0]
        self.assertEqual(len(rows), 2)

        payload = {
            "tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"
        }
        result_id = accept_delivery(self.db, payload)
        self.assertEqual(result_id, earliest_id)
        self.assertEqual(len(self.rows()), 2)

    def test_tenant_isolation(self):
        """Same event ID in different tenants must be distinct."""
        payload_north = {
            "tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"
        }
        payload_south = {
            "tenant_id": "south", "event_id": "evt-1", "order_id": "order-1"
        }
        id_north = accept_delivery(self.db, payload_north)
        id_south = accept_delivery(self.db, payload_south)
        self.assertNotEqual(id_north, id_south)
        self.assertEqual(len(self.rows()), 2)

    def test_distinct_events_same_order(self):
        """Different event IDs for the same order must remain distinct."""
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        id2 = record_dispatch(self.db, "north", "evt-2", "order-1")
        self.assertNotEqual(id1, id2)
        self.assertEqual(len(self.rows()), 2)

    def test_concurrent_idempotency(self):
        """Concurrent deliveries of same event must not create duplicates."""
        payload = {
            "tenant_id": "north", "event_id": "evt-concurrent", "order_id": "order-concurrent"
        }
        
        def deliver():
            return accept_delivery(self.db, payload)

        with ThreadPoolExecutor(max_workers=10) as executor:
            # Submit multiple concurrent delivery attempts
            futures = [executor.submit(deliver) for _ in range(20)]
            results = [f.result() for f in futures]

        # All results must be the same ID
        self.assertEqual(len(set(results)), 1)
        # Only one record should exist in the DB
        self.assertEqual(len(self.rows()), 1)


if __name__ == "__main__":
    unittest.main()
