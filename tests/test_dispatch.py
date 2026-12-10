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

    def test_repeated_delivery_returns_same_id(self):
        # First delivery
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        # Second delivery with same tenant and event
        id2 = record_dispatch(self.db, "north", "evt-1", "order-1")
        
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_repeated_delivery_persistence(self):
        """Verify repeated delivery returns same ID across different connections (simulating restart)."""
        tenant, event, order = "north", "evt-persist", "order-persist"
        
        # First delivery (uses its own connection)
        id1 = record_dispatch(self.db, tenant, event, order)
        
        # Ensure it is persisted
        self.assertEqual(len(self.rows()), 1)
        
        # Second delivery (uses its own connection)
        id2 = record_dispatch(self.db, tenant, event, order)
        
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_historical_duplicates_return_earliest_id(self):
        # Manually insert duplicates into the database
        with closing(sqlite3.connect(self.db)) as conn:
            with conn:
                conn.execute(
                    "INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)",
                    ("north", "evt-dup", "order-1")
                )
                conn.execute(
                    "INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)",
                    ("north", "evt-dup", "order-1")
                )
        
        # Find the IDs of the duplicates and capture the state
        rows_before = self.rows()
        earliest_id = rows_before[0][0]
        
        # record_dispatch should return the earliest ID and create no new record
        returned_id = record_dispatch(self.db, "north", "evt-dup", "order-1")
        
        self.assertEqual(returned_id, earliest_id)
        # Verify existing records are strictly unchanged
        self.assertEqual(self.rows(), rows_before)

    def test_different_tenants_same_event_are_distinct(self):
        id_north = record_dispatch(self.db, "north", "evt-1", "order-1")
        id_south = record_dispatch(self.db, "south", "evt-1", "order-1")
        
        self.assertNotEqual(id_north, id_south)
        self.assertEqual(len(self.rows()), 2)

    def test_different_events_same_order_are_distinct(self):
        id_evt1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        id_evt2 = record_dispatch(self.db, "north", "evt-2", "order-1")
        
        self.assertNotEqual(id_evt1, id_evt2)
        self.assertEqual(len(self.rows()), 2)

    def test_concurrent_deliveries(self):
        tenant = "north"
        event = "evt-concurrent"
        order = "order-concurrent"
        
        def do_dispatch():
            return record_dispatch(self.db, tenant, event, order)
        
        with ThreadPoolExecutor(max_workers=10) as executor:
            # Submit multiple concurrent requests for the same event
            futures = [executor.submit(do_dispatch) for _ in range(20)]
            results = [f.result() for f in futures]
        
        # All results should be the same ID
        first_id = results[0]
        for res in results:
            self.assertEqual(res, first_id)
        
        # Only one record should have been created
        self.assertEqual(len(self.rows()), 1)


if __name__ == "__main__":
    unittest.main()
