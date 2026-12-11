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

    def test_idempotency_same_tenant_and_event(self):
        """Repeated deliveries with same tenant and event ID return the original ID."""
        payload = {"tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"}
        id1 = accept_delivery(self.db, payload)
        id2 = accept_delivery(self.db, payload)
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_distinct_tenants_same_event(self):
        """Same event ID in different tenants are treated as distinct."""
        id_north = accept_delivery(self.db, {"tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"})
        id_south = accept_delivery(self.db, {"tenant_id": "south", "event_id": "evt-1", "order_id": "order-2"})
        self.assertNotEqual(id_north, id_south)
        self.assertEqual(len(self.rows()), 2)

    def test_distinct_events_same_order(self):
        """Different event IDs can refer to the same order and must remain distinct."""
        id1 = accept_delivery(self.db, {"tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"})
        id2 = accept_delivery(self.db, {"tenant_id": "north", "event_id": "evt-2", "order_id": "order-1"})
        self.assertNotEqual(id1, id2)
        self.assertEqual(len(self.rows()), 2)

    def test_historical_duplicates_use_earliest_id(self):
        """If historical duplicates exist, use the earliest existing dispatch ID."""
        # Manually insert duplicates to simulate historical state
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute("INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES ('north', 'evt-1', 'order-1')")
            conn.execute("INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES ('north', 'evt-1', 'order-1')")
            conn.commit()
        
        rows = self.rows()
        earliest_id = rows[0][0]
        
        # New delivery should return the earliest ID
        dispatch_id = accept_delivery(self.db, {"tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"})
        self.assertEqual(dispatch_id, earliest_id)
        self.assertEqual(len(self.rows()), 2)

    def test_concurrent_delivery(self):
        """Prevents duplicates during concurrent delivery."""
        payload = {"tenant_id": "north", "event_id": "evt-concurrent", "order_id": "order-concurrent"}
        
        def deliver():
            return accept_delivery(self.db, payload)

        with ThreadPoolExecutor(max_workers=10) as executor:
            results = list(executor.map(lambda _: deliver(), range(10)))
        
        first_id = results[0]
        for rid in results:
            self.assertEqual(rid, first_id)
        
        self.assertEqual(len(self.rows()), 1)

    def test_fix_persists_across_restarts(self):
        """Verify that idempotency is maintained across separate connection lifecycles."""
        payload = {"tenant_id": "north", "event_id": "evt-restart", "order_id": "order-restart"}
        
        # First delivery: opens connection, writes, closes connection
        id1 = accept_delivery(self.db, payload)
        
        # Explicitly verify that the record is persisted on disk using a fresh connection
        # to simulate that the original process memory is gone and we are relying on the DB.
        with closing(sqlite3.connect(self.db)) as conn:
            row = conn.execute(
                "SELECT id FROM dispatch_requests WHERE tenant_id = ? AND event_id = ?",
                (payload['tenant_id'], payload['event_id'])
            ).fetchone()
            self.assertIsNotNone(row, "Record should be persisted on disk")
            self.assertEqual(row[0], id1, "Persisted ID should match the returned ID")
        
        # Second delivery: simulate a new process start
        id2 = accept_delivery(self.db, payload)
        
        self.assertEqual(id1, id2, "Second delivery after 'restart' should return the same ID")
        self.assertEqual(len(self.rows()), 1, "No duplicate record should have been created")

    def test_conflicting_order_id_raises_error(self):
        """A delivery with same tenant and event ID but different order ID should raise ValueError."""
        # First delivery
        id1 = record_dispatch(self.db, "north", "evt-conflict", "order-1")
        
        # Second delivery with same tenant/event but different order
        with self.assertRaises(ValueError) as cm:
            record_dispatch(self.db, "north", "evt-conflict", "order-2")
        
        self.assertIn("conflicting order_id", str(cm.exception).lower())
        # Ensure no new record was created
        self.assertEqual(len(self.rows()), 1)


if __name__ == "__main__":
    unittest.main()
