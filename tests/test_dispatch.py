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

    def test_duplicate_delivery_returns_same_id(self):
        """Repeated deliveries with same tenant and event ID must return original ID."""
        a = record_dispatch(self.db, "north", "evt-1", "order-1")
        b = record_dispatch(self.db, "north", "evt-1", "order-1")
        self.assertEqual(a, b)
        self.assertEqual(len(self.rows()), 1)

    def test_duplicate_delivery_different_tenants(self):
        """Event IDs are only unique within a tenant."""
        a = record_dispatch(self.db, "north", "evt-1", "order-1")
        b = record_dispatch(self.db, "south", "evt-1", "order-1")
        self.assertNotEqual(a, b)
        self.assertEqual(len(self.rows()), 2)

    def test_different_events_same_order(self):
        """Different event IDs for the same order must remain distinct."""
        a = record_dispatch(self.db, "north", "evt-1", "order-1")
        b = record_dispatch(self.db, "north", "evt-2", "order-1")
        self.assertNotEqual(a, b)
        self.assertEqual(len(self.rows()), 2)

    def test_duplicate_delivery_historical_duplicates(self):
        """Use the earliest existing dispatch ID for an event if duplicates exist."""
        # Manually insert duplicates to simulate historical state
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute(
                "INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)",
                ("north", "evt-1", "order-1")
            )
            conn.execute(
                "INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)",
                ("north", "evt-1", "order-1")
            )
            conn.commit()
        
        rows = self.rows()
        earliest_id = rows[0][0]
        
        # Record dispatch should return the earliest ID
        dispatch_id = record_dispatch(self.db, "north", "evt-1", "order-1")
        self.assertEqual(dispatch_id, earliest_id)
        # Should not create a new record
        self.assertEqual(len(self.rows()), 2)


if __name__ == "__main__":
    unittest.main()
