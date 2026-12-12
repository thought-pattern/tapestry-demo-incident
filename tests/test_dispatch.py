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

    def test_deduplicates_repeated_deliveries(self):
        payload = {
            "tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"
        }
        id1 = accept_delivery(self.db, payload)
        id2 = accept_delivery(self.db, payload)
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_distinguishes_events_per_tenant(self):
        # Same event ID, different tenants
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        id2 = record_dispatch(self.db, "south", "evt-1", "order-2")
        self.assertNotEqual(id1, id2)
        self.assertEqual(len(self.rows()), 2)

    def test_distinguishes_events_for_same_order(self):
        # Different event IDs, same order, same tenant
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        id2 = record_dispatch(self.db, "north", "evt-2", "order-1")
        self.assertNotEqual(id1, id2)
        self.assertEqual(len(self.rows()), 2)

    def test_preserves_historical_duplicates_and_returns_earliest(self):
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

        # Get the ID of the first record
        with closing(sqlite3.connect(self.db)) as conn:
            first_id = conn.execute(
                "SELECT id FROM dispatch_requests WHERE tenant_id='north' AND event_id='evt-1' ORDER BY id ASC LIMIT 1"
            ).fetchone()[0]

        # Attempt to record the same delivery
        res_id = record_dispatch(self.db, "north", "evt-1", "order-1")
        
        self.assertEqual(res_id, first_id)
        # Ensure no new record was created
        self.assertEqual(len(self.rows()), 2)


if __name__ == "__main__":
    unittest.main()
