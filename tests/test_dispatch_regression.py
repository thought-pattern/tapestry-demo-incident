import sqlite3
import tempfile
import unittest
import concurrent.futures
from pathlib import Path
from unittest.mock import patch, MagicMock
from dispatch.store import initialize, record_dispatch
from dispatch.webhooks import accept_delivery

class DispatchRegressionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / "dispatch.sqlite3"
        initialize(self.db)

    def test_concurrent_deliveries(self):
        """Verify that concurrent deliveries for the same event only create one record."""
        payload = {
            "tenant_id": "north",
            "event_id": "evt-concurrent",
            "order_id": "order-concurrent"
        }
        
        num_threads = 20
        with concurrent.futures.ThreadPoolExecutor(max_workers=num_threads) as executor:
            futures = [executor.submit(accept_delivery, self.db, payload) for _ in range(num_threads)]
            results = [f.result() for f in futures]
        
        # All threads should have received the same dispatch ID
        first_id = results[0]
        for res_id in results:
            self.assertEqual(res_id, first_id)
        
        # Only one record should exist in the database
        with sqlite3.connect(self.db) as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM dispatch_requests WHERE tenant_id = 'north' AND event_id = 'evt-concurrent'"
            ).fetchone()[0]
            self.assertEqual(count, 1)

    def test_persistence_across_restart(self):
        """Verify idempotency is maintained after a process restart (db re-initialization)."""
        payload = {
            "tenant_id": "north",
            "event_id": "evt-restart",
            "order_id": "order-restart"
        }
        
        # First delivery
        id1 = accept_delivery(self.db, payload)
        
        # Simulate restart: Re-initialize the database (which should be a no-op for existing tables)
        initialize(self.db)
        
        # Second delivery
        id2 = accept_delivery(self.db, payload)
        
        self.assertEqual(id1, id2)
        
        with sqlite3.connect(self.db) as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM dispatch_requests WHERE tenant_id = 'north' AND event_id = 'evt-restart'"
            ).fetchone()[0]
            self.assertEqual(count, 1)

    def test_historical_duplicates(self):
        """Verify that the earliest ID is returned when historical duplicates exist."""
        tenant = "north"
        event = "evt-hist"
        order = "order-hist"
        
        # Manually create historical duplicates
        with sqlite3.connect(self.db) as conn:
            conn.execute("INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)", (tenant, event, order))
            id1 = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
            conn.execute("INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)", (tenant, event, order))
            id2 = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
            conn.commit()
        
        # The fix should return the earliest ID (id1)
        dispatch_id = record_dispatch(self.db, tenant, event, order)
        self.assertEqual(dispatch_id, id1)
        
        # And should not have created a third record
        with sqlite3.connect(self.db) as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM dispatch_requests WHERE tenant_id = ? AND event_id = ?", (tenant, event)
            ).fetchone()[0]
            self.assertEqual(count, 2)

    def test_distinct_events_same_order(self):
        """Verify that different event IDs for the same order remain distinct."""
        tenant = "north"
        order = "order-shared"
        
        id1 = record_dispatch(self.db, tenant, "evt-1", order)
        id2 = record_dispatch(self.db, tenant, "evt-2", order)
        
        self.assertNotEqual(id1, id2)
        
        with sqlite3.connect(self.db) as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM dispatch_requests WHERE order_id = ?", (order,)
            ).fetchone()[0]
            self.assertEqual(count, 2)

    def test_different_tenants_same_event(self):
        """Verify that the same event ID in different tenants is treated as distinct."""
        event = "evt-shared"
        order = "order-shared"
        
        id1 = record_dispatch(self.db, "north", event, order)
        id2 = record_dispatch(self.db, "south", event, order)
        
        self.assertNotEqual(id1, id2)

    @patch('dispatch.store.sqlite3.connect')
    def test_rollback_does_not_mask_original_exception(self, mock_connect):
        """Verify that a failure during ROLLBACK does not mask the original database exception."""
        mock_conn = MagicMock()
        mock_connect.return_value = mock_conn
        
        # Setup execute to: 
        # 1. Succeed for BEGIN EXCLUSIVE
        # 2. Raise ValueError for the SELECT query
        # 3. Raise sqlite3.OperationalError for the ROLLBACK call
        mock_conn.execute.side_effect = [
            None, # BEGIN EXCLUSIVE
            ValueError("Original Error"), # SELECT
            sqlite3.OperationalError("no transaction is active") # ROLLBACK
        ]
        
        with self.assertRaises(ValueError) as cm:
            record_dispatch(self.db, "tenant", "event", "order")
        
        self.assertEqual(str(cm.exception), "Original Error")

if __name__ == "__main__":
    unittest.main()
