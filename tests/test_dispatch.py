import sqlite3
import tempfile
import unittest
import sys
import subprocess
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

    def test_duplicate_delivery_returns_original_id_and_no_new_record(self):
        # First delivery
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        # Duplicate delivery
        id2 = record_dispatch(self.db, "north", "evt-1", "order-1")
        
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_duplicate_delivery_persists_after_restart(self):
        # First delivery
        id1 = record_dispatch(self.db, "north", "evt-restart", "order-restart")
        
        # Derive the repository root path dynamically
        # The test is in tapestry-demo-incident/tests/test_dispatch.py
        # The root is tapestry-demo-incident/
        repo_root = Path(__file__).resolve().parents[1]
        
        # Simulate process restart by running the second delivery in a separate subprocess
        script = (
            f"import sys; "
            f"sys.path.append(r'{repo_root}'); "
            f"from dispatch.store import record_dispatch; "
            f"print(record_dispatch(r'{self.db}', 'north', 'evt-restart', 'order-restart'))"
        )
        
        result = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True, text=True
        )
        
        if result.returncode != 0:
            self.fail(f"Subprocess failed: {result.stderr}")
        
        id2 = int(result.stdout.strip())
        
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_different_tenants_same_event_id_are_distinct(self):
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        id2 = record_dispatch(self.db, "south", "evt-1", "order-2")
        
        self.assertNotEqual(id1, id2)
        self.assertEqual(len(self.rows()), 2)

    def test_different_events_same_order_are_distinct(self):
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        id2 = record_dispatch(self.db, "north", "evt-2", "order-1")
        
        self.assertNotEqual(id1, id2)
        self.assertEqual(len(self.rows()), 2)

    def test_historical_duplicates_preserved_and_earliest_used(self):
        # Manually create historical duplicates
        with closing(sqlite3.connect(self.db)) as conn:
            with conn:
                conn.execute(
                    "INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)",
                    ("north", "evt-1", "order-1")
                )
                id_first = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
                conn.execute(
                    "INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)",
                    ("north", "evt-1", "order-1")
                )
                id_second = conn.execute("SELECT last_insert_rowid()").fetchone()[0]

        # New delivery for the same event should return the earliest ID
        id_new = record_dispatch(self.db, "north", "evt-1", "order-1")
        
        self.assertEqual(id_new, id_first)
        self.assertEqual(len(self.rows()), 2) # Existing are preserved, no new one created

    def test_concurrent_delivery(self):
        tenant, event, order = "north", "evt-concurrent", "order-concurrent"
        
        def do_dispatch():
            return record_dispatch(self.db, tenant, event, order)

        with ThreadPoolExecutor(max_workers=10) as executor:
            # Fire many concurrent requests
            futures = [executor.submit(do_dispatch) for _ in range(50)]
            results = [f.result() for f in futures]

        # All should return the same ID
        first_id = results[0]
        for rid in results:
            self.assertEqual(rid, first_id)
        
        # Only one record should exist in the DB
        self.assertEqual(len(self.rows()), 1)


if __name__ == "__main__":
    unittest.main()
