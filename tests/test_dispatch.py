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

    def test_idempotency(self):
        a = record_dispatch(self.db, "t1", "e1", "o1")
        b = record_dispatch(self.db, "t1", "e1", "o1")
        self.assertEqual(a, b)
        self.assertEqual(len(self.rows()), 1)

    def test_idempotency_across_restarts(self):
        import subprocess
        import sys
        import os

        # Initial record created by this process
        first_id = record_dispatch(self.db, "t1", "e1", "o1")
        
        # Use a subprocess to simulate a new process taking over
        db_path = str(self.db.absolute())
        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        
        script = f"""
from dispatch.store import record_dispatch
import sys
print(record_dispatch(r'{db_path}', 't1', 'e1', 'o1'))
"""
        result = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            env={**os.environ, "PYTHONPATH": repo_root}
        )
        
        self.assertEqual(result.returncode, 0, f"Subprocess failed: {result.stderr}")
        second_id = int(result.stdout.strip())
        
        self.assertEqual(first_id, second_id)
        self.assertEqual(len(self.rows()), 1)

    def test_historical_duplicates(self):
        # Manually insert historical duplicates
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute("INSERT INTO dispatch_requests (id, tenant_id, event_id, order_id) VALUES (10, 't1', 'e1', 'o1')")
            conn.execute("INSERT INTO dispatch_requests (id, tenant_id, event_id, order_id) VALUES (20, 't1', 'e1', 'o1')")
            conn.commit()
        
        # Capture state before calling record_dispatch
        rows_before = self.rows()
        
        # Should return the earliest ID and not create a new one
        res = record_dispatch(self.db, "t1", "e1", "o1")
        
        # Assert return value
        self.assertEqual(res, 10)
        
        # Assert state is exactly the same as before (preservation)
        self.assertEqual(self.rows(), rows_before, "Existing records were modified or new records were added")

    def test_tenant_isolation(self):
        a = record_dispatch(self.db, "t1", "e1", "o1")
        b = record_dispatch(self.db, "t2", "e1", "o1")
        self.assertNotEqual(a, b)
        self.assertEqual(len(self.rows()), 2)

    def test_event_distinction(self):
        a = record_dispatch(self.db, "t1", "e1", "o1")
        b = record_dispatch(self.db, "t1", "e2", "o1")
        self.assertNotEqual(a, b)
        self.assertEqual(len(self.rows()), 2)

    def test_concurrent_delivery(self):
        import concurrent.futures
        
        def call_record():
            # Using a separate connection inside record_dispatch
            return record_dispatch(self.db, "t1", "e1", "o1")
            
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as executor:
            futures = [executor.submit(call_record) for _ in range(20)]
            results = [f.result() for f in futures]
            
        self.assertEqual(len(set(results)), 1)
        self.assertEqual(len(self.rows()), 1)


if __name__ == "__main__":
    unittest.main()
