import sqlite3
import tempfile
import unittest
import threading
import multiprocessing
from contextlib import closing
from pathlib import Path

from dispatch.store import initialize, record_dispatch
from dispatch.webhooks import accept_delivery


def _record_dispatch_worker(db, tenant, event, order, queue):
    try:
        res = record_dispatch(db, tenant, event, order)
        queue.put(res)
    except Exception as e:
        queue.put(e)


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

    def test_idempotency_single_threaded(self):
        # First call
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        # Second call (same tenant, same event)
        id2 = record_dispatch(self.db, "north", "evt-1", "order-1")
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_idempotency_different_tenants_same_event(self):
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        id2 = record_dispatch(self.db, "south", "evt-1", "order-2")
        self.assertNotEqual(id1, id2)
        self.assertEqual(len(self.rows()), 2)

    def test_idempotency_same_tenant_different_events(self):
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        id2 = record_dispatch(self.db, "north", "evt-2", "order-1")
        self.assertNotEqual(id1, id2)
        self.assertEqual(len(self.rows()), 2)

    def test_idempotency_historical_duplicates(self):
        # Manually insert duplicates to simulate historical data
        with closing(sqlite3.connect(self.db)) as conn:
            with conn:
                conn.execute("INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)", 
                             ("north", "evt-1", "order-1")) # id 1
                conn.execute("INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)", 
                             ("north", "evt-1", "order-1")) # id 2
        
        # Should return the earliest id (1)
        id_ret = record_dispatch(self.db, "north", "evt-1", "order-1")
        self.assertEqual(id_ret, 1)
        # Should not create another record
        self.assertEqual(len(self.rows()), 2)

    def test_idempotency_concurrent_delivery(self):
        results = []
        def call_record():
            try:
                res = record_dispatch(self.db, "north", "evt-concurrent", "order-concurrent")
                results.append(res)
            except Exception as e:
                results.append(e)

        threads = [threading.Thread(target=call_record) for _ in range(10)]
        for t in threads: t.start()
        for t in threads: t.join()

        # All should have succeeded and returned the same ID
        self.assertTrue(all(isinstance(r, int) for r in results))
        self.assertEqual(len(set(results)), 1)
        self.assertEqual(len(self.rows()), 1)

    def test_idempotency_process_restart(self):
        # Process 1: First delivery
        q1 = multiprocessing.Queue()
        p1 = multiprocessing.Process(target=_record_dispatch_worker, args=(self.db, "north", "evt-restart", "order-restart", q1))
        p1.start()
        id1 = q1.get(timeout=5)
        p1.join()
        self.assertEqual(p1.exitcode, 0, f"Process 1 exited with non-zero code {p1.exitcode}")
        
        # Process 2: Second delivery (Simulating restart after Process 1 terminated)
        q2 = multiprocessing.Queue()
        p2 = multiprocessing.Process(target=_record_dispatch_worker, args=(self.db, "north", "evt-restart", "order-restart", q2))
        p2.start()
        id2 = q2.get(timeout=5)
        p2.join()
        self.assertEqual(p2.exitcode, 0, f"Process 2 exited with non-zero code {p2.exitcode}")
        
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_idempotency_concurrent_multiprocessing(self):
        tenant, event, order = "north", "evt-multi-proc", "order-multi-proc"
        num_processes = 10
        q = multiprocessing.Queue()
        
        processes = [
            multiprocessing.Process(target=_record_dispatch_worker, args=(self.db, tenant, event, order, q))
            for _ in range(num_processes)
        ]
        
        for p in processes: p.start()
        
        results = []
        for _ in range(num_processes):
            try:
                # We expect exactly one result per worker
                res = q.get(timeout=10)
                results.append(res)
            except Exception as e:
                # Use fail() to provide a clear error message and stop the test
                self.fail(f"Worker failed to produce a result within timeout or raised an exception: {e}")
        
        for p in processes:
            p.join()
            self.assertEqual(p.exitcode, 0, f"Process {p.pid} exited with non-zero code {p.exitcode}")
        
        # Ensure we got exactly the number of results we expected
        self.assertEqual(len(results), num_processes)
        
        # All should have succeeded and returned the same ID
        for i, res in enumerate(results):
            self.assertIsInstance(res, int, f"Worker {i} did not return an integer dispatch ID. Got: {type(res)} - {res}")
            
        self.assertEqual(len(set(results)), 1, "Concurrent delivery produced multiple dispatch IDs")
        self.assertEqual(len(self.rows()), 1, "Concurrent delivery created multiple database records")

    def test_locking_behavior(self):
        # Simulate another connection holding an immediate lock
        # Use a separate connection to hold the lock
        conn = sqlite3.connect(self.db)
        try:
            conn.execute("BEGIN IMMEDIATE")
            
            results = []
            def worker():
                try:
                    # record_dispatch should try to BEGIN IMMEDIATE and timeout (10s)
                    record_dispatch(self.db, "lock-tenant", "lock-event", "lock-order")
                    results.append("success")
                except sqlite3.OperationalError as e:
                    results.append(e)
                except Exception as e:
                    results.append(e)

            t = threading.Thread(target=worker)
            t.start()
            # Wait slightly longer than the timeout in store.py (10s)
            t.join(timeout=12)
            
            # Since we still hold the lock in the main thread, worker should have failed with OperationalError
            self.assertTrue(len(results) > 0, "Worker did not produce a result")
            self.assertIsInstance(results[0], sqlite3.OperationalError)
            self.assertIn("locked", str(results[0]).lower())
        finally:
            conn.rollback()
            conn.close()


if __name__ == "__main__":
    unittest.main()
