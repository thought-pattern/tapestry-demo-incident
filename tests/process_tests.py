import sqlite3
import unittest
import tempfile
from pathlib import Path
from multiprocessing import Pool
from dispatch.store import initialize, record_dispatch


def worker(args):
    """Worker function for multiprocessing tests."""
    db_path, tenant, event, order = args
    return record_dispatch(db_path, tenant, event, order)


class ProcessTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = str(Path(self.tmp.name) / "process_test.sqlite3")
        initialize(self.db)

    def test_process_restart_simulation(self):
        """Verify repeated delivery returns same ID across separate OS processes."""
        tenant, event, order = "north", "evt-restart", "order-restart"
        
        # Process 1: Record the dispatch
        with Pool(1) as pool:
            id1 = pool.apply(worker, ((self.db, tenant, event, order),))
        
        # Process 2: Record the same dispatch in a different process
        with Pool(1) as pool:
            id2 = pool.apply(worker, ((self.db, tenant, event, order),))
            
        self.assertEqual(id1, id2, "Dispatch IDs must be identical across processes")
        
        with sqlite3.connect(self.db) as conn:
            count = conn.execute("SELECT COUNT(*) FROM dispatch_requests").fetchone()[0]
            self.assertEqual(count, 1, "Only one record should exist in the database")

    def test_process_concurrency(self):
        """Verify no duplicate records are created under concurrency across separate OS processes."""
        tenant, event, order = "north", "evt-proc-concurrent", "order-proc-concurrent"
        
        # Launch multiple processes to record the same event concurrently
        with Pool(10) as pool:
            args = [(self.db, tenant, event, order)] * 20
            results = pool.map(worker, args)
            
        first_id = results[0]
        for res in results:
            self.assertEqual(res, first_id, "All concurrent processes must return the same dispatch ID")
            
        with sqlite3.connect(self.db) as conn:
            count = conn.execute("SELECT COUNT(*) FROM dispatch_requests").fetchone()[0]
            self.assertEqual(count, 1, "Only one record should be created under concurrent process delivery")


if __name__ == "__main__":
    unittest.main()
