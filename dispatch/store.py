"""Durable dispatch persistence."""

import sqlite3
from contextlib import closing
from os import PathLike

DatabasePath = str | PathLike[str]


def initialize(db_path: DatabasePath) -> None:
    """Create the dispatch store if necessary."""
    with closing(sqlite3.connect(db_path, timeout=10)) as connection:
        with connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS dispatch_requests (
                    id INTEGER PRIMARY KEY,
                    tenant_id TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    order_id TEXT NOT NULL
                )
                """
            )


def record_dispatch(
    db_path: DatabasePath, tenant_id: str, event_id: str, order_id: str
) -> int:
    """Persist a dispatch request and return its durable identifier."""
    if not all((tenant_id, event_id, order_id)):
        raise ValueError("tenant_id, event_id and order_id are required")
    
    # Use isolation_level=None to allow manual transaction control with BEGIN IMMEDIATE,
    # which prevents race conditions during concurrent delivery by acquiring a reserved lock.
    with closing(sqlite3.connect(db_path, timeout=10, isolation_level=None)) as connection:
        connection.execute("BEGIN IMMEDIATE")
        try:
            # Use the earliest existing dispatch ID for this tenant and event
            cursor = connection.execute(
                "SELECT id, order_id FROM dispatch_requests WHERE tenant_id = ? AND event_id = ? ORDER BY id LIMIT 1",
                (tenant_id, event_id),
            )
            row = cursor.fetchone()
            if row:
                dispatch_id, stored_order_id = row
                if stored_order_id != order_id:
                    raise ValueError(f"conflicting order_id: expected {stored_order_id}, got {order_id}")
                
                connection.execute("COMMIT")
                return int(dispatch_id)
            
            # Create a new record if no existing one is found
            cursor = connection.execute(
                "INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)",
                (tenant_id, event_id, order_id),
            )
            dispatch_id = int(cursor.lastrowid)
            connection.execute("COMMIT")
            return dispatch_id
        except Exception:
            connection.execute("ROLLBACK")
            raise
