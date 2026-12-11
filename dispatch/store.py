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
    
    with closing(sqlite3.connect(db_path, timeout=10, isolation_level=None)) as connection:
        connection.execute("BEGIN IMMEDIATE")
        try:
            cursor = connection.execute(
                """
                SELECT MIN(id) FROM dispatch_requests 
                WHERE tenant_id = ? AND event_id = ?
                """,
                (tenant_id, event_id),
            )
            row = cursor.fetchone()
            if row and row[0] is not None:
                connection.execute("COMMIT")
                return int(row[0])
            
            cursor = connection.execute(
                """
                INSERT INTO dispatch_requests (tenant_id, event_id, order_id)
                VALUES (?, ?, ?)
                """,
                (tenant_id, event_id, order_id),
            )
            last_id = int(cursor.lastrowid)
            connection.execute("COMMIT")
            return last_id
        except Exception:
            connection.execute("ROLLBACK")
            raise
