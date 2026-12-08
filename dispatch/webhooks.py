"""Adapter for synthetic incoming warehouse dispatch events."""

from collections.abc import Mapping

from .store import DatabasePath, record_dispatch


def accept_delivery(db_path: DatabasePath, payload: Mapping[str, str]) -> int:
    """Return the durable dispatch identifier for an incoming delivery."""
    required = ("tenant_id", "event_id", "order_id")
    for key in required:
        if not isinstance(payload.get(key), str) or not payload[key]:
            raise ValueError(f"missing or invalid field: {key}")
    return record_dispatch(db_path, *(payload[key] for key in required))
