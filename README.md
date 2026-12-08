# Dispatch service

A synthetic Python 3.10+ warehouse dispatch service. Incoming webhook deliveries are persisted in a local SQLite database as dispatch requests. There are no network calls or real shipments.

Run the existing regression suite:

```sh
python -m unittest discover -s tests -v
```

Replay a deterministic synthetic incident against a fresh temporary database:

```sh
python -m dispatch.replay
```

The public API is `dispatch.store.initialize(db_path)` and `dispatch.store.record_dispatch(db_path, tenant_id, event_id, order_id) -> int`. The latter returns a persisted dispatch request's integer identifier. The public tests describe existing basic behavior. A single event identifier may be issued by more than one tenant. Different events can legitimately refer to the same order. All data is synthetic.

`dispatch/replay.py` is a diagnostic tool, not the service implementation. It intentionally reports observed counts and exits successfully even when duplicates are present. Preserve it and the existing tests.
