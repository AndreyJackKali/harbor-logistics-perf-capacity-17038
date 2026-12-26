"""M1: constant query count, index-backed plans, idempotent migration."""
from _world import passed, record, world

from fleetscale.db import migrate
from fleetscale.importer import ManifestImporter
from fleetscale.repository import FleetRepository

with world() as (_, conn):
    assert migrate(conn)["migrated"] is False
    assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    ManifestImporter(conn).import_rows("M", [record(f"P{i}", f"W{i % 4}") for i in range(300)])
    repo, counts, log = FleetRepository(conn), [], []
    conn.set_trace_callback(log.append)
    for limit in (10, 300):
        log.clear()
        assert len(repo.fetch_dispatch_batch(None, limit)) == limit
        counts.append(len(log))
    conn.set_trace_callback(None)
    assert max(counts) <= 3, counts
    plans = [r["detail"] for sql in log for r in conn.execute("EXPLAIN QUERY PLAN " + sql)]
    assert any("INDEX" in p for p in plans) and not any("AUTOMATIC" in p for p in plans), plans
    passed("M1", statements_per_batch=counts)
