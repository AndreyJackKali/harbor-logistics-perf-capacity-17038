"""M5: one commit per chunk, idempotent replay, chunk-level rejection."""
from _world import passed, record, world

from fleetscale.db import QueryProfiler
from fleetscale.importer import ManifestImporter

with world() as (_, conn):
    prof = QueryProfiler(conn)
    data = [record(f"P{i}") for i in range(100)]
    first = ManifestImporter(conn, 25).import_rows("M", data)
    assert (first.inserted, first.commits, prof.commits) == (100, 4, 4)
    replay = ManifestImporter(conn, 25).import_rows("M", data)
    assert (replay.inserted, replay.duplicates) == (0, 100)
    heavier = ManifestImporter(conn, 25).import_rows("M", [record("P0", weight=15), record("P1", "W2")])
    assert heavier.updated == 2
    bad = ManifestImporter(conn, 2).import_rows("N", [record("a"), record("b", weight=-1), record("c")])
    assert (bad.inserted, [f["row_index"] for f in bad.failed_chunks]) == (1, [1])
    totals = {r["id"]: (r["inbound_count"], r["inbound_weight"]) for r in conn.execute("SELECT * FROM warehouses")}
    assert totals["W0"] == (100, 1005) and totals["W2"] == (1, 10), totals
    passed("M5", commits_per_100_rows=first.commits)
