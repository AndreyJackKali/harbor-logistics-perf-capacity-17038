"""Functional regression suite for the v1 system. Must stay green after any optimisation."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from fleetscale.allocator import BayAllocator, oversubscribed_bays
from fleetscale.cache import RouteCache
from fleetscale.db import QueryProfiler, init_db
from fleetscale.engine import DispatchEngine
from fleetscale.importer import ManifestImporter
from fleetscale.matcher import SpatioTemporalMatcher
from fleetscale.models import NotFoundError, Parcel, ValidationError, Vehicle
from fleetscale.repository import FleetRepository
from fleetscale.scoring import distance, evaluate_pair

APP = Path(__file__).resolve().parents[1]


def parcel_row(code, wid="W1", dest="W2", tier="STANDARD", weight=10, x=100, y=100, ready=60, due=300):
    return {
        "parcel_code": code, "warehouse_id": wid, "dest_warehouse_id": dest, "tier": tier,
        "weight": weight, "x": x, "y": y, "ready_at": ready, "due_at": due,
    }


@pytest.fixture()
def db(tmp_path):
    path = tmp_path / "t.db"
    conn = init_db(path)
    conn.execute("BEGIN")
    conn.executemany(
        "INSERT INTO warehouses (id, name, region, x, y, dock_bays) VALUES (?, ?, ?, ?, ?, ?)",
        [("W1", "One", "NORTH", 100, 100, 2), ("W2", "Two", "SOUTH", 700, 900, 4)],
    )
    conn.executemany(
        "INSERT INTO vehicles VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            ("V1", "W1", 110, 100, 100, 3, 10, 0, 400, "AVAILABLE"),
            ("V2", "W1", 100, 130, 100, 3, 10, 0, 400, "AVAILABLE"),
            ("V3", "W1", 100, 100, 100, 3, 10, 0, 400, "MAINTENANCE"),
            ("V4", "W2", 700, 900, 100, 3, 10, 0, 50, "AVAILABLE"),
        ],
    )
    conn.executemany(
        "INSERT INTO tariffs VALUES (?, ?, ?, ?, ?, ?, ?)",
        [
            (1, "NORTH", "SOUTH", "STANDARD", 0, 500, 2),
            (2, "NORTH", "SOUTH", "STANDARD", 200, 600, 3),
            (3, "NORTH", "SOUTH", "EXPRESS", 100, 1500, 5),
        ],
    )
    conn.execute("COMMIT")
    conn.close()
    return path


def test_distance_and_pair_rules():
    assert distance(0, 0, 3, 4) == 5
    p = Parcel(1, "W1", "EXPRESS", 10, 0, 0, 10, 100)
    v = Vehicle("V", "W1", 30, 40, 100, 2, 10, 20, 90)
    assert evaluate_pair(p, v, 0, 0, 50) == (245, 50, 25)
    assert evaluate_pair(p, v, 0, 0, 49) is None
    assert evaluate_pair(p, v, 95, 0, 50) is None
    assert evaluate_pair(p, v, 0, 2, 50) is None


def test_import_updates_parcels_and_counters(db):
    conn = init_db(db)
    report = ManifestImporter(conn).import_rows("M1", [parcel_row("A"), parcel_row("B", weight=15)])
    assert (report.rows, report.inserted) == (2, 2)
    wh = FleetRepository(conn).get_warehouse("W1")
    assert (wh["inbound_count"], wh["inbound_weight"]) == (2, 25)
    conn.close()


def test_dispatch_batch_order_and_enrichment(db):
    conn = init_db(db)
    ManifestImporter(conn).import_rows(
        "M1", [parcel_row("A"), parcel_row("B", tier="EXPRESS"), parcel_row("C", tier="EXPRESS", ready=150, due=290)]
    )
    batch = FleetRepository(conn).fetch_dispatch_batch(["W1"])
    assert [r["parcel_code"] for r in batch] == ["C", "B", "A"]
    assert [(r["tariff_id"], r["tariff_cents"]) for r in batch] == [(3, 1550), (1, 520), (1, 520)]
    assert batch[0]["home_vehicles"] == 2 and batch[0]["dest_region"] == "SOUTH"
    assert len(FleetRepository(conn).fetch_dispatch_batch(["W1"], limit=2)) == 2
    conn.close()


def test_vehicle_fetch_and_load_summary(db):
    conn = init_db(db)
    repo = FleetRepository(conn)
    assert [v.id for v in repo.fetch_available_vehicles()] == ["V1", "V2", "V4"]
    assert [v.id for v in repo.fetch_available_vehicles(None, 60)] == ["V1", "V2"]
    ManifestImporter(conn).import_rows("M1", [parcel_row("A")])
    assert repo.warehouse_load_summary(["W1"]) == {
        "W1": {"pending": 1, "pending_weight": 10, "vehicles": 2, "free_bays": 2}
    }
    conn.close()


def test_matcher_prefers_priority_then_cost():
    fleet = [Vehicle("VB", "W1", 0, 10, 20, 5, 10, 0, 500), Vehicle("VA", "W1", 10, 0, 20, 5, 10, 0, 500)]
    parcels = [
        Parcel(1, "W1", "STANDARD", 20, 0, 0, 10, 100),
        Parcel(2, "W1", "EXPRESS", 20, 0, 0, 10, 200),
        Parcel(3, "W1", "STANDARD", 5, 0, 0, 10, 300),
    ]
    res = SpatioTemporalMatcher(50).match(parcels, fleet)
    assert [(a.parcel_id, a.vehicle_id) for a in res.assignments] == [(2, "VA"), (1, "VB")]
    assert res.assignments[0].alternates == ("VB",)
    assert res.unassigned == [3] and res.comparisons > 0


def test_allocator_sequential_lifecycle(db):
    alloc = BayAllocator(db)
    assert alloc.reserve("W1", "r1")["status"] == "RESERVED"
    assert alloc.reserve("W1", "r2")["status"] == "RESERVED"
    assert alloc.reserve("W1", "r3")["status"] == "FULL"
    assert alloc.release("r1") is True and alloc.release("r1") is False and alloc.release("nope") is False
    assert alloc.reserve("W1", "r4")["status"] == "RESERVED"
    with pytest.raises(NotFoundError):
        alloc.reserve("W9", "r5")
    with pytest.raises(ValidationError):
        alloc.reserve("W1", "r6", bays=0)
    alloc.close()
    conn = init_db(db)
    assert oversubscribed_bays(conn) == 0
    conn.close()


def test_cache_read_through():
    calls = []
    cache = RouteCache(lambda k: calls.append(k) or bytes(8))
    assert cache.get("a") is cache.get("a")
    cache.get("b")
    assert calls == ["a", "b"] and len(cache) == 2
    assert (cache.stats()["hits"], cache.stats()["misses"]) == (1, 2)


def test_profiler_counts(db):
    conn = init_db(db)
    prof = QueryProfiler(conn)
    conn.execute("SELECT 1").fetchall()
    conn.execute("UPDATE warehouses SET reserved_bays = 0")
    conn.execute("BEGIN")
    conn.execute("UPDATE warehouses SET reserved_bays = 0")
    conn.execute("COMMIT")
    assert prof.snapshot() == {"statements": 5, "selects": 1, "commits": 2}
    conn.close()


def test_engine_quote_and_dispatch(db):
    engine = DispatchEngine(db)
    quote = engine.quote("W1", "W2", "EXPRESS", 10, 150)
    assert quote["transit_minutes"] == 114 and quote["cents"] == 1550
    engine.import_manifest("M1", [parcel_row("A"), parcel_row("B", tier="EXPRESS")])
    res = engine.run_dispatch("w1", ["W1"])
    assert [a["parcel_id"] for a in res["assigned"]] == [2, 1]
    assert res["unassigned"] == [] and res["deferred"] == []
    assert engine.complete_wave("w1") == 1
    assert engine.run_dispatch("w2")["assigned"] == []
    engine.close()


def test_engine_defers_when_docks_are_full(db):
    engine = DispatchEngine(db)
    engine.allocator.reserve("W1", "block", 2)
    engine.import_manifest("M1", [parcel_row("A")])
    assert engine.run_dispatch("w1")["deferred"] == [1]
    engine.allocator.release("block")
    assert [a["parcel_id"] for a in engine.run_dispatch("w2")["assigned"]] == [1]
    engine.close()


def test_light_load_completes_everything(db, tmp_path):
    trace = tmp_path / "arrivals.jsonl"
    trace.write_text(
        "".join(json.dumps({"at_ms": i * 400, **parcel_row(f"P{i}", tier="EXPRESS")}) + "\n" for i in range(6))
    )
    proc = subprocess.run(
        [sys.executable, "-m", "fleetscale.cli", "simulate-peak", "--db", str(db), "--arrivals", str(trace)],
        capture_output=True, text=True, cwd=APP,
    )
    assert proc.returncode == 0, proc.stderr
    out = json.loads(proc.stdout)
    assert (out["offered"], out["completed"], out["express_sla_pct"]) == (6, 6, 100.0)


def test_cli_error_contract(db):
    proc = subprocess.run(
        [sys.executable, "-m", "fleetscale.cli", "reserve", "--db", str(db), "--warehouse", "W9", "--ref", "x"],
        capture_output=True, text=True, cwd=APP,
    )
    assert proc.returncode == 2
    assert json.loads(proc.stdout)["error"] == "NotFoundError"
