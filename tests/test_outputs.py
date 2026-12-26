"""Grading suite for the FleetScale performance and capacity task (M1-M6).

Every counter that decides a grade is measured here, independently of the counters the
application reports. Latency checks use CPU time relative to a naive reference executed
in the same process, so they do not depend on host load.
"""

from __future__ import annotations

import gc
import json
import math
import os
import random
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import tracemalloc
from collections import Counter, defaultdict
from dataclasses import replace
from pathlib import Path

import pytest

APP = Path(os.environ.get("HARBOR_APP_DIR", "/app"))
RANK = {"EXPRESS": 0, "PRIORITY": 1, "STANDARD": 2}
FIELDS = ("warehouse_id", "dest_warehouse_id", "tier", "weight", "x", "y", "ready_at", "due_at")

V1_SCHEMA = """
CREATE TABLE warehouses (id TEXT PRIMARY KEY, name TEXT NOT NULL, region TEXT NOT NULL, x INTEGER NOT NULL,
  y INTEGER NOT NULL, is_hot INTEGER NOT NULL DEFAULT 0, dock_bays INTEGER NOT NULL,
  reserved_bays INTEGER NOT NULL DEFAULT 0, inbound_count INTEGER NOT NULL DEFAULT 0,
  inbound_weight INTEGER NOT NULL DEFAULT 0);
CREATE TABLE vehicles (id TEXT PRIMARY KEY, warehouse_id TEXT NOT NULL, x INTEGER NOT NULL, y INTEGER NOT NULL,
  capacity INTEGER NOT NULL, max_stops INTEGER NOT NULL, speed INTEGER NOT NULL, window_start INTEGER NOT NULL,
  window_end INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'AVAILABLE');
CREATE TABLE tariffs (id INTEGER PRIMARY KEY, origin_region TEXT NOT NULL, dest_region TEXT NOT NULL,
  tier TEXT NOT NULL, effective_from INTEGER NOT NULL, base_cents INTEGER NOT NULL, per_unit_cents INTEGER NOT NULL);
CREATE TABLE parcels (id INTEGER PRIMARY KEY, manifest_id TEXT NOT NULL, parcel_code TEXT NOT NULL,
  warehouse_id TEXT NOT NULL, dest_warehouse_id TEXT NOT NULL, tier TEXT NOT NULL, weight INTEGER NOT NULL,
  x INTEGER NOT NULL, y INTEGER NOT NULL, ready_at INTEGER NOT NULL, due_at INTEGER NOT NULL,
  status TEXT NOT NULL DEFAULT 'PENDING', UNIQUE (manifest_id, parcel_code));
CREATE TABLE bay_reservations (id INTEGER PRIMARY KEY, ref TEXT NOT NULL UNIQUE, warehouse_id TEXT NOT NULL,
  bays INTEGER NOT NULL, plan_json TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'ACTIVE');
CREATE TABLE assignments (parcel_id INTEGER PRIMARY KEY, wave_id TEXT NOT NULL, vehicle_id TEXT NOT NULL,
  pickup_at INTEGER NOT NULL, eta INTEGER, cost INTEGER NOT NULL, tariff_cents INTEGER);
"""


# --------------------------------------------------------------------------- helpers
@pytest.fixture()
def box():
    """Scratch directory on tmpfs when available, so fsync latency never matters."""
    root = "/dev/shm" if os.access("/dev/shm", os.W_OK) else None
    path = Path(tempfile.mkdtemp(prefix="fleet-", dir=root))
    yield path
    shutil.rmtree(path, ignore_errors=True)


def raw(path):
    conn = sqlite3.connect(str(path), timeout=5, isolation_level=None)
    conn.row_factory = sqlite3.Row
    return conn


def rows_of(path, sql, args=()):
    conn = raw(path)
    try:
        return [tuple(r) for r in conn.execute(sql, args)]
    finally:
        conn.close()


def build_v1(path, hubs=8, vehicles=120, parcels=300, seed=1, bays=50):
    """Create a v1-schema database (no secondary indexes) with synthetic data."""
    rng = random.Random(seed)
    regions = ("NORTH", "EAST", "SOUTH")
    conn = raw(path)
    conn.executescript(V1_SCHEMA)
    conn.execute("BEGIN")
    sites = [(f"H{i:03d}", f"Hub {i}", regions[i % 3], rng.randint(0, 2000), rng.randint(0, 2000), bays)
             for i in range(hubs)]
    conn.executemany("INSERT INTO warehouses (id, name, region, x, y, dock_bays) VALUES (?,?,?,?,?,?)", sites)
    fleet = []
    for i in range(vehicles):
        h = rng.choice(sites[: max(1, hubs - 1)])  # the last hub owns no vehicles
        start = rng.randrange(0, 1200, 15)
        fleet.append((f"V{i:04d}", h[0], h[3] + rng.randint(-90, 90), h[4] + rng.randint(-90, 90),
                      rng.choice((200, 400)), rng.randint(2, 6), rng.randint(4, 12), start,
                      start + rng.choice((90, 180)), rng.choice(("AVAILABLE",) * 9 + ("MAINTENANCE",))))
    conn.executemany("INSERT INTO vehicles VALUES (?,?,?,?,?,?,?,?,?,?)", fleet)
    tariffs = []
    for a in regions:
        for b in regions:
            if (a, b) == ("EAST", "EAST"):
                continue  # lane without any tariff
            for tier in RANK:
                if tier == "EXPRESS" and b == "SOUTH":
                    continue  # falls back to STANDARD
                for eff in (0 if tier == "STANDARD" else 200, 500, 500, 900):
                    tariffs.append((a, b, tier, eff, rng.randint(500, 2000), rng.randint(1, 9)))
    rng.shuffle(tariffs)
    conn.executemany("INSERT INTO tariffs (origin_region, dest_region, tier, effective_from, base_cents,"
                     " per_unit_cents) VALUES (?,?,?,?,?,?)", tariffs)
    items = []
    for i in range(parcels):
        h = rng.choice(sites)
        dest = "GONE" if i % 41 == 7 else rng.choice(sites)[0]
        ready = rng.randrange(0, 1200)
        items.append(("SEED", f"S{i:05d}", h[0], dest, rng.choice(tuple(RANK)), rng.randint(1, 90),
                      h[3] + rng.randint(-90, 90), h[4] + rng.randint(-90, 90), ready,
                      ready + rng.randrange(60, 300, 20), "ASSIGNED" if i % 17 == 3 else "PENDING"))
    conn.executemany("INSERT INTO parcels (manifest_id, parcel_code, warehouse_id, dest_warehouse_id, tier, weight,"
                     " x, y, ready_at, due_at, status) VALUES (?,?,?,?,?,?,?,?,?,?,?)", items)
    conn.execute("COMMIT")
    conn.close()
    return path


def open_v2(path):
    """Open and upgrade; an unmodified v1 tree is measured as is instead of erroring out."""
    from fleetscale import db

    conn = db.connect(path)
    if hasattr(db, "migrate"):
        db.migrate(conn)
    return conn


class SqlLog:
    """Independent statement log; derives durable commits from transaction boundaries."""

    def __init__(self, conn):
        self.sql, self.commits, self._tx = [], 0, False
        conn.set_trace_callback(self._see)

    def _see(self, text):
        head = text.lstrip().upper()
        if head.startswith("--"):
            return
        self.sql.append(text)
        if head.startswith(("BEGIN", "SAVEPOINT")):
            self._tx = True
        elif head.startswith(("COMMIT", "END")):
            self.commits, self._tx = self.commits + 1, False
        elif head.startswith("ROLLBACK") and " TO " not in head:
            self._tx = False
        elif head.startswith(("INSERT", "UPDATE", "DELETE", "REPLACE")) and not self._tx:
            self.commits += 1

    def count(self, *prefixes):
        return sum(1 for s in self.sql if s.lstrip().upper().startswith(prefixes))

    @property
    def selects(self):
        return self.count("SELECT", "WITH")


def naive_batch(path, ids, limit):
    conn = raw(path)
    wh = {r["id"]: dict(r) for r in conn.execute("SELECT * FROM warehouses")}
    tariffs = [dict(r) for r in conn.execute("SELECT * FROM tariffs")]
    homes = Counter(r["warehouse_id"] for r in conn.execute("SELECT * FROM vehicles WHERE status='AVAILABLE'"))
    parcels = [dict(r) for r in conn.execute("SELECT * FROM parcels WHERE status='PENDING'")]
    conn.close()
    if ids is not None:
        parcels = [p for p in parcels if p["warehouse_id"] in set(ids)]
    parcels.sort(key=lambda p: (RANK[p["tier"]], p["due_at"], p["id"]))
    out = []
    for p in parcels[: max(0, limit)]:
        o, d = wh.get(p["warehouse_id"]), wh.get(p["dest_warehouse_id"])
        best = None
        for tier in (p["tier"], "STANDARD"):
            live = [t for t in tariffs if o and d and t["origin_region"] == o["region"] and t["tier"] == tier
                    and t["dest_region"] == d["region"] and t["effective_from"] <= p["ready_at"]]
            if live:
                best = max(live, key=lambda t: (t["effective_from"], t["id"]))
                break
        out.append({
            **{k: p[k] for k in ("id", "manifest_id", "parcel_code", *FIELDS)},
            "warehouse_name": o and o["name"], "origin_region": o and o["region"], "dest_region": d and d["region"],
            "home_vehicles": homes[p["warehouse_id"]], "tariff_id": best and best["id"],
            "tariff_cents": best and best["base_cents"] + best["per_unit_cents"] * p["weight"],
        })
    return out


def naive_match(parcels, vehicles, radius):
    """Straight nested loop with its own copy of the business rules."""
    weight, stops = Counter(), Counter()
    done, failed = [], []
    for p in sorted(parcels, key=lambda p: (RANK[p.tier], p.due_at, p.id)):
        ranked = []
        for v in vehicles:
            dist = math.isqrt((p.x - v.x) ** 2 + (p.y - v.y) ** 2)
            if dist > radius or stops[v.id] >= v.max_stops or weight[v.id] + p.weight > v.capacity:
                continue
            at = max(p.ready_at, v.window_start - (-dist // v.speed))
            if at > v.window_end or at > p.due_at:
                continue
            cost = dist * 4 + (at - p.ready_at) * 3 + weight[v.id] * 50 // v.capacity
            ranked.append((cost, dist, v.id, at))
        if not ranked:
            failed.append(p.id)
            continue
        ranked.sort()
        cost, dist, vid, at = ranked[0]
        weight[vid] += p.weight
        stops[vid] += 1
        done.append((p.id, vid, dist, at, cost, tuple(r[2] for r in ranked[1:3])))
    return done, failed


def flat(result):
    return ([(a.parcel_id, a.vehicle_id, a.distance, a.pickup_at, a.cost, tuple(a.alternates))
             for a in result.assignments], list(result.unassigned))


def make_fleet(seed, parcels, vehicles, size, origin=0):
    from fleetscale.models import Parcel, Vehicle

    rng = random.Random(seed)
    ps, vs = [], []
    for i in range(parcels):
        ready = rng.randrange(0, 1200)
        ps.append(Parcel(i + 1, "H", rng.choice(tuple(RANK)), rng.randint(1, 60), origin + rng.randrange(size),
                         origin + rng.randrange(size), ready, ready + rng.randint(30, 120)))
    for i in range(vehicles):
        start = rng.randrange(0, 1260)
        vs.append(Vehicle(f"V{i:05d}", "H", origin + rng.randrange(size), origin + rng.randrange(size),
                          rng.choice((80, 150)), rng.randint(1, 4), rng.randint(3, 12), start,
                          start + rng.randint(30, 120)))
    rng.shuffle(vs)
    return ps, vs


def row(code, wid="H000", dest="H001", tier="STANDARD", weight=10, x=0, y=0, ready=10, due=200):
    return dict(parcel_code=code, warehouse_id=wid, dest_warehouse_id=dest, tier=tier, weight=weight, x=x, y=y,
                ready_at=ready, due_at=due)


def run_threads(jobs, timeout=20):
    """Run callables concurrently; returns results with exceptions captured in place."""
    results = [None] * len(jobs)

    def call(i, job):
        try:
            results[i] = job()
        except BaseException as exc:  # noqa: BLE001 - reported to the assertion
            results[i] = exc

    threads = [threading.Thread(target=call, args=(i, j), daemon=True) for i, j in enumerate(jobs)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout)
    assert not any(t.is_alive() for t in threads), "worker threads are stuck"
    return results


def cpu(fn):
    gc.collect()
    t0 = time.process_time()
    out = fn()
    return time.process_time() - t0, out


# --------------------------------------------------------------------------- M1
def test_m1_migrate_upgrades_v1_database_in_place(box):
    from fleetscale.db import connect, migrate

    path = build_v1(box / "a.db")
    tables = ("warehouses", "vehicles", "tariffs", "parcels")
    before = [rows_of(path, f"SELECT * FROM {t} ORDER BY 1") for t in tables]
    conn = connect(path, busy_timeout_ms=1234)
    first, second = migrate(conn), migrate(conn)
    assert first["migrated"] is True and second["migrated"] is False
    assert first["schema_version"] == second["schema_version"] == 2
    names = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index' AND sql IS NOT NULL")]
    assert names and set(first["indexes"]) <= set(names) and first["indexes"] == sorted(first["indexes"])
    assert conn.execute("PRAGMA user_version").fetchone()[0] == 2
    assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == 1234
    conn.close()
    assert [rows_of(path, f"SELECT * FROM {t} ORDER BY 1") for t in tables] == before


def test_m1_init_db_and_engine_upgrade_automatically(box):
    from fleetscale.db import init_db
    from fleetscale.engine import DispatchEngine

    fresh = init_db(box / "fresh.db")
    assert fresh.execute("PRAGMA user_version").fetchone()[0] == 2
    fresh.close()
    path = build_v1(box / "old.db", parcels=10)
    DispatchEngine(path).close()
    assert rows_of(path, "PRAGMA user_version") == [(2,)]
    assert rows_of(path, "PRAGMA journal_mode") == [("wal",)]


def test_m1_dispatch_batch_query_count_is_constant(box):
    from fleetscale.repository import FleetRepository

    conn = open_v2(build_v1(box / "a.db", hubs=20, parcels=900))
    log, repo, counts = SqlLog(conn), FleetRepository(conn), []
    for limit in (5, 60, 800):
        log.sql.clear()
        assert len(repo.fetch_dispatch_batch(None, limit)) == limit
        counts.append(len(log.sql))
    conn.close()
    assert max(counts) <= 3, counts


@pytest.mark.parametrize("ids,limit", [
    (None, 5000), (None, 37), (["H001"], 500), ({"H002", "H005", "NOPE"}, 500), (["H007"], 10), ([], 10), (None, 0),
])
def test_m1_dispatch_batch_is_equivalent(box, ids, limit):
    from fleetscale.repository import FleetRepository

    path = build_v1(box / "a.db", parcels=600, seed=4)
    conn = open_v2(path)
    log = SqlLog(conn)
    got = FleetRepository(conn).fetch_dispatch_batch(ids, limit)
    conn.close()
    assert got == naive_batch(path, ids, limit)
    assert len(log.sql) <= 3


def test_m1_fleet_and_summary_reads(box):
    from fleetscale.repository import FleetRepository

    path = build_v1(box / "a.db", hubs=30, vehicles=200, seed=2)
    conn = open_v2(path)
    log, repo = SqlLog(conn), FleetRepository(conn)
    for ids, now in ((None, 0), (["H003", "H001"], 700), (None, 1300), ([], 0)):
        log.sql.clear()
        got = repo.fetch_available_vehicles(ids, now)
        assert len(log.sql) <= 2
        want = [r for r in rows_of(path, "SELECT * FROM vehicles ORDER BY id")
                if r[9] == "AVAILABLE" and r[8] >= now and (ids is None or r[1] in ids)]
        assert [(v.id, v.warehouse_id, v.x, v.y, v.capacity, v.max_stops, v.speed, v.window_start, v.window_end)
                for v in got] == [r[:9] for r in want]
    for ids in (None, ["H029", "H000", "NOPE"], []):
        log.sql.clear()
        got = repo.warehouse_load_summary(ids)
        assert len(log.sql) <= 4
        want = {}
        for wid, free in rows_of(path, "SELECT id, dock_bays - reserved_bays FROM warehouses"):
            if ids is None or wid in ids:
                load = rows_of(path, "SELECT COUNT(*), COALESCE(SUM(weight),0) FROM parcels WHERE warehouse_id=?"
                                     " AND status='PENDING'", (wid,))[0]
                cars = rows_of(path, "SELECT COUNT(*) FROM vehicles WHERE warehouse_id=? AND status='AVAILABLE'",
                               (wid,))[0][0]
                want[wid] = dict(pending=load[0], pending_weight=load[1], vehicles=cars, free_bays=free)
        assert got == want
    conn.close()


def test_m1_query_plans_use_indexes(box):
    from fleetscale.repository import FleetRepository

    conn = open_v2(build_v1(box / "a.db", hubs=12, parcels=400))
    log, repo = SqlLog(conn), FleetRepository(conn)
    for ids in (None, ["H001", "H002"]):
        repo.fetch_dispatch_batch(ids, 100)
        repo.fetch_available_vehicles(ids, 100)
        repo.warehouse_load_summary(ids)
    conn.set_trace_callback(None)
    seen = [s for s in log.sql if s.lstrip().upper().startswith(("SELECT", "WITH"))]
    assert seen
    big = {"parcels", "vehicles", "tariffs"}
    for sql in seen:
        alias = defaultdict(set)
        for table, name in re.findall(r"\b(?:FROM|JOIN)\s+(\w+)(?:\s+(?:AS\s+)?(\w+))?", sql, re.I):
            alias[(name or table).lower()].add(table.lower())
        # an alias reused for a CTE is ambiguous here; the row-work test below still covers it
        names = big | {a for a, tables in alias.items() if tables <= big}
        for step in conn.execute("EXPLAIN QUERY PLAN " + sql):
            detail = step["detail"]
            assert "AUTOMATIC" not in detail, detail
            hit = re.match(r"SCAN (?:TABLE )?(\w+)", detail)
            assert not (hit and hit[1].lower() in names and "INDEX" not in detail), f"{detail} <- {sql}"
    conn.close()


def test_m1_work_is_independent_of_other_warehouses(box):
    """SQLite VM steps for one hub must not grow with the backlog of the others."""
    from fleetscale.repository import FleetRepository

    path = build_v1(box / "a.db", parcels=200)
    conn = open_v2(path)
    repo, steps = FleetRepository(conn), []
    for turn in range(2):
        ticks = []
        conn.set_progress_handler(lambda: ticks.append(1) and None, 50)
        repo.fetch_dispatch_batch(["H001"], 100)
        repo.fetch_available_vehicles(["H001"], 0)
        repo.warehouse_load_summary(["H001"])
        conn.set_progress_handler(None, 0)
        steps.append(len(ticks))
        conn.execute("BEGIN")
        conn.executemany(
            "INSERT INTO parcels (manifest_id, parcel_code, warehouse_id, dest_warehouse_id, tier, weight, x, y,"
            " ready_at, due_at) VALUES ('BULK', ?, ?, 'H000', 'STANDARD', 1, 0, 0, 0, 99)",
            [(f"B{turn}-{i}", f"H00{2 + i % 5}") for i in range(4000)])
        conn.executemany("INSERT INTO vehicles VALUES (?, 'H003', 0, 0, 100, 3, 9, 0, 900, 'AVAILABLE')",
                         [(f"X{turn}-{i:05d}",) for i in range(2000)])
        conn.execute("COMMIT")
    conn.close()
    assert steps[1] <= 1.3 * steps[0] + 5, steps


# --------------------------------------------------------------------------- M2
@pytest.mark.parametrize("seed,radius,size,origin", [
    (1, 90, 700, 0), (2, 37, 300, -150), (3, 250, 600, -300), (4, 0, 12, -6), (5, 1000, 500, 0),
])
def test_m2_matches_reference_exactly(seed, radius, size, origin):
    from fleetscale.matcher import SpatioTemporalMatcher

    parcels, fleet = make_fleet(seed, 220, 160, size, origin)
    result = SpatioTemporalMatcher(radius).match(parcels, fleet)
    assert flat(result) == naive_match(parcels, fleet, radius)
    assert result.assignments, "the world must be solvable"


def test_m2_boundaries_and_tie_breaks():
    from fleetscale.matcher import SpatioTemporalMatcher
    from fleetscale.models import Parcel, Vehicle

    cases = [
        # exactly on the radius, on either side of a cell border and of the origin
        ([Parcel(1, "H", "EXPRESS", 1, 0, 0, 0, 500)], [Vehicle("A", "H", -100, 0, 9, 9, 10, 0, 500)]),
        ([Parcel(1, "H", "EXPRESS", 1, 99, 99, 0, 500)], [Vehicle("A", "H", 159, 179, 9, 9, 10, 0, 500)]),
        ([Parcel(1, "H", "EXPRESS", 1, 0, 0, 0, 500)], [Vehicle("A", "H", 101, 0, 9, 9, 10, 0, 500)]),
        # windows that only touch, on and off an hour boundary
        ([Parcel(1, "H", "EXPRESS", 1, 0, 0, 120, 180)], [Vehicle("A", "H", 0, 0, 9, 9, 10, 60, 120)]),
        ([Parcel(1, "H", "EXPRESS", 1, 0, 0, 120, 180)], [Vehicle("A", "H", 0, 0, 9, 9, 10, 180, 400)]),
        ([Parcel(1, "H", "EXPRESS", 1, 0, 0, 121, 179)], [Vehicle("A", "H", 0, 0, 9, 9, 10, 60, 120)]),
        ([Parcel(1, "H", "EXPRESS", 1, 0, 0, 100, 719)], [Vehicle("A", "H", 0, 0, 9, 9, 10, 701, 702)]),
        # identical vehicles: lowest id wins until load makes it more expensive
        ([Parcel(i, "H", "STANDARD", 4, 0, 0, 0, 500) for i in range(1, 7)],
         [Vehicle(v, "H", 5, 0, 9, 2, 10, 0, 500) for v in ("C", "A", "B")]),
        # equal cost, different distance (30*4 == 27*4 + 4*3)
        ([Parcel(1, "H", "STANDARD", 1, 0, 0, 100, 500)],
         [Vehicle("A", "H", 30, 0, 9, 2, 30, 0, 500), Vehicle("B", "H", 27, 0, 9, 2, 27, 103, 500)]),
    ]
    for parcels, fleet in cases:
        got = SpatioTemporalMatcher(100).match(parcels, fleet)
        assert flat(got) == naive_match(parcels, fleet, 100), (parcels, fleet)
    assert flat(SpatioTemporalMatcher(100).match([], cases[0][1])) == ([], [])
    assert flat(SpatioTemporalMatcher(100).match(cases[0][0], [])) == ([], [1])


def test_m2_comparison_budget_and_scaling():
    from fleetscale.matcher import SpatioTemporalMatcher

    counts = {}
    for n, size in ((600, 1500), (1200, 2121)):
        parcels, fleet = make_fleet(9, n, n, size)
        result = SpatioTemporalMatcher(120).match(parcels, fleet)
        counts[n] = result.comparisons
        floor = sum(1 + len(a.alternates) for a in result.assignments)
        assert result.comparisons >= floor, "comparisons must count every examined pair"
        assert result.comparisons <= 0.02 * n * n, (n, result.comparisons)
    assert counts[1200] <= 2.6 * counts[600], counts


def test_m2_cpu_speedup_over_nested_loop():
    from fleetscale.matcher import SpatioTemporalMatcher

    parcels, fleet = make_fleet(11, 1500, 1500, 2600)
    fast, result = min((cpu(lambda: SpatioTemporalMatcher(120).match(parcels, fleet)) for _ in range(2)),
                       key=lambda r: r[0])
    slow, want = cpu(lambda: naive_match(parcels, fleet, 120))
    assert flat(result) == want
    assert fast * 4 <= slow, f"optimised={fast:.3f}s naive={slow:.3f}s"


# --------------------------------------------------------------------------- M3
def dock_db(box, bays=20, hubs=3):
    path = build_v1(box / "dock.db", hubs=hubs, vehicles=5, parcels=5, bays=bays)
    open_v2(path).close()
    return path


def dock_state(path, wid="H000"):
    reserved = rows_of(path, "SELECT reserved_bays FROM warehouses WHERE id=?", (wid,))[0][0]
    active = rows_of(path, "SELECT COALESCE(SUM(bays),0) FROM bay_reservations WHERE warehouse_id=?"
                           " AND status='ACTIVE'", (wid,))[0][0]
    return reserved, active


def test_m3_hot_hub_storm_has_no_errors_and_no_oversubscription(box):
    from fleetscale.allocator import BayAllocator

    path = dock_db(box, bays=20)

    def plan(wid, ref):
        time.sleep(0.002)
        return {"ref": ref}

    pool = [BayAllocator(path, plan), BayAllocator(path, plan)]
    start = threading.Barrier(12)

    def worker(n):
        start.wait(10)
        return [pool[n % 2].reserve("H000", f"r{n}-{i}")["status"] for i in range(6)]

    results = run_threads([lambda n=n: worker(n) for n in range(12)])
    errors = [r for r in results if isinstance(r, BaseException)]
    assert not errors, errors[:3]
    assert Counter(s for r in results for s in r) == {"RESERVED": 20, "FULL": 52}
    assert dock_state(path) == (20, 20)
    totals = Counter()
    for a in pool:
        totals.update(a.metrics())
        a.close()
    assert (totals["reserved"], totals["rejected_full"], totals["lock_errors"]) == (20, 52, 0)


def test_m3_last_bay_race_is_decided_atomically(box):
    """Both callers pass any availability pre-check before either of them writes."""
    from fleetscale.allocator import BayAllocator

    path = dock_db(box, bays=1)
    both_planning = threading.Barrier(2)

    def plan(wid, ref):
        both_planning.wait(1.5)
        return {"ref": ref}

    pool = [BayAllocator(path, plan), BayAllocator(path, plan)]
    results = run_threads([lambda i=i: pool[i].reserve("H000", f"r{i}") for i in range(2)])
    assert not [r for r in results if isinstance(r, BaseException)], results
    assert sorted(r["status"] for r in results) == ["FULL", "RESERVED"]
    assert dock_state(path) == (1, 1)
    for a in pool:
        a.close()


def test_m3_plan_runs_without_any_lock(box):
    from fleetscale.allocator import BayAllocator

    path = dock_db(box, bays=5)
    planning, resume = threading.Event(), threading.Event()

    def plan(wid, ref):
        if ref == "slow":
            probe = sqlite3.connect(str(path), timeout=0, isolation_level=None)
            try:
                probe.execute("BEGIN IMMEDIATE")
                probe.execute("ROLLBACK")
            finally:
                probe.close()
            planning.set()
            resume.wait(3)
        return {"ref": ref}

    alloc = BayAllocator(path, plan)
    box_result = []

    def slow():
        try:
            box_result.append(alloc.reserve("H000", "slow"))
        except BaseException as exc:  # noqa: BLE001
            box_result.append(exc)
            planning.set()

    first = threading.Thread(target=slow, daemon=True)
    first.start()
    assert planning.wait(5)
    try:
        others = run_threads([lambda: alloc.reserve("H001", "far"), lambda: alloc.reserve("H000", "near")], timeout=2)
    finally:
        resume.set()
        first.join(5)
    assert [getattr(o, "get", lambda _: o)("status") for o in others] == ["RESERVED", "RESERVED"]
    assert isinstance(box_result[0], dict) and box_result[0]["status"] == "RESERVED", box_result
    assert dock_state(path) == (2, 2)
    alloc.close()


def test_m3_reference_is_idempotent(box):
    from fleetscale.allocator import BayAllocator

    path = dock_db(box, bays=3)
    calls = []
    alloc = BayAllocator(path, lambda w, r: calls.append(r) or {"n": len(calls)})
    assert alloc.reserve("H000", "a", 2) == {
        "status": "RESERVED", "warehouse_id": "H000", "ref": "a", "bays": 2, "plan": {"n": 1}}
    again = alloc.reserve("H000", "a", 1)
    assert (again["status"], again["bays"], again["plan"]) == ("DUPLICATE", 2, {"n": 1})
    assert dock_state(path) == (2, 2)
    seen = len(calls)
    full = alloc.reserve("H000", "b", 2)
    assert (full["status"], full["plan"], len(calls)) == ("FULL", None, seen)
    assert alloc.release("a") is True and alloc.release("a") is False
    assert dock_state(path) == (0, 0)
    assert alloc.reserve("H000", "a", 1)["status"] == "DUPLICATE" and dock_state(path) == (0, 0)
    alloc.reserve("H000", "c", 3)
    assert alloc.reserve("H000", "a", 1)["status"] == "DUPLICATE", "a known ref wins over FULL"
    m = alloc.metrics()
    assert (m["reserved"], m["duplicates"], m["rejected_full"]) == (2, 3, 1)
    alloc.close()


def test_m3_concurrent_same_reference(box):
    from fleetscale.allocator import BayAllocator

    path = dock_db(box, bays=9)
    gate = threading.Barrier(3)

    def plan(wid, ref):
        gate.wait(1.5)
        return {"by": threading.get_ident()}

    pool = [BayAllocator(path, plan) for _ in range(3)]
    results = run_threads([lambda a=a: a.reserve("H000", "same") for a in pool])
    assert not [r for r in results if isinstance(r, BaseException)], results
    assert sorted(r["status"] for r in results) == ["DUPLICATE", "DUPLICATE", "RESERVED"]
    assert len({json.dumps(r["plan"]) for r in results}) == 1, "duplicates return the first plan"
    assert dock_state(path) == (1, 1)
    assert sum(run_threads([lambda a=a: a.release("same") for a in pool * 2])) == 1
    assert dock_state(path) == (0, 0)
    for a in pool:
        a.close()


def test_m3_lock_waits_are_survived_and_bounded(box):
    from fleetscale.allocator import BayAllocator
    from fleetscale.models import LockRetryExhausted

    path = dock_db(box)
    blocker = sqlite3.connect(str(path), isolation_level=None, check_same_thread=False)
    patient = BayAllocator(path)
    blocker.execute("BEGIN IMMEDIATE")
    timer = threading.Timer(0.3, lambda: blocker.execute("ROLLBACK"))
    timer.start()
    assert patient.reserve("H000", "wait")["status"] == "RESERVED"
    timer.join()
    assert patient.metrics()["lock_errors"] == 0

    hasty = BayAllocator(path, busy_timeout_ms=30, max_retries=2)
    blocker.execute("BEGIN IMMEDIATE")
    t0 = time.monotonic()
    with pytest.raises(LockRetryExhausted):
        hasty.reserve("H000", "never")
    assert time.monotonic() - t0 < 3
    blocker.execute("ROLLBACK")
    blocker.close()
    m = hasty.metrics()
    assert (m["lock_errors"], m["retries"], m["reserved"]) == (1, 2, 0)
    assert hasty.reserve("H000", "never")["status"] == "RESERVED", "the allocator recovers afterwards"
    assert dock_state(path) == (2, 2)
    patient.close()
    hasty.close()


# --------------------------------------------------------------------------- M4
class Clock:
    now = 0.0

    def __call__(self):
        return self.now


def test_m4_memory_stays_bounded():
    from fleetscale.cache import RouteCache

    cap, item = 2 * 1024 * 1024, 64 * 1024
    cache = RouteCache(lambda k: bytes(bytearray(item)), max_entries=10_000, max_bytes=cap)
    gc.collect()
    tracemalloc.start()
    try:
        for i in range(400):
            cache.get(i)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert peak <= cap + 1024 * 1024, f"peak={peak}"
    stats = cache.stats()
    assert (stats["entries"], stats["bytes"], stats["evictions"]) == (32, cap, 368)
    assert stats["peak_bytes"] == cap


def test_m4_lru_order_and_entry_bound():
    from fleetscale.cache import RouteCache

    calls = []
    cache = RouteCache(lambda k: calls.append(k) or bytes(1), max_entries=3)
    for key in "abc":
        cache.get(key)
    cache.get("a")          # refreshes a, so b is now the oldest
    cache.get("d")          # evicts b
    assert len(cache) == 3
    calls.clear()
    for key in "acd":
        cache.get(key)
    assert calls == []
    cache.get("b")          # evicts a
    cache.get("a")
    assert calls == ["b", "a"]
    s = cache.stats()
    assert (s["hits"], s["misses"], s["loads"], s["evictions"], s["entries"]) == (4, 6, 6, 3, 3)


def test_m4_byte_bound_and_oversize_values():
    from fleetscale.cache import RouteCache

    cache = RouteCache(lambda k: bytes(k[1]), max_entries=100, max_bytes=100)
    cache.get(("a", 40))
    cache.get(("b", 40))
    assert len(cache.get(("huge", 101))) == 101
    assert (cache.stats()["entries"], cache.stats()["oversize"], cache.stats()["evictions"]) == (2, 1, 0)
    cache.get(("c", 20))
    assert (cache.stats()["bytes"], cache.stats()["entries"]) == (100, 3)
    cache.get(("d", 60))    # needs both a and b gone
    s = cache.stats()
    assert (s["bytes"], s["entries"], s["evictions"], s["peak_bytes"]) == (80, 2, 2, 100)
    cache.get(("full", 100))
    assert (cache.stats()["bytes"], cache.stats()["entries"]) == (100, 1)


def test_m4_ttl_is_absolute():
    from fleetscale.cache import RouteCache

    clock, calls = Clock(), []
    cache = RouteCache(lambda k: calls.append(k) or bytes(4), ttl_s=10, clock=clock)
    cache.get("k")
    for now in (6, 9.5):
        clock.now = now
        cache.get("k")
    assert len(calls) == 1
    clock.now = 10          # age == ttl is expired, and the hits above did not extend it
    cache.get("k")
    s = cache.stats()
    assert (len(calls), s["expirations"], s["entries"], s["bytes"]) == (2, 1, 1, 4)


def stampede(cache, key, release, n=10):
    """Start n concurrent gets and open the loader gate once they have piled up."""
    out = []

    def one():
        try:
            out.append(cache.get(key))
        except BaseException as exc:  # noqa: BLE001
            out.append(exc)

    threads = [threading.Thread(target=one, daemon=True) for _ in range(n)]
    for t in threads:
        t.start()
    deadline = time.monotonic() + 1.5
    while cache.stats().get("coalesced", 0) < n - 1 and time.monotonic() < deadline:
        time.sleep(0.002)
    release.set()
    for t in threads:
        t.join(5)
    return out


def test_m4_stampede_is_coalesced():
    from fleetscale.cache import RouteCache

    release, calls = threading.Event(), []

    def loader(key):
        calls.append(key)
        release.wait(3)
        return bytes(8)

    cache = RouteCache(loader)
    out = stampede(cache, "cold", release)
    assert calls == ["cold"] and len({id(v) for v in out}) == 1 and len(out) == 10
    s = cache.stats()
    assert (s["misses"], s["loads"], s["coalesced"], s["hits"]) == (1, 1, 9, 0)


def test_m4_loader_errors_reach_every_waiter_and_are_not_cached():
    from fleetscale.cache import RouteCache

    release, calls = threading.Event(), []

    def loader(key):
        calls.append(key)
        if len(calls) == 1:
            release.wait(3)
            raise LookupError("boom")
        return bytes(3)

    cache = RouteCache(loader)
    out = stampede(cache, "k", release, 6)
    assert len(out) == 6 and all(isinstance(v, LookupError) for v in out), out
    assert cache.get("k") == bytes(3) and len(calls) == 2
    assert cache.stats()["loads"] == 1


def test_m4_loads_do_not_block_other_keys():
    from fleetscale.cache import RouteCache

    entered, release = threading.Event(), threading.Event()

    def loader(key):
        if key == "slow":
            entered.set()
            release.wait(4)
        return key.encode()

    cache = RouteCache(loader)
    cache.get("warm")
    slow = threading.Thread(target=cache.get, args=("slow",), daemon=True)
    slow.start()
    assert entered.wait(2)
    try:
        got = run_threads([lambda: cache.get("warm"), lambda: cache.get("cold"), cache.stats], timeout=2)
    finally:
        release.set()
        slow.join(5)
    assert got[:2] == [b"warm", b"cold"]


@pytest.mark.parametrize("how", ["invalidate", "invalidate_where"])
def test_m4_invalidation_beats_inflight_load(how):
    from fleetscale.cache import RouteCache

    entered, release, versions = threading.Event(), threading.Event(), iter((b"old", b"new", b"extra"))

    def loader(key):
        value = next(versions)
        if value == b"old":
            entered.set()
            release.wait(4)
        return value

    cache = RouteCache(loader)
    old = []
    reader = threading.Thread(target=lambda: old.append(cache.get("k")), daemon=True)
    reader.start()
    assert entered.wait(2)
    try:
        result = cache.invalidate("k") if how == "invalidate" else cache.invalidate_where(lambda k, v: False)
        assert not result
        fresh = run_threads([lambda: cache.get("k")], timeout=2)
    finally:
        release.set()
        reader.join(5)
    assert old == [b"old"] and fresh == [b"new"]
    assert cache.get("k") == b"new", "a stale load must not overwrite the fresh value"
    assert cache.invalidate("k") is True and cache.invalidate("k") is False
    assert cache.stats()["bytes"] == 0 and cache.get("k") == b"extra"


def test_m4_tariff_publication_invalidates_exactly_the_affected_lanes(box):
    from fleetscale.engine import DispatchEngine

    engine = DispatchEngine(build_v1(box / "a.db", hubs=6, parcels=5))
    # H000/H003 are NORTH, H001/H004 are EAST, H002/H005 are SOUTH
    lanes = [("H000", "H001", "PRIORITY"), ("H003", "H004", "STANDARD"), ("H000", "H002", "EXPRESS"),
             ("H001", "H000", "PRIORITY")]
    before = [engine.quote(*lane, 10, 600) for lane in lanes]
    loads = engine.cache.stats()["loads"]
    tid = engine.publish_tariff("NORTH", "EAST", "PRIORITY", 550, 7777, 1)
    after = [engine.quote(*lane, 10, 600) for lane in lanes]
    assert (after[0]["tariff_id"], after[0]["cents"]) == (tid, 7787) and after[1:] == before[1:]
    assert engine.cache.stats()["loads"] == loads + 1
    tid = engine.publish_tariff("NORTH", "SOUTH", "STANDARD", 590, 100, 2)
    assert engine.quote(*lanes[2], 10, 600)["tariff_id"] == tid, "STANDARD is the fallback of EXPRESS"
    assert engine.quote(*lanes[2], 10, 589)["tariff_id"] == before[2]["tariff_id"]
    assert engine.cache.stats()["loads"] == loads + 2
    engine.close()


# --------------------------------------------------------------------------- M5
def import_db(box, hubs=6):
    path = build_v1(box / "imp.db", hubs=hubs, vehicles=5, parcels=0)
    return path, open_v2(path)


def counters(path):
    return {w: (n, kg) for w, n, kg in rows_of(path, "SELECT id, inbound_count, inbound_weight FROM warehouses")}


def test_m5_commits_and_rollup_writes_are_bounded(box):
    from fleetscale.importer import ManifestImporter

    path, conn = import_db(box)
    conn.execute("UPDATE warehouses SET reserved_bays = 7")
    rng = random.Random(3)
    data = [row(f"P{i}", f"H{rng.randrange(6):03d}", weight=rng.randint(1, 99)) for i in range(1050)]
    log = SqlLog(conn)
    report = ManifestImporter(conn, 200).import_rows("M", data)
    assert log.commits == 6 and (report.commits, report.chunks) == (6, 6)
    assert log.count("UPDATE WAREHOUSES") <= 6 * 6
    assert log.selects <= 2 * 6
    conn.close()
    assert (report.rows, report.inserted, report.duplicates, report.failed_chunks) == (1050, 1050, 0, [])
    assert [r[0] for r in rows_of(path, "SELECT parcel_code FROM parcels ORDER BY id")] == [
        d["parcel_code"] for d in data]
    want = defaultdict(lambda: [0, 0])
    for d in data:
        want[d["warehouse_id"]][0] += 1
        want[d["warehouse_id"]][1] += d["weight"]
    assert counters(path) == {w: tuple(v) for w, v in want.items()}
    assert set(rows_of(path, "SELECT reserved_bays FROM warehouses")) == {(7,)}


def test_m5_replay_is_idempotent(box):
    from fleetscale.importer import ManifestImporter

    path, conn = import_db(box)
    data = [row(f"P{i}", weight=i + 1) for i in range(30)]
    ManifestImporter(conn, 7).import_rows("M", data)
    state = rows_of(path, "SELECT * FROM parcels ORDER BY id"), counters(path)
    report = ManifestImporter(conn, 11).import_rows("M", iter(data))
    assert (report.inserted, report.updated, report.duplicates, report.conflicts) == (0, 0, 30, 0)
    assert (rows_of(path, "SELECT * FROM parcels ORDER BY id"), counters(path)) == state
    assert ManifestImporter(conn, 11).import_rows("OTHER", data).inserted == 30, "the key includes the manifest"
    conn.close()


def test_m5_upserts_equal_sequential_semantics(box):
    from fleetscale.importer import ManifestImporter

    path, conn = import_db(box)
    rng = random.Random(8)
    model, order, tally, locked = {}, [], Counter(), set()
    weights = defaultdict(lambda: [0, 0])
    importer = ManifestImporter(conn, 25)
    for round_no in range(3):
        data = [row(f"P{rng.randrange(70)}", f"H{rng.randrange(3):03d}", tier=rng.choice(tuple(RANK)),
                    weight=rng.randint(1, 3)) for _ in range(160)]
        got = importer.import_rows("M", data)
        expect = Counter()
        for d in data:
            code, payload = d["parcel_code"], tuple(d[f] for f in FIELDS)
            old = model.get(code)
            if old == payload:
                expect["duplicates"] += 1
                continue
            if code in locked:
                expect["conflicts"] += 1
                continue
            expect["inserted" if old is None else "updated"] += 1
            if old is None:
                order.append(code)
            else:
                weights[old[0]][0] -= 1
                weights[old[0]][1] -= old[3]
            model[code] = payload
            weights[payload[0]][0] += 1
            weights[payload[0]][1] += payload[3]
        assert {k: getattr(got, k) for k in ("inserted", "updated", "duplicates", "conflicts")} == {
            k: expect[k] for k in ("inserted", "updated", "duplicates", "conflicts")}
        tally.update(expect)
        if round_no == 0:
            locked = set(order[:20])
            conn.executemany("UPDATE parcels SET status='ASSIGNED' WHERE parcel_code=?", [(c,) for c in locked])
    assert min(tally[k] for k in ("inserted", "updated", "duplicates", "conflicts")) > 0
    conn.close()
    stored = rows_of(path, f"SELECT parcel_code, {','.join(FIELDS)} FROM parcels ORDER BY id")
    assert stored == [(c, *model[c]) for c in order]
    got = counters(path)
    assert {w: got[w] for w in ("H000", "H001", "H002")} == {w: tuple(weights[w]) for w in ("H000", "H001", "H002")}


def test_m5_bad_record_rejects_only_its_chunk(box):
    from fleetscale.importer import ManifestImporter

    path, conn = import_db(box)
    data = [row(f"P{i}") for i in range(50)]
    data[13]["weight"] = 0
    data[17]["tier"] = "TELEPORT"
    data[48]["dest_warehouse_id"] = "NOPE"
    log = SqlLog(conn)
    report = ManifestImporter(conn, 10).import_rows("M", data)
    conn.close()
    assert [(f["chunk_index"], f["row_index"], f["parcel_code"]) for f in report.failed_chunks] == [
        (1, 13, "P13"), (4, 48, "P48")]
    assert all(f["error"] for f in report.failed_chunks)
    assert (report.rows, report.chunks, report.commits, report.inserted) == (50, 5, 3, 30) and log.commits == 3
    kept = [f"P{i}" for i in (*range(10), *range(20, 40))]
    assert [r[0] for r in rows_of(path, "SELECT parcel_code FROM parcels ORDER BY id")] == kept
    assert counters(path)["H000"] == (30, 300)


def test_m5_streams_and_lets_dock_writers_interleave(box):
    from fleetscale.allocator import BayAllocator
    from fleetscale.importer import ManifestImporter

    path, conn = import_db(box)
    alloc = BayAllocator(path, busy_timeout_ms=50, max_retries=1)
    visible = []

    def source():
        for i in range(60):
            if i % 20 == 5:
                assert alloc.reserve("H000", f"dock-{i}")["status"] == "RESERVED"
                visible.append(rows_of(path, "SELECT COUNT(*) FROM parcels")[0][0])
            yield row(f"P{i}")

    report = ManifestImporter(conn, 20).import_rows("M", source())
    conn.close()
    alloc.close()
    assert report.inserted == 60 and visible == [0, 20, 40]
    assert rows_of(path, "SELECT reserved_bays, inbound_count FROM warehouses WHERE id='H000'") == [(3, 60)]


def test_m5_database_error_rolls_back_the_open_chunk(box):
    from fleetscale.importer import ManifestImporter

    path, conn = import_db(box)
    conn.execute("CREATE TRIGGER veto BEFORE INSERT ON parcels WHEN NEW.parcel_code = 'P15'"
                 " BEGIN SELECT RAISE(ABORT, 'disk trouble'); END")
    with pytest.raises(sqlite3.DatabaseError):
        ManifestImporter(conn, 10).import_rows("M", [row(f"P{i}") for i in range(30)])
    assert not conn.in_transaction
    conn.close()
    assert rows_of(path, "SELECT COUNT(*) FROM parcels") == [(10,)] and counters(path)["H000"] == (10, 100)


def test_m5_cpu_throughput(box):
    from fleetscale.importer import ManifestImporter

    path, conn = import_db(box)
    data = [row(f"P{i}", f"H{i % 6:03d}") for i in range(3000)]

    def row_by_row():
        for d in data:
            conn.execute("INSERT INTO parcels (manifest_id, parcel_code, warehouse_id, dest_warehouse_id, tier, weight,"
                         " x, y, ready_at, due_at) VALUES ('SLOW',?,?,?,?,?,?,?,?,?)",
                         (d["parcel_code"], *(d[f] for f in FIELDS)))
            conn.execute("UPDATE warehouses SET inbound_count = inbound_count + 1, inbound_weight = inbound_weight + ?"
                         " WHERE id = ?", (d["weight"], d["warehouse_id"]))

    fast = min(cpu(lambda m=m: ManifestImporter(conn, 500).import_rows(m, data))[0] for m in ("A", "B"))
    slow, _ = cpu(row_by_row)
    conn.close()
    assert fast * 2 <= slow, f"chunked={fast:.3f}s row-by-row={slow:.3f}s"


# --------------------------------------------------------------------------- M6
def shape(d):
    return d.admitted, d.status, d.code, d.reason, d.retry_after_ms


OK = (True, 200, "ADMITTED", None, 0)


def test_m6_token_bucket_is_exact_and_prioritised():
    from fleetscale.capacity import AdmissionController
    from fleetscale.models import ValidationError

    ctl = AdmissionController(rate_per_s=3, burst=10, warehouse_slots=1000, express_slots=0)
    assert [shape(ctl.admit("STANDARD", "W", 0)) for _ in range(5)] == [OK] * 5     # 10 -> 5 tokens
    assert shape(ctl.admit("STANDARD", "W", 0)) == (False, 429, "SHED_CAPACITY", "TOKENS", 334)
    assert [shape(ctl.admit("PRIORITY", "W", 0)) for _ in range(3)] == [OK] * 3     # 5 -> 2
    assert shape(ctl.admit("PRIORITY", "W", 0)) == (False, 429, "SHED_CAPACITY", "TOKENS", 334)
    assert [shape(ctl.admit("EXPRESS", "W", 0)) for _ in range(2)] == [OK] * 2      # 2 -> 0
    assert shape(ctl.admit("EXPRESS", "W", 0)) == (False, 429, "SHED_CAPACITY", "TOKENS", 334)
    assert shape(ctl.admit("STANDARD", "W", 0))[4] == 2000
    assert not ctl.admit("EXPRESS", "W", 333).admitted
    assert ctl.admit("EXPRESS", "W", 334).admitted                                  # 1.002 -> 0.002
    assert not ctl.admit("EXPRESS", "W", 100).admitted, "time never flows backwards"
    assert shape(ctl.admit("EXPRESS", "W", 334))[4] == 333
    assert ctl.admit("EXPRESS", "W", 667).admitted                                  # 0.002 + 0.999
    assert [ctl.admit("EXPRESS", "W", 10_000_000).admitted for _ in range(11)] == [True] * 10 + [False]
    with pytest.raises(ValidationError):
        ctl.admit("DRONE", "W", 0)


def test_m6_warehouse_slots_protect_express_and_shed_costs_nothing():
    from fleetscale.capacity import AdmissionController

    ctl = AdmissionController(rate_per_s=1, burst=10, warehouse_slots=3, express_slots=1, slot_retry_ms=750)
    assert ctl.admit("STANDARD", "A", 0).admitted and ctl.admit("PRIORITY", "A", 0).admitted
    full = (False, 429, "SHED_CAPACITY", "WAREHOUSE_SLOTS", 750)
    assert [shape(ctl.admit(t, "A", 0)) for t in ("STANDARD", "PRIORITY") * 5] == [full] * 10
    assert ctl.admit("EXPRESS", "A", 0).admitted
    assert shape(ctl.admit("EXPRESS", "A", 0)) == full
    # 3 tokens spent so far: exactly 7 remain for another warehouse trio
    assert [ctl.admit("EXPRESS", w, 0).admitted for w in "BBBCCCDD"] == [True] * 7 + [False]
    ctl.release("A")
    ctl.release("ghost")
    ctl.release("ghost")
    assert ctl.admit("EXPRESS", "A", 1000).admitted
    assert ctl.admit("EXPRESS", "ghost", 2000).admitted


def test_m6_admission_is_thread_safe():
    from fleetscale.capacity import AdmissionController

    ctl = AdmissionController(rate_per_s=1, burst=500, warehouse_slots=10_000, express_slots=0)
    results = run_threads([lambda: sum(ctl.admit("EXPRESS", "W", 0).admitted for _ in range(200)) for _ in range(8)])
    assert sum(results) == 500


def overload_trace(seconds=5, rate=60, factor=3, seed=17):
    rng = random.Random(seed)
    trace = []
    for i in range(rate * factor * seconds):
        ready = rng.randrange(0, 1100)
        trace.append({"at_ms": rng.randrange(seconds * 1000),
                      **row(f"A{i:05d}", rng.choice(("H000", "H000", f"H{rng.randrange(12):03d}")),
                            f"H{rng.randrange(12):03d}", rng.choices(tuple(RANK), (25, 25, 50))[0],
                            rng.randint(1, 50), rng.randint(0, 2000), rng.randint(0, 2000), ready, ready + 200)})
    return trace


@pytest.fixture()
def peak(box):
    from fleetscale.config import EngineConfig
    from fleetscale.engine import DispatchEngine

    path = build_v1(box / "peak.db", hubs=12, vehicles=150, parcels=100, seed=6)
    engine = DispatchEngine(path, EngineConfig(cache_max_bytes=1024 * 1024))
    trace = overload_trace()
    report = engine.run_peak(trace, "STORM")
    yield path, trace, (report if isinstance(report, dict) else report.to_dict())
    engine.close()


def test_m6_overload_protects_express_and_sheds_standard(peak):
    _, trace, report = peak
    offered = Counter(t["tier"] for t in trace)
    adm = report["admission"]
    assert {t: adm[t]["offered"] for t in RANK} == offered and report["offered"] == len(trace)
    assert adm["EXPRESS"]["within_sla"] >= 0.99 * offered["EXPRESS"] and report["express_sla_pct"] >= 99.0
    assert adm["STANDARD"]["shed"] >= 0.6 * offered["STANDARD"]
    assert all(c["admitted"] + c["shed"] == c["offered"] and c["completed"] == c["admitted"] for c in adm.values())
    assert sum(c["admitted"] for c in adm.values()) <= 60 + 60 * 5
    assert report["completed"] == sum(c["completed"] for c in adm.values())


def test_m6_shed_requests_are_structured_and_never_imported(peak):
    path, trace, report = peak
    shed = report["shed"]
    assert len(shed) == sum(c["shed"] for c in report["admission"].values()) > 0
    source = {t["parcel_code"]: t for t in trace}
    for s in shed:
        t = source[s["parcel_code"]]
        assert (s["tier"], s["warehouse_id"], s["at_ms"]) == (t["tier"], t["warehouse_id"], t["at_ms"])
        assert (s["status"], s["code"]) == (429, "SHED_CAPACITY") and s["retry_after_ms"] > 0
        assert s["reason"] in ("TOKENS", "WAREHOUSE_SLOTS")
    order = [t["parcel_code"] for t in sorted(trace, key=lambda t: t["at_ms"])]
    codes = [s["parcel_code"] for s in shed]
    assert codes == [c for c in order if c in set(codes)]
    stored = {r[0] for r in rows_of(path, "SELECT parcel_code FROM parcels WHERE manifest_id='STORM'")}
    assert stored == set(source) - set(codes)


def test_m6_report_unifies_every_subsystem(peak):
    path, _, report = peak
    done = report["completed"]
    imp, sql, cache = report["importer"], report["sql"], report["cache"]
    assert (imp["rows"], imp["inserted"], imp["failed_chunks"]) == (done, done, 0)
    assert imp["chunks"] == imp["commits"] == report["waves"]
    assert sql["commits"] <= 2 * report["waves"]
    assert 0 < sql["selects"] <= 12 * (report["waves"] + imp["chunks"]) + 3 * cache["loads"]
    assert report["matcher"]["parcels"] > 0
    assert report["matcher"]["comparisons"] <= 100 * report["matcher"]["parcels"]
    assert cache["bytes"] <= cache["peak_bytes"] <= 1024 * 1024 and cache["evictions"] > 0
    dock = report["allocator"]
    assert dock["reserved"] > 0 and dock["lock_errors"] == dock["oversubscribed_bays"] == 0
    assert rows_of(path, "SELECT COUNT(*) FROM bay_reservations")[0][0] == dock["reserved"]
    assert rows_of(path, "SELECT SUM(reserved_bays) FROM warehouses") == [(0,)], "completed waves free their docks"
    assert report["budgets"] == {
        "max_selects_per_unit": 12, "max_commits_per_unit": 2, "max_comparisons_per_parcel": 100,
        "max_cache_bytes": 1024 * 1024, "min_express_sla_pct": 99.0}
    assert report["violations"] == [] and report["within_budget"] is True


def test_m6_priority_order_and_sla_accounting(box):
    """Two requests per tick: EXPRESS overtakes, and latency is measured at the tick end."""
    from fleetscale.config import EngineConfig
    from fleetscale.engine import DispatchEngine

    path = build_v1(box / "a.db", hubs=3, vehicles=10, parcels=0)
    cfg = EngineConfig(rate_per_s=100, burst=100, service_per_tick=2, express_sla_ms=1500)
    engine = DispatchEngine(path, cfg)
    trace = [{"at_ms": at, **row(code, tier=tier)} for at, code, tier in (
        (900, "s1", "STANDARD"), (10, "s2", "STANDARD"), (20, "p1", "PRIORITY"), (400, "e1", "EXPRESS"),
        (450, "e2", "EXPRESS"), (460, "e3", "EXPRESS"), (3000, "e4", "EXPRESS"))]
    report = engine.run_peak(trace, "T").to_dict()
    engine.close()
    assert [r[0] for r in rows_of(path, "SELECT parcel_code FROM parcels ORDER BY id")] == [
        "e1", "e2", "e3", "p1", "s2", "s1", "e4"]
    adm = report["admission"]
    # e3 finishes at 2000 ms: 1540 ms after arrival, just outside the 1500 ms target
    assert (adm["EXPRESS"]["within_sla"], adm["EXPRESS"]["completed"]) == (3, 4)
    assert (adm["PRIORITY"]["within_sla"], adm["STANDARD"]["within_sla"]) == (0, 0)
    assert report["express_sla_pct"] == 75.0 and report["waves"] == 4
    assert report["violations"] == ["EXPRESS_SLA"] and report["within_budget"] is False


def test_m6_budget_violations_are_reported_in_order(box):
    from fleetscale.allocator import BayAllocator
    from fleetscale.config import EngineConfig
    from fleetscale.engine import DispatchEngine

    path = build_v1(box / "a.db", hubs=4, vehicles=80, parcels=80)
    idle = DispatchEngine(path)
    assert idle.capacity_report().to_dict()["violations"] == [] and idle.capacity_report().express_sla_pct == 100.0
    idle.close()
    cfg = EngineConfig(max_selects_per_unit=0, max_commits_per_unit=0, max_comparisons_per_parcel=0,
                       busy_timeout_ms=20, max_retries=0)
    engine = DispatchEngine(path, cfg)
    engine.run_dispatch("w")
    blocker = raw(path)
    blocker.execute("BEGIN IMMEDIATE")
    with pytest.raises(Exception):
        engine.allocator.reserve("H000", "blocked")
    blocker.execute("ROLLBACK")
    blocker.execute("INSERT INTO bay_reservations (ref, warehouse_id, bays, plan_json) VALUES ('x','H001',60,'{}')")
    blocker.close()
    names = engine.capacity_report().to_dict()["violations"]
    engine.close()
    assert names == ["SQL_BUDGET", "WRITE_AMPLIFICATION", "MATCHER_BUDGET", "LOCK_ERRORS", "BAY_OVERSUBSCRIPTION"]


def test_m6_dispatch_wave_is_equivalent_and_cheap(box):
    from fleetscale.config import EngineConfig
    from fleetscale.engine import DispatchEngine
    from fleetscale.models import Parcel, Vehicle

    path = build_v1(box / "a.db", hubs=9, vehicles=300, parcels=700, seed=12, bays=8)
    batch = naive_batch(path, None, 600)
    fleet = [Vehicle(*r[:9]) for r in rows_of(path, "SELECT * FROM vehicles ORDER BY id") if r[9] == "AVAILABLE"]
    done, failed = naive_match([Parcel(p["id"], *(p[k] for k in ("warehouse_id", "tier", "weight", "x", "y",
                                                                 "ready_at", "due_at"))) for p in batch], fleet, 120)
    meta = {p["id"]: p for p in batch}
    load = Counter(meta[d[0]]["warehouse_id"] for d in done)
    blocked = {w for w, n in load.items() if math.ceil(n / 8) > 8}
    assert blocked and len(blocked) < len(load), "the fixture must exercise dock back-pressure"

    engine = DispatchEngine(path, EngineConfig())
    before = engine.profiler.snapshot()
    result = engine.run_dispatch("wave", None, 600)
    after = engine.profiler.snapshot()
    loads = engine.cache.stats()["loads"]
    assert after["commits"] - before["commits"] == 1
    assert after["selects"] - before["selects"] <= 12 + 3 * loads
    assert result["deferred"] == [d[0] for d in done if meta[d[0]]["warehouse_id"] in blocked]
    assert result["unassigned"] == failed
    kept = [d for d in done if meta[d[0]]["warehouse_id"] not in blocked]
    assert [(a["parcel_id"], a["vehicle_id"], a["pickup_at"], a["cost"], a["tariff_cents"], tuple(a["alternates"]))
            for a in result["assigned"]] == [(d[0], d[1], d[3], d[4], meta[d[0]]["tariff_cents"], d[5]) for d in kept]
    assert all((a["eta"] is None) == (meta[a["parcel_id"]]["dest_region"] is None) for a in result["assigned"])
    assert engine.complete_wave("wave") == len(load) - len(blocked)
    engine.close()
    assert {r[0] for r in rows_of(path, "SELECT parcel_id FROM assignments WHERE wave_id='wave'")} == {
        d[0] for d in kept}
    assert rows_of(path, "SELECT COUNT(*) FROM parcels WHERE status='ASSIGNED' AND id IN"
                         " (SELECT parcel_id FROM assignments)") == [(len(kept),)]


def test_m6_concurrent_quotes_share_one_lane_load(box):
    from fleetscale.engine import DispatchEngine

    engine = DispatchEngine(build_v1(box / "a.db", parcels=5))
    gate = threading.Barrier(8)

    def ask():
        gate.wait(5)
        return [engine.quote("H000", f"H00{i}", "STANDARD", 5, 100) for i in range(1, 6)]

    results = run_threads([ask] * 8)
    assert all(r == results[0] for r in results), results
    assert engine.cache.stats()["loads"] == 5
    engine.close()


def cli(*args):
    env = {**os.environ, "PYTHONPATH": str(APP)}
    proc = subprocess.run([sys.executable, "-m", "fleetscale.cli", *map(str, args)], capture_output=True, text=True,
                          env=env, cwd=APP, timeout=30)
    return proc.returncode, (json.loads(proc.stdout) if proc.stdout.strip() else proc.stderr)


def test_m6_cli_end_to_end(box):
    path = build_v1(box / "cli.db", hubs=12, vehicles=150, parcels=60, seed=6)
    code, out = cli("migrate", "--db", path)
    assert code == 0 and out["migrated"] is True and out["schema_version"] == 2
    assert cli("migrate", "--db", path)[1]["migrated"] is False
    assert rows_of(path, "PRAGMA journal_mode") == [("wal",)]

    manifest = box / "m.jsonl"
    manifest.write_text("".join(json.dumps(row(f"C{i % 25}")) + "\n" for i in range(30)))
    code, out = cli("import", "--db", path, "--manifest-id", "CLI", "--file", manifest, "--chunk-size", 10)
    assert code == 0 and (out["inserted"], out["duplicates"], out["commits"]) == (25, 5, 3)
    code, out = cli("dispatch", "--db", path, "--wave-id", "w1", "--warehouse", "H000")
    assert code == 0 and out["assigned"]

    trace = box / "t.jsonl"
    trace.write_text("".join(json.dumps(t) + "\n" for t in overload_trace(seconds=2)))
    code, out = cli("simulate-peak", "--db", path, "--arrivals", trace)
    assert code == 0 and out["within_budget"] is True and out["admission"]["STANDARD"]["shed"] > 0
    code, out = cli("simulate-peak", "--db", path, "--arrivals", trace, "--manifest-id", "P2", "--rate-per-s", 5,
                    "--burst", 10)
    assert code == 3 and out["violations"] == ["EXPRESS_SLA"]
    code, out = cli("quote", "--db", path, "--origin", "H000", "--dest", "NOPE", "--tier", "EXPRESS", "--weight", 1)
    assert code == 2 and out["error"] == "NotFoundError"
