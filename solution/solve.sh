#!/usr/bin/env bash
# Reference optimisation for FleetScale (M1-M6). Idempotent: every file is written whole.
set -euo pipefail

APP_DIR="${HARBOR_APP_DIR:-/app}"
PKG="${APP_DIR}/fleetscale"
cd "${APP_DIR}"

# version bump
cat > "${PKG}/__init__.py" <<'FLEETSCALE_EOF'
"""FleetScale - logistics sorting and route-matching engine."""

__version__ = "2.0.0"
FLEETSCALE_EOF

# M1: WAL, busy timeout, composite indexes, in-place migration
cat > "${PKG}/db.py" <<'FLEETSCALE_EOF'
"""SQLite schema, connection factory and statement profiler."""

from __future__ import annotations

import sqlite3
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS warehouses (
    id             TEXT PRIMARY KEY,
    name           TEXT NOT NULL,
    region         TEXT NOT NULL,
    x              INTEGER NOT NULL,
    y              INTEGER NOT NULL,
    is_hot         INTEGER NOT NULL DEFAULT 0,
    dock_bays      INTEGER NOT NULL,
    reserved_bays  INTEGER NOT NULL DEFAULT 0,
    inbound_count  INTEGER NOT NULL DEFAULT 0,
    inbound_weight INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS vehicles (
    id           TEXT PRIMARY KEY,
    warehouse_id TEXT NOT NULL,
    x            INTEGER NOT NULL,
    y            INTEGER NOT NULL,
    capacity     INTEGER NOT NULL,
    max_stops    INTEGER NOT NULL,
    speed        INTEGER NOT NULL,
    window_start INTEGER NOT NULL,
    window_end   INTEGER NOT NULL,
    status       TEXT NOT NULL DEFAULT 'AVAILABLE'
);
CREATE TABLE IF NOT EXISTS tariffs (
    id             INTEGER PRIMARY KEY,
    origin_region  TEXT NOT NULL,
    dest_region    TEXT NOT NULL,
    tier           TEXT NOT NULL,
    effective_from INTEGER NOT NULL,
    base_cents     INTEGER NOT NULL,
    per_unit_cents INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS parcels (
    id                INTEGER PRIMARY KEY,
    manifest_id       TEXT NOT NULL,
    parcel_code       TEXT NOT NULL,
    warehouse_id      TEXT NOT NULL,
    dest_warehouse_id TEXT NOT NULL,
    tier              TEXT NOT NULL,
    weight            INTEGER NOT NULL,
    x                 INTEGER NOT NULL,
    y                 INTEGER NOT NULL,
    ready_at          INTEGER NOT NULL,
    due_at            INTEGER NOT NULL,
    status            TEXT NOT NULL DEFAULT 'PENDING',
    UNIQUE (manifest_id, parcel_code)
);
CREATE TABLE IF NOT EXISTS bay_reservations (
    id           INTEGER PRIMARY KEY,
    ref          TEXT NOT NULL UNIQUE,
    warehouse_id TEXT NOT NULL,
    bays         INTEGER NOT NULL,
    plan_json    TEXT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'ACTIVE'
);
CREATE TABLE IF NOT EXISTS assignments (
    parcel_id    INTEGER PRIMARY KEY,
    wave_id      TEXT NOT NULL,
    vehicle_id   TEXT NOT NULL,
    pickup_at    INTEGER NOT NULL,
    eta          INTEGER,
    cost         INTEGER NOT NULL,
    tariff_cents INTEGER
);
"""


SCHEMA_VERSION = 2

INDEXES: dict[str, str] = {
    "ix_parcels_status_wh_due": "parcels (status, warehouse_id, due_at, id)",
    "ix_vehicles_wh_status": "vehicles (warehouse_id, status, window_end)",
    "ix_vehicles_status_end": "vehicles (status, window_end)",
    "ix_tariffs_lane": "tariffs (origin_region, dest_region, tier, effective_from, id)",
    "ix_bays_wh_status": "bay_reservations (warehouse_id, status, bays)",
}


def connect(db_path: str | Path, busy_timeout_ms: int = 5000) -> sqlite3.Connection:
    """Open a WAL connection in explicit-transaction (autocommit) mode."""
    conn = sqlite3.connect(
        str(db_path), timeout=busy_timeout_ms / 1000, isolation_level=None, check_same_thread=False
    )
    conn.row_factory = sqlite3.Row
    if conn.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
        conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


def migrate(conn: sqlite3.Connection) -> dict:
    """Bring a v1 database to the current schema in place; safe to repeat."""
    before = conn.execute("PRAGMA user_version").fetchone()[0]
    if before < SCHEMA_VERSION:
        conn.execute("BEGIN IMMEDIATE")
        try:
            for name, spec in INDEXES.items():
                conn.execute(f"CREATE INDEX IF NOT EXISTS {name} ON {spec}")
            conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
    return {"schema_version": SCHEMA_VERSION, "migrated": before < SCHEMA_VERSION, "indexes": sorted(INDEXES)}


def init_db(db_path: str | Path) -> sqlite3.Connection:
    """Create or upgrade the schema and return an open connection."""
    conn = connect(db_path)
    conn.executescript(SCHEMA)
    migrate(conn)
    return conn


class QueryProfiler:
    """Counts statements, SELECTs and durable commits on one connection.

    A commit is either an explicit ``COMMIT``/``END`` or a data-modifying statement
    executed outside of a transaction (SQLite commits those implicitly).
    """

    _WRITES = ("INSERT", "UPDATE", "DELETE", "REPLACE")

    def __init__(self, conn: sqlite3.Connection) -> None:
        self.statements = 0
        self.selects = 0
        self.commits = 0
        self._in_tx = False
        conn.set_trace_callback(self._on_statement)

    def _on_statement(self, sql: str) -> None:
        text = sql.lstrip().upper()
        if text.startswith("--"):
            return
        self.statements += 1
        if text.startswith(("SELECT", "WITH")):
            self.selects += 1
        elif text.startswith("BEGIN"):
            self._in_tx = True
        elif text.startswith(("COMMIT", "END")):
            self.commits += 1
            self._in_tx = False
        elif text.startswith("ROLLBACK") and " TO " not in text:
            self._in_tx = False
        elif text.startswith(self._WRITES) and not self._in_tx:
            self.commits += 1

    def snapshot(self) -> dict[str, int]:
        return {"statements": self.statements, "selects": self.selects, "commits": self.commits}
FLEETSCALE_EOF

# M1: set-based reads
cat > "${PKG}/repository.py" <<'FLEETSCALE_EOF'
"""Read model for dispatch planning."""

from __future__ import annotations

import json
import sqlite3
from typing import Iterable

from .models import Vehicle

_TARIFF_VERSION = """(
    SELECT t.id FROM tariffs t
    WHERE t.origin_region = o.region AND t.dest_region = d.region AND t.tier = {tier}
      AND t.effective_from <= h.ready_at
    ORDER BY t.effective_from DESC, t.id DESC LIMIT 1
)"""

_DISPATCH_SQL = """
WITH head AS (
    SELECT p.*, CASE p.tier WHEN 'EXPRESS' THEN 0 WHEN 'PRIORITY' THEN 1 ELSE 2 END AS tier_rank
    FROM parcels p
    WHERE p.status = 'PENDING' {scope}
    ORDER BY tier_rank, p.due_at, p.id
    LIMIT ?
), priced AS (
    SELECT h.*, o.name AS warehouse_name, o.region AS origin_region, d.region AS dest_region,
           COALESCE(""" + _TARIFF_VERSION.format(tier="h.tier") + ", " + _TARIFF_VERSION.format(tier="'STANDARD'") + """) AS tariff_id
    FROM head h
    LEFT JOIN warehouses o ON o.id = h.warehouse_id
    LEFT JOIN warehouses d ON d.id = h.dest_warehouse_id
)
SELECT q.id, q.manifest_id, q.parcel_code, q.warehouse_id, q.warehouse_name, q.origin_region,
       q.dest_warehouse_id, q.dest_region, q.tier, q.weight, q.x, q.y, q.ready_at, q.due_at,
       q.tariff_id, f.base_cents + f.per_unit_cents * q.weight AS tariff_cents
FROM priced q
LEFT JOIN tariffs f ON f.id = q.tariff_id
ORDER BY q.tier_rank, q.due_at, q.id
"""


def _scope(column: str, warehouse_ids: Iterable[str] | None) -> tuple[str, tuple[str, ...]]:
    if warehouse_ids is None:
        return "", ()
    return f"AND {column} IN (SELECT value FROM json_each(?))", (json.dumps(sorted(set(warehouse_ids))),)


class FleetRepository:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn

    # -- lookups -----------------------------------------------------------
    def get_warehouse(self, warehouse_id: str) -> dict | None:
        row = self.conn.execute("SELECT * FROM warehouses WHERE id = ?", (warehouse_id,)).fetchone()
        return dict(row) if row else None

    def list_warehouse_ids(self) -> list[str]:
        return [r["id"] for r in self.conn.execute("SELECT id FROM warehouses ORDER BY id")]

    def find_tariff(self, origin_region: str, dest_region: str, tier: str, at: int) -> dict | None:
        """Latest tariff version effective at ``at``; falls back to the STANDARD tier."""
        for wanted in (tier, "STANDARD"):
            row = self.conn.execute(
                "SELECT * FROM tariffs WHERE origin_region = ? AND dest_region = ? AND tier = ?"
                " AND effective_from <= ? ORDER BY effective_from DESC, id DESC LIMIT 1",
                (origin_region, dest_region, wanted, at),
            ).fetchone()
            if row:
                return dict(row)
        return None

    def lane_tariffs(self, origin_region: str, dest_region: str, tier: str) -> list[tuple]:
        """Every tariff version of a lane for ``tier`` and its STANDARD fallback."""
        rows = self.conn.execute(
            "SELECT tier, effective_from, id, base_cents, per_unit_cents FROM tariffs"
            " WHERE origin_region = ? AND dest_region = ? AND tier IN (?, 'STANDARD')"
            " ORDER BY tier, effective_from, id",
            (origin_region, dest_region, tier),
        )
        return [tuple(r) for r in rows]

    # -- planning reads ----------------------------------------------------
    def _vehicle_counts(self, warehouse_ids: Iterable[str]) -> dict[str, int]:
        scope, args = _scope("warehouse_id", warehouse_ids)
        rows = self.conn.execute(
            f"SELECT warehouse_id, COUNT(*) AS n FROM vehicles WHERE status = 'AVAILABLE' {scope}"
            " GROUP BY warehouse_id",
            args,
        )
        return {r["warehouse_id"]: r["n"] for r in rows}

    def fetch_dispatch_batch(
        self, warehouse_ids: Iterable[str] | None = None, limit: int = 500
    ) -> list[dict]:
        """Pending parcels in dispatch order, enriched for planning and billing."""
        scope, args = _scope("p.warehouse_id", warehouse_ids)
        rows = self.conn.execute(_DISPATCH_SQL.format(scope=scope), (*args, max(0, limit)))
        batch = [dict(r) for r in rows]
        if batch:
            home = self._vehicle_counts({r["warehouse_id"] for r in batch})
            for row in batch:
                row["home_vehicles"] = home.get(row["warehouse_id"], 0)
        return batch

    def fetch_available_vehicles(
        self, warehouse_ids: Iterable[str] | None = None, now: int = 0
    ) -> list[Vehicle]:
        """AVAILABLE vehicles whose shift has not ended at ``now``, ordered by id."""
        ids = self.list_warehouse_ids() if warehouse_ids is None else warehouse_ids
        scope, args = _scope("warehouse_id", ids)
        rows = self.conn.execute(
            "SELECT id, warehouse_id, x, y, capacity, max_stops, speed, window_start, window_end"
            f" FROM vehicles WHERE status = 'AVAILABLE' AND window_end >= ? {scope} ORDER BY id",
            (now, *args),
        )
        return [Vehicle(*r) for r in rows]

    def warehouse_load_summary(self, warehouse_ids: Iterable[str] | None = None) -> dict[str, dict]:
        """Backlog and spare capacity per known warehouse, keyed by id."""
        ids = None if warehouse_ids is None else sorted(set(warehouse_ids))
        scope, args = _scope("id", ids)
        out = {
            r["id"]: {"pending": 0, "pending_weight": 0, "vehicles": 0, "free_bays": r["free_bays"]}
            for r in self.conn.execute(
                f"SELECT id, dock_bays - reserved_bays AS free_bays FROM warehouses WHERE 1 {scope} ORDER BY id", args
            )
        }
        scope, args = _scope("warehouse_id", list(out))
        for r in self.conn.execute(
            "SELECT warehouse_id, COUNT(*) AS n, SUM(weight) AS w FROM parcels"
            f" WHERE status = 'PENDING' {scope} GROUP BY warehouse_id",
            args,
        ):
            out[r["warehouse_id"]].update(pending=r["n"], pending_weight=r["w"])
        for wid, count in self._vehicle_counts(list(out)).items():
            out[wid]["vehicles"] = count
        return out
FLEETSCALE_EOF

# M2: grid + time-slot index
cat > "${PKG}/matcher.py" <<'FLEETSCALE_EOF'
"""Greedy priority matching of parcels to vehicles over a spatio-temporal index."""

from __future__ import annotations

import heapq
from collections import defaultdict
from typing import Iterable, Iterator

from .models import TIER_RANK, Assignment, MatchResult, Parcel, Vehicle
from .scoring import evaluate_pair

SLOT_MINUTES = 60


class _FleetIndex:
    """Vehicles bucketed by grid cell (edge = search radius) and shift time slot.

    ``active[cell, slot]`` lists vehicles on shift during ``slot``; ``starting`` lists
    those whose shift begins in it. Scanning ``active`` for the first slot of a parcel
    and ``starting`` for the later ones visits every candidate exactly once.
    """

    def __init__(self, vehicles: Iterable[Vehicle], radius: int) -> None:
        self.cell = max(1, radius)
        self.active: dict[tuple[int, int, int], list[Vehicle]] = defaultdict(list)
        self.starting: dict[tuple[int, int, int], list[Vehicle]] = defaultdict(list)
        for v in vehicles:
            for bucket in self._buckets(v):
                bucket.append(v)

    def _buckets(self, v: Vehicle) -> Iterator[list[Vehicle]]:
        cx, cy = v.x // self.cell, v.y // self.cell
        first, last = v.window_start // SLOT_MINUTES, v.window_end // SLOT_MINUTES
        if first <= last:
            yield self.starting[cx, cy, first]
        for slot in range(first, last + 1):
            yield self.active[cx, cy, slot]

    def discard(self, v: Vehicle) -> None:
        for bucket in self._buckets(v):
            bucket.remove(v)

    def candidates(self, parcel: Parcel) -> Iterator[Vehicle]:
        cx, cy = parcel.x // self.cell, parcel.y // self.cell
        first, last = parcel.ready_at // SLOT_MINUTES, parcel.due_at // SLOT_MINUTES
        for gx in (cx - 1, cx, cx + 1):
            for gy in (cy - 1, cy, cy + 1):
                yield from self.active.get((gx, gy, first), ())
                for slot in range(first + 1, last + 1):
                    yield from self.starting.get((gx, gy, slot), ())


class SpatioTemporalMatcher:
    """Assigns parcels in priority order to the cheapest feasible vehicle.

    ``result.comparisons`` counts every parcel/vehicle pair that was examined.
    """

    def __init__(self, max_radius: int = 120) -> None:
        self.max_radius = max_radius

    def match(self, parcels: Iterable[Parcel], vehicles: Iterable[Vehicle]) -> MatchResult:
        fleet = {v.id: v for v in vehicles}
        index = _FleetIndex(fleet.values(), self.max_radius)
        used_weight = dict.fromkeys(fleet, 0)
        used_stops = dict.fromkeys(fleet, 0)
        result = MatchResult()

        for parcel in sorted(parcels, key=lambda p: (TIER_RANK[p.tier], p.due_at, p.id)):
            ranked: list[tuple[int, int, str, int]] = []
            for vehicle in index.candidates(parcel):
                result.comparisons += 1
                vid = vehicle.id
                scored = evaluate_pair(parcel, vehicle, used_weight[vid], used_stops[vid], self.max_radius)
                if scored is not None:
                    cost, dist, pickup_at = scored
                    ranked.append((cost, dist, vid, pickup_at))
            if not ranked:
                result.unassigned.append(parcel.id)
                continue
            best, *others = heapq.nsmallest(3, ranked)
            cost, dist, vehicle_id, pickup_at = best
            used_weight[vehicle_id] += parcel.weight
            used_stops[vehicle_id] += 1
            chosen = fleet[vehicle_id]
            if used_stops[vehicle_id] >= chosen.max_stops or used_weight[vehicle_id] >= chosen.capacity:
                index.discard(chosen)
            result.assignments.append(
                Assignment(
                    parcel_id=parcel.id,
                    vehicle_id=vehicle_id,
                    distance=dist,
                    pickup_at=pickup_at,
                    cost=cost,
                    alternates=tuple(r[2] for r in others),
                )
            )
        return result
FLEETSCALE_EOF

# M3: short atomic reservations, plan outside locks
cat > "${PKG}/allocator.py" <<'FLEETSCALE_EOF'
"""Dock-bay reservations for sorting hubs."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
import zlib
from pathlib import Path
from typing import Callable

from .db import connect
from .models import LockRetryExhausted, NotFoundError, ValidationError

PlanFn = Callable[[str, str], dict]
STRIPES = 64


def default_plan(warehouse_id: str, ref: str) -> dict:
    """Derive the (expensive) dock choreography for a reservation."""
    digest = f"{warehouse_id}|{ref}".encode()
    for _ in range(400):
        digest = hashlib.sha256(digest).digest()
    return {"gate": digest[0] % 16, "lane": digest[1] % 8}


def oversubscribed_bays(conn: sqlite3.Connection) -> int:
    """Total number of bays promised beyond physical dock capacity."""
    rows = conn.execute(
        "SELECT w.dock_bays AS cap, COALESCE(SUM(r.bays), 0) AS used FROM warehouses w"
        " JOIN bay_reservations r ON r.warehouse_id = w.id AND r.status = 'ACTIVE'"
        " GROUP BY w.id"
    )
    return sum(max(0, r["used"] - r["cap"]) for r in rows)


def _is_lock_error(exc: sqlite3.OperationalError) -> bool:
    text = str(exc).lower()
    return "locked" in text or "busy" in text


class BayAllocator:
    """Thread-safe dock allocator.

    The dock plan is computed before any lock is taken. The reservation itself is one
    short ``BEGIN IMMEDIATE`` transaction guarded by a conditional UPDATE, so several
    allocators (or processes) may share a database. In-process callers for the same
    warehouse additionally queue on a striped lock instead of the database lock.
    """

    def __init__(
        self,
        db_path: str | Path,
        plan_fn: PlanFn = default_plan,
        busy_timeout_ms: int = 5000,
        max_retries: int = 5,
    ) -> None:
        self.db_path = str(db_path)
        self.plan_fn = plan_fn
        self.busy_timeout_ms = busy_timeout_ms
        self.max_retries = max_retries
        self._metrics = {"reserved": 0, "rejected_full": 0, "duplicates": 0, "lock_errors": 0, "retries": 0}
        self._metrics_lock = threading.Lock()
        self._stripes = [threading.Lock() for _ in range(STRIPES)]
        self._local = threading.local()
        self._connections: list[sqlite3.Connection] = []

    def _bump(self, name: str) -> None:
        with self._metrics_lock:
            self._metrics[name] += 1

    def metrics(self) -> dict[str, int]:
        with self._metrics_lock:
            return dict(self._metrics)

    def _conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = connect(self.db_path, self.busy_timeout_ms)
            self._local.conn = conn
            with self._metrics_lock:
                self._connections.append(conn)
        return conn

    def _write(self, warehouse_id: str, body: Callable[[sqlite3.Connection], dict]) -> dict:
        """Run ``body`` in a short write transaction with bounded lock retries."""
        stripe = self._stripes[zlib.crc32(warehouse_id.encode()) % STRIPES]
        attempt = 0
        while True:
            try:
                with stripe:
                    conn = self._conn()
                    conn.execute("BEGIN IMMEDIATE")
                    try:
                        outcome = body(conn)
                        conn.execute("COMMIT")
                        return outcome
                    except BaseException:
                        if conn.in_transaction:
                            conn.execute("ROLLBACK")
                        raise
            except sqlite3.OperationalError as exc:
                if not _is_lock_error(exc):
                    raise
                if attempt >= self.max_retries:
                    self._bump("lock_errors")
                    raise LockRetryExhausted(f"database locked after {attempt + 1} attempts") from exc
                self._bump("retries")
                time.sleep(min(0.1, 0.005 * 2**attempt))
                attempt += 1

    def _existing(self, conn: sqlite3.Connection, ref: str) -> dict | None:
        row = conn.execute("SELECT * FROM bay_reservations WHERE ref = ?", (ref,)).fetchone()
        if row is None:
            return None
        return {
            "status": "DUPLICATE",
            "warehouse_id": row["warehouse_id"],
            "ref": ref,
            "bays": row["bays"],
            "plan": json.loads(row["plan_json"]),
        }

    def reserve(self, warehouse_id: str, ref: str, bays: int = 1) -> dict:
        """Reserve ``bays`` docks under the unique reference ``ref`` (idempotent per ref)."""
        if bays < 1:
            raise ValidationError("bays must be >= 1")
        full = {"status": "FULL", "warehouse_id": warehouse_id, "ref": ref, "bays": bays, "plan": None}

        def lookup() -> dict | None:
            conn = self._conn()
            wh = conn.execute(
                "SELECT dock_bays - reserved_bays AS free FROM warehouses WHERE id = ?", (warehouse_id,)
            ).fetchone()
            if wh is None:
                raise NotFoundError(f"unknown warehouse {warehouse_id}")
            return self._existing(conn, ref) or (full if wh["free"] < bays else None)

        outcome = lookup()
        if outcome is None:
            plan = self.plan_fn(warehouse_id, ref)

            def claim(conn: sqlite3.Connection) -> dict:
                known = self._existing(conn, ref)
                if known is not None:
                    return known
                claimed = conn.execute(
                    "UPDATE warehouses SET reserved_bays = reserved_bays + ?"
                    " WHERE id = ? AND reserved_bays + ? <= dock_bays",
                    (bays, warehouse_id, bays),
                ).rowcount
                if claimed == 0:
                    return full
                conn.execute(
                    "INSERT INTO bay_reservations (ref, warehouse_id, bays, plan_json) VALUES (?, ?, ?, ?)",
                    (ref, warehouse_id, bays, json.dumps(plan, sort_keys=True)),
                )
                return {"status": "RESERVED", "warehouse_id": warehouse_id, "ref": ref, "bays": bays, "plan": plan}

            outcome = self._write(warehouse_id, claim)
        self._bump({"RESERVED": "reserved", "FULL": "rejected_full", "DUPLICATE": "duplicates"}[outcome["status"]])
        return outcome

    def release(self, ref: str) -> bool:
        """Release an ACTIVE reservation; returns False when there is nothing to release."""
        row = self._conn().execute(
            "SELECT warehouse_id, status FROM bay_reservations WHERE ref = ?", (ref,)
        ).fetchone()
        if row is None or row["status"] != "ACTIVE":
            return False

        def free(conn: sqlite3.Connection) -> dict:
            flipped = conn.execute(
                "UPDATE bay_reservations SET status = 'RELEASED' WHERE ref = ? AND status = 'ACTIVE'", (ref,)
            ).rowcount
            if flipped:
                conn.execute(
                    "UPDATE warehouses SET reserved_bays = reserved_bays"
                    " - (SELECT bays FROM bay_reservations WHERE ref = ?) WHERE id = ?",
                    (ref, row["warehouse_id"]),
                )
            return {"released": bool(flipped)}

        return self._write(row["warehouse_id"], free)["released"]

    def close(self) -> None:
        """Close every connection opened by this allocator."""
        with self._metrics_lock:
            connections, self._connections = self._connections, []
        self._local = threading.local()
        for conn in connections:
            conn.close()
FLEETSCALE_EOF

# M4: byte/entry bounded LRU + TTL + single flight
cat > "${PKG}/cache.py" <<'FLEETSCALE_EOF'
"""Bounded, thread-safe, single-flight cache for expanded route matrices."""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Callable, Hashable


def default_sizeof(value: Any) -> int:
    """Accounted payload size: ``value.nbytes`` when present, else ``len(value)``."""
    nbytes = getattr(value, "nbytes", None)
    return int(nbytes) if nbytes is not None else len(value)


@dataclass
class _Entry:
    value: Any
    size: int
    expires_at: float


class _Flight:
    """One in-progress load that concurrent callers of the same key wait on."""

    __slots__ = ("done", "value", "error", "storable")

    def __init__(self) -> None:
        self.done = threading.Event()
        self.value: Any = None
        self.error: BaseException | None = None
        self.storable = True


class RouteCache:
    """Read-through LRU + TTL cache bounded by entry count and accounted bytes."""

    def __init__(
        self,
        loader: Callable[[Hashable], Any],
        max_entries: int = 512,
        max_bytes: int = 16 * 1024 * 1024,
        ttl_s: float = 900.0,
        clock: Callable[[], float] = time.monotonic,
        sizeof: Callable[[Any], int] = default_sizeof,
    ) -> None:
        self.loader = loader
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.ttl_s = ttl_s
        self.clock = clock
        self.sizeof = sizeof
        self._lock = threading.Lock()
        self._entries: OrderedDict[Hashable, _Entry] = OrderedDict()
        self._flights: dict[Hashable, _Flight] = {}
        self._bytes = 0
        self._stats = dict.fromkeys(
            ("hits", "misses", "coalesced", "loads", "evictions", "expirations", "oversize", "invalidations",
             "peak_bytes"),
            0,
        )

    # -- internals (caller holds the lock) -----------------------------------
    def _drop(self, key: Hashable) -> None:
        self._bytes -= self._entries.pop(key).size

    def _store(self, key: Hashable, value: Any) -> None:
        size = self.sizeof(value)
        if size > self.max_bytes or self.max_entries < 1:
            self._stats["oversize"] += 1
            return
        if key in self._entries:
            self._drop(key)
        while self._entries and (len(self._entries) >= self.max_entries or self._bytes + size > self.max_bytes):
            self._drop(next(iter(self._entries)))
            self._stats["evictions"] += 1
        self._entries[key] = _Entry(value, size, self.clock() + self.ttl_s)
        self._bytes += size
        self._stats["peak_bytes"] = max(self._stats["peak_bytes"], self._bytes)

    # -- public API ------------------------------------------------------------
    def get(self, key: Hashable) -> Any:
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None:
                if self.clock() < entry.expires_at:
                    self._entries.move_to_end(key)
                    self._stats["hits"] += 1
                    return entry.value
                self._drop(key)
                self._stats["expirations"] += 1
            flight = self._flights.get(key)
            leader = flight is None
            if leader:
                flight = self._flights[key] = _Flight()
                self._stats["misses"] += 1
            else:
                self._stats["coalesced"] += 1

        if not leader:
            flight.done.wait()
            if flight.error is not None:
                raise flight.error
            return flight.value

        try:
            flight.value = self.loader(key)
        except BaseException as exc:
            flight.error = exc
            raise
        finally:
            with self._lock:
                if flight.error is None:
                    self._stats["loads"] += 1
                    if flight.storable:
                        self._store(key, flight.value)
                if self._flights.get(key) is flight:
                    del self._flights[key]
            flight.done.set()
        return flight.value

    def invalidate(self, key: Hashable) -> bool:
        """Forget ``key``; a load already in progress for it will not be stored."""
        with self._lock:
            flight = self._flights.pop(key, None)
            if flight is not None:
                flight.storable = False
            if key not in self._entries:
                return False
            self._drop(key)
            self._stats["invalidations"] += 1
            return True

    def invalidate_where(self, predicate: Callable[[Hashable, Any], bool]) -> int:
        """Forget matching entries. Loads in progress are conservatively not stored."""
        with self._lock:
            for flight in self._flights.values():
                flight.storable = False
            self._flights.clear()
            doomed = [k for k, e in self._entries.items() if predicate(k, e.value)]
            for key in doomed:
                self._drop(key)
            self._stats["invalidations"] += len(doomed)
            return len(doomed)

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {**self._stats, "entries": len(self._entries), "bytes": self._bytes}
FLEETSCALE_EOF

# M5: chunked idempotent upsert with delta rollup
cat > "${PKG}/importer.py" <<'FLEETSCALE_EOF'
"""Inbound manifest import."""

from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from itertools import islice
from typing import Any, Iterable, Mapping

from .models import TIER_RANK, ValidationError

PAYLOAD_FIELDS = ("warehouse_id", "dest_warehouse_id", "tier", "weight", "x", "y", "ready_at", "due_at")
_INT_FIELDS = ("weight", "x", "y", "ready_at", "due_at")


@dataclass
class ImportReport:
    manifest_id: str
    rows: int = 0
    inserted: int = 0
    updated: int = 0
    duplicates: int = 0
    conflicts: int = 0
    chunks: int = 0
    commits: int = 0
    failed_chunks: list[dict] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


def validate_row(row: Mapping[str, Any], warehouse_ids: set[str]) -> None:
    """Raise ``ValidationError`` when ``row`` is not an importable parcel record."""
    code = row.get("parcel_code")
    if not isinstance(code, str) or not code:
        raise ValidationError("parcel_code must be a non-empty string")
    for name in _INT_FIELDS:
        value = row.get(name)
        if not isinstance(value, int) or isinstance(value, bool):
            raise ValidationError(f"{name} must be an integer")
    if row["weight"] <= 0:
        raise ValidationError("weight must be positive")
    if row["due_at"] <= row["ready_at"]:
        raise ValidationError("due_at must be after ready_at")
    if row.get("tier") not in TIER_RANK:
        raise ValidationError("unknown tier")
    for name in ("warehouse_id", "dest_warehouse_id"):
        if row.get(name) not in warehouse_ids:
            raise ValidationError(f"unknown {name}")


class ManifestImporter:
    """Chunked, idempotent manifest loader.

    Each chunk is read from the source first and then applied in one short transaction,
    so other writers can interleave between chunks. An invalid record rejects its whole
    chunk and nothing else.
    """

    def __init__(self, conn: sqlite3.Connection, chunk_size: int = 500) -> None:
        if chunk_size < 1:
            raise ValidationError("chunk_size must be >= 1")
        self.conn = conn
        self.chunk_size = chunk_size

    def import_rows(self, manifest_id: str, rows: Iterable[Mapping[str, Any]]) -> ImportReport:
        report = ImportReport(manifest_id=manifest_id)
        known = {r["id"] for r in self.conn.execute("SELECT id FROM warehouses")}
        source = iter(rows)
        while chunk := list(islice(source, self.chunk_size)):
            offset, index = report.rows, report.chunks
            report.rows += len(chunk)
            report.chunks += 1
            for position, row in enumerate(chunk):
                try:
                    validate_row(row, known)
                except ValidationError as exc:
                    report.failed_chunks.append(
                        {
                            "chunk_index": index,
                            "row_index": offset + position,
                            "parcel_code": row.get("parcel_code"),
                            "error": str(exc),
                        }
                    )
                    break
            else:
                self._apply_chunk(manifest_id, chunk, report)
        return report

    def _apply_chunk(self, manifest_id: str, chunk: list[Mapping[str, Any]], report: ImportReport) -> None:
        inserts: dict[str, tuple] = {}
        updates: dict[str, tuple] = {}
        rollup: dict[str, list[int]] = defaultdict(lambda: [0, 0])
        counts = dict.fromkeys(("inserted", "updated", "duplicates", "conflicts"), 0)

        self.conn.execute("BEGIN IMMEDIATE")
        try:
            current: dict[str, tuple] = {}
            locked: set[str] = set()
            for r in self.conn.execute(
                f"SELECT parcel_code, status, {', '.join(PAYLOAD_FIELDS)} FROM parcels"
                " WHERE manifest_id = ? AND parcel_code IN (SELECT value FROM json_each(?))",
                (manifest_id, json.dumps([row["parcel_code"] for row in chunk])),
            ):
                current[r["parcel_code"]] = tuple(r)[2:]
                if r["status"] != "PENDING":
                    locked.add(r["parcel_code"])

            for row in chunk:
                code = row["parcel_code"]
                payload = tuple(row[f] for f in PAYLOAD_FIELDS)
                previous = current.get(code)
                if previous == payload:
                    counts["duplicates"] += 1
                    continue
                if code in locked:
                    counts["conflicts"] += 1
                    continue
                if previous is None:
                    counts["inserted"] += 1
                    inserts[code] = payload
                else:
                    counts["updated"] += 1
                    (inserts if code in inserts else updates)[code] = payload
                    rollup[previous[0]][0] -= 1
                    rollup[previous[0]][1] -= previous[3]
                current[code] = payload
                rollup[payload[0]][0] += 1
                rollup[payload[0]][1] += payload[3]

            self.conn.executemany(
                f"INSERT INTO parcels (manifest_id, parcel_code, {', '.join(PAYLOAD_FIELDS)})"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [(manifest_id, code, *payload) for code, payload in inserts.items()],
            )
            self.conn.executemany(
                f"UPDATE parcels SET {', '.join(f'{f} = ?' for f in PAYLOAD_FIELDS)}"
                " WHERE manifest_id = ? AND parcel_code = ?",
                [(*payload, manifest_id, code) for code, payload in updates.items()],
            )
            self.conn.executemany(
                "UPDATE warehouses SET inbound_count = inbound_count + ?, inbound_weight = inbound_weight + ?"
                " WHERE id = ?",
                [(n, w, wid) for wid, (n, w) in sorted(rollup.items()) if n or w],
            )
            self.conn.execute("COMMIT")
        except BaseException:
            if self.conn.in_transaction:
                self.conn.execute("ROLLBACK")
            raise
        report.commits += 1
        for name, value in counts.items():
            setattr(report, name, getattr(report, name) + value)
FLEETSCALE_EOF

# M6: admission control and capacity report
cat > "${PKG}/capacity.py" <<'FLEETSCALE_EOF'
"""Priority admission control and the unified capacity report."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any

from .config import EngineConfig
from .models import TIERS, ValidationError

# Share of the bucket (percent) a tier must leave untouched for more urgent traffic.
FLOOR_PCT: dict[str, int] = {"EXPRESS": 0, "PRIORITY": 20, "STANDARD": 50}
# A cold lane costs two warehouse lookups and one tariff read.
SELECTS_PER_LANE_LOAD = 3


@dataclass(frozen=True)
class Decision:
    admitted: bool
    status: int = 200
    code: str = "ADMITTED"
    reason: str | None = None
    retry_after_ms: int = 0


class AdmissionController:
    """Token bucket with per-tier floors plus per-warehouse active slots.

    Arithmetic is done in integer milli-tokens, which makes ``rate_per_s`` exactly the
    number of milli-tokens refilled per millisecond of (virtual) time.
    """

    def __init__(
        self,
        rate_per_s: int,
        burst: int,
        warehouse_slots: int = 64,
        express_slots: int = 24,
        slot_retry_ms: int = 1000,
    ) -> None:
        self.rate_per_s = rate_per_s
        self.burst = burst
        self.warehouse_slots = warehouse_slots
        self.express_slots = express_slots
        self.slot_retry_ms = slot_retry_ms
        self._lock = threading.Lock()
        self._milli = burst * 1000
        self._last_ms: int | None = None
        self._active: dict[str, int] = {}

    def admit(self, tier: str, warehouse_id: str, now_ms: int) -> Decision:
        if tier not in TIERS:
            raise ValidationError("unknown tier")
        with self._lock:
            if self._last_ms is None:
                self._last_ms = now_ms
            elif now_ms > self._last_ms:
                refill = (now_ms - self._last_ms) * self.rate_per_s
                self._milli = min(self.burst * 1000, self._milli + refill)
                self._last_ms = now_ms

            needed = 1000 + self.burst * 1000 * FLOOR_PCT[tier] // 100
            if self._milli < needed:
                wait = -(-(needed - self._milli) // self.rate_per_s)
                return Decision(False, 429, "SHED_CAPACITY", "TOKENS", wait)
            active = self._active.get(warehouse_id, 0)
            limit = self.warehouse_slots - (0 if tier == "EXPRESS" else self.express_slots)
            if active >= limit:
                return Decision(False, 429, "SHED_CAPACITY", "WAREHOUSE_SLOTS", self.slot_retry_ms)
            self._milli -= 1000
            self._active[warehouse_id] = active + 1
            return Decision(True)

    def release(self, warehouse_id: str) -> None:
        """Signal that an admitted request finished processing."""
        with self._lock:
            active = self._active.get(warehouse_id, 0)
            if active > 0:
                self._active[warehouse_id] = active - 1

    def active(self, warehouse_id: str) -> int:
        with self._lock:
            return self._active.get(warehouse_id, 0)


@dataclass
class CapacityReport:
    """One view over the cost of every subsystem, judged against the configured budgets."""

    offered: int
    completed: int
    admission: dict[str, dict[str, int]]
    express_sla_pct: float
    waves: int
    sql: dict[str, int]
    matcher: dict[str, int]
    allocator: dict[str, int]
    cache: dict[str, int]
    importer: dict[str, int]
    budgets: dict[str, Any]
    shed: list[dict] = field(default_factory=list)

    @property
    def violations(self) -> list[str]:
        return find_violations(self)

    def to_dict(self) -> dict:
        violations = self.violations
        return {**self.__dict__, "violations": violations, "within_budget": not violations}


def budgets_of(config: EngineConfig) -> dict[str, Any]:
    return {
        "max_selects_per_unit": config.max_selects_per_unit,
        "max_commits_per_unit": config.max_commits_per_unit,
        "max_comparisons_per_parcel": config.max_comparisons_per_parcel,
        "max_cache_bytes": config.cache_max_bytes,
        "min_express_sla_pct": config.min_express_sla_pct,
    }


def find_violations(report: CapacityReport) -> list[str]:
    """Names of breached budgets, in a fixed order."""
    budgets = report.budgets
    units = max(1, report.waves + report.importer["chunks"])
    checks = (
        (
            "SQL_BUDGET",
            report.sql["selects"]
            > budgets["max_selects_per_unit"] * units + SELECTS_PER_LANE_LOAD * report.cache["loads"],
        ),
        ("WRITE_AMPLIFICATION", report.sql["commits"] > budgets["max_commits_per_unit"] * units),
        (
            "MATCHER_BUDGET",
            report.matcher["comparisons"] > budgets["max_comparisons_per_parcel"] * report.matcher["parcels"],
        ),
        ("LOCK_ERRORS", report.allocator["lock_errors"] > 0),
        ("BAY_OVERSUBSCRIPTION", report.allocator["oversubscribed_bays"] > 0),
        ("CACHE_BYTES", report.cache["peak_bytes"] > budgets["max_cache_bytes"]),
        ("EXPRESS_SLA", report.express_sla_pct < budgets["min_express_sla_pct"]),
    )
    return [name for name, breached in checks if breached]
FLEETSCALE_EOF

# M6: coupled pipeline
cat > "${PKG}/engine.py" <<'FLEETSCALE_EOF'
"""Dispatch engine tying import, matching, docks, routing and admission together."""

from __future__ import annotations

import hashlib
import heapq
import json
import threading
import time
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from .allocator import BayAllocator, oversubscribed_bays
from .cache import RouteCache
from .capacity import AdmissionController, CapacityReport, budgets_of
from .config import EngineConfig
from .db import QueryProfiler, connect, migrate
from .importer import ImportReport, ManifestImporter
from .matcher import SpatioTemporalMatcher
from .models import TIER_RANK, TIERS, NotFoundError, Parcel, ValidationError
from .repository import FleetRepository
from .routes import RouteMatrix, expand_legs, pick_tariff, transit_minutes


def result_digest(assigned: list[dict], unassigned: list[int], deferred: list[int]) -> str:
    body = json.dumps([assigned, unassigned, deferred], sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(body.encode()).hexdigest()


class DispatchEngine:
    """Single-dispatcher facade; ``quote`` may be called from many threads."""

    def __init__(
        self,
        db_path: str | Path,
        config: EngineConfig | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.config = config or EngineConfig()
        cfg = self.config
        self.conn = connect(db_path, cfg.busy_timeout_ms)
        migrate(self.conn)
        self.profiler = QueryProfiler(self.conn)
        self._db_lock = threading.RLock()
        self.repository = FleetRepository(self.conn)
        self.matcher = SpatioTemporalMatcher(cfg.max_radius)
        self.allocator = BayAllocator(
            db_path, busy_timeout_ms=cfg.busy_timeout_ms, max_retries=cfg.max_retries
        )
        self.cache = RouteCache(
            self._load_lane, cfg.cache_max_entries, cfg.cache_max_bytes, cfg.cache_ttl_s, clock
        )
        self.importer = ManifestImporter(self.conn, cfg.chunk_size)
        self._wave_docks: dict[str, list[str]] = {}
        self._waves = 0
        self._pairs = {"comparisons": 0, "parcels": 0}
        self._imports = dict.fromkeys(
            ("rows", "inserted", "updated", "duplicates", "conflicts", "chunks", "commits", "failed_chunks"), 0
        )
        self._tiers = {
            t: {"offered": 0, "admitted": 0, "shed": 0, "completed": 0, "within_sla": 0} for t in TIERS
        }
        self._shed: list[dict] = []

    def close(self) -> None:
        self.allocator.close()
        self.conn.close()

    # -- routing and pricing -------------------------------------------------
    def _load_lane(self, key: tuple[str, str, str]) -> RouteMatrix:
        origin_id, dest_id, tier = key
        with self._db_lock:
            origin = self.repository.get_warehouse(origin_id)
            dest = self.repository.get_warehouse(dest_id)
            if origin is None or dest is None:
                raise NotFoundError(f"unknown lane {origin_id}->{dest_id}")
            tariffs = tuple(self.repository.lane_tariffs(origin["region"], dest["region"], tier))
        return RouteMatrix(
            origin_id=origin_id,
            dest_id=dest_id,
            tier=tier,
            origin_region=origin["region"],
            dest_region=dest["region"],
            transit_minutes=transit_minutes(origin["x"], origin["y"], dest["x"], dest["y"], tier),
            legs=expand_legs(origin_id, dest_id, tier),
            tariffs=tariffs,
        )

    def quote(self, origin_id: str, dest_id: str, tier: str, weight: int, at: int) -> dict:
        """Transit time and price of a lane at minute ``at``."""
        if tier not in TIERS:
            raise ValidationError("unknown tier")
        lane = self.cache.get((origin_id, dest_id, tier))
        tariff = pick_tariff(lane.tariffs, tier, at)
        return {
            "origin": origin_id,
            "dest": dest_id,
            "tier": tier,
            "transit_minutes": lane.transit_minutes,
            "tariff_id": tariff[2] if tariff else None,
            "cents": tariff[3] + tariff[4] * weight if tariff else None,
        }

    def publish_tariff(
        self, origin_region: str, dest_region: str, tier: str,
        effective_from: int, base_cents: int, per_unit_cents: int,
    ) -> int:
        """Store a new tariff version and return its id."""
        if tier not in TIERS:
            raise ValidationError("unknown tier")
        with self._db_lock:
            cur = self.conn.execute(
                "INSERT INTO tariffs (origin_region, dest_region, tier, effective_from, base_cents, per_unit_cents)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (origin_region, dest_region, tier, effective_from, base_cents, per_unit_cents),
            )
            tariff_id = int(cur.lastrowid)
        # A STANDARD version is also the fallback of the faster tiers on the same lane.
        self.cache.invalidate_where(
            lambda key, lane: (lane.origin_region, lane.dest_region) == (origin_region, dest_region)
            and tier in (lane.tier, "STANDARD")
        )
        return tariff_id

    # -- import ----------------------------------------------------------------
    def import_manifest(self, manifest_id: str, rows: Iterable[Mapping[str, Any]]) -> ImportReport:
        report = self.importer.import_rows(manifest_id, rows)
        for name in self._imports:
            value = getattr(report, name)
            self._imports[name] += len(value) if name == "failed_chunks" else value
        return report

    # -- dispatch ----------------------------------------------------------------
    def run_dispatch(
        self,
        wave_id: str,
        warehouse_ids: Iterable[str] | None = None,
        limit: int = 500,
        now: int = 0,
    ) -> dict:
        """Plan and persist one dispatch wave."""
        ids = None if warehouse_ids is None else sorted(set(warehouse_ids))
        batch = self.repository.fetch_dispatch_batch(ids, limit)
        fleet = self.repository.fetch_available_vehicles(ids, now)
        rows = {r["id"]: r for r in batch}
        match = self.matcher.match(
            [
                Parcel(r["id"], r["warehouse_id"], r["tier"], r["weight"], r["x"], r["y"], r["ready_at"], r["due_at"])
                for r in batch
            ],
            fleet,
        )
        self._waves += 1
        self._pairs["comparisons"] += match.comparisons
        self._pairs["parcels"] += len(batch)

        per_dock: dict[str, int] = {}
        for a in match.assignments:
            wid = rows[a.parcel_id]["warehouse_id"]
            per_dock[wid] = per_dock.get(wid, 0) + 1
        blocked: set[str] = set()
        for wid in sorted(per_dock):
            bays = -(-per_dock[wid] // self.config.parcels_per_bay)
            ref = f"{wave_id}:{wid}"
            if self.allocator.reserve(wid, ref, bays)["status"] == "FULL":
                blocked.add(wid)
            else:
                self._wave_docks.setdefault(wave_id, []).append(ref)

        assigned: list[dict] = []
        deferred: list[int] = []
        for a in match.assignments:
            row = rows[a.parcel_id]
            if row["warehouse_id"] in blocked:
                deferred.append(a.parcel_id)
                continue
            eta = None
            if row["dest_region"] is not None:
                lane = self.cache.get((row["warehouse_id"], row["dest_warehouse_id"], row["tier"]))
                eta = a.pickup_at + lane.transit_minutes
            assigned.append(
                {
                    "parcel_id": a.parcel_id,
                    "vehicle_id": a.vehicle_id,
                    "pickup_at": a.pickup_at,
                    "eta": eta,
                    "cost": a.cost,
                    "tariff_cents": row["tariff_cents"],
                    "alternates": list(a.alternates),
                }
            )
        self._persist(wave_id, assigned)
        return {
            "wave_id": wave_id,
            "assigned": assigned,
            "unassigned": match.unassigned,
            "deferred": deferred,
            "comparisons": match.comparisons,
            "digest": result_digest(assigned, match.unassigned, deferred),
        }

    def _persist(self, wave_id: str, assigned: list[dict]) -> None:
        if not assigned:
            return
        with self._db_lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                self.conn.executemany(
                    "INSERT INTO assignments (parcel_id, wave_id, vehicle_id, pickup_at, eta, cost, tariff_cents)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?)",
                    [
                        (a["parcel_id"], wave_id, a["vehicle_id"], a["pickup_at"], a["eta"], a["cost"],
                         a["tariff_cents"])
                        for a in assigned
                    ],
                )
                self.conn.executemany(
                    "UPDATE parcels SET status = 'ASSIGNED' WHERE id = ?", [(a["parcel_id"],) for a in assigned]
                )
                self.conn.execute("COMMIT")
            except BaseException:
                if self.conn.in_transaction:
                    self.conn.execute("ROLLBACK")
                raise

    def complete_wave(self, wave_id: str) -> int:
        """Free every dock held by a wave; returns the number of released reservations."""
        return sum(1 for ref in self._wave_docks.pop(wave_id, []) if self.allocator.release(ref))

    # -- capacity view -------------------------------------------------------------
    def capacity_report(self) -> CapacityReport:
        """Cumulative cost of everything this engine has done, against its budgets."""
        with self._db_lock:
            sql = self.profiler.snapshot()
            oversubscribed = oversubscribed_bays(self.conn)
        express = self._tiers["EXPRESS"]
        return CapacityReport(
            offered=sum(c["offered"] for c in self._tiers.values()),
            completed=sum(c["completed"] for c in self._tiers.values()),
            admission={tier: dict(c) for tier, c in self._tiers.items()},
            express_sla_pct=(
                round(100.0 * express["within_sla"] / express["offered"], 2) if express["offered"] else 100.0
            ),
            waves=self._waves,
            sql=sql,
            matcher=dict(self._pairs),
            allocator={**self.allocator.metrics(), "oversubscribed_bays": oversubscribed},
            cache=self.cache.stats(),
            importer=dict(self._imports),
            budgets=budgets_of(self.config),
            shed=list(self._shed),
        )

    # -- peak pipeline -------------------------------------------------------------
    def run_peak(self, arrivals: Iterable[Mapping[str, Any]], manifest_id: str = "PEAK") -> CapacityReport:
        """Replay an arrival trace in virtual time behind priority admission control."""
        cfg = self.config
        trace = sorted(enumerate(arrivals), key=lambda p: (p[1]["at_ms"], p[0]))
        admission = AdmissionController(
            cfg.rate_per_s, cfg.burst, cfg.warehouse_slots, cfg.express_slots, cfg.tick_ms
        )
        queue: list[tuple[int, int, int, dict]] = []
        cursor = 0
        tick = 0
        while cursor < len(trace) or queue:
            tick_end = (tick + 1) * cfg.tick_ms
            while cursor < len(trace) and trace[cursor][1]["at_ms"] < tick_end:
                self._offer(admission, queue, cursor, trace[cursor][1])
                cursor += 1
            work = [heapq.heappop(queue)[3] for _ in range(min(cfg.service_per_tick, len(queue)))]
            if work:
                self.import_manifest(manifest_id, work)
                wave_id = f"{manifest_id}-T{tick}"
                self.run_dispatch(wave_id, {item["warehouse_id"] for item in work}, cfg.service_per_tick)
                self.complete_wave(wave_id)
                for item in work:
                    admission.release(item["warehouse_id"])
                    stats = self._tiers[item["tier"]]
                    stats["completed"] += 1
                    if tick_end - item["at_ms"] <= cfg.express_sla_ms:
                        stats["within_sla"] += 1
            tick += 1
        return self.capacity_report()

    def _offer(
        self, admission: AdmissionController, queue: list, seq: int, item: Mapping[str, Any]
    ) -> None:
        tier, warehouse_id, at_ms = item["tier"], item["warehouse_id"], item["at_ms"]
        stats = self._tiers[tier]
        stats["offered"] += 1
        decision = admission.admit(tier, warehouse_id, at_ms)
        if decision.admitted:
            stats["admitted"] += 1
            heapq.heappush(queue, (TIER_RANK[tier], at_ms, seq, dict(item)))
            return
        stats["shed"] += 1
        self._shed.append(
            {
                "parcel_code": item["parcel_code"],
                "tier": tier,
                "warehouse_id": warehouse_id,
                "at_ms": at_ms,
                "status": decision.status,
                "code": decision.code,
                "reason": decision.reason,
                "retry_after_ms": decision.retry_after_ms,
            }
        )
FLEETSCALE_EOF

# M6: CLI
cat > "${PKG}/cli.py" <<'FLEETSCALE_EOF'
"""JSON command line interface."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import replace

from .config import EngineConfig
from .db import connect, init_db, migrate
from .engine import DispatchEngine
from .models import FleetScaleError


def _read_jsonl(path: str):
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                yield json.loads(line)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="fleetscale")
    sub = parser.add_subparsers(dest="cmd", required=True)

    def command(name: str) -> argparse.ArgumentParser:
        p = sub.add_parser(name)
        p.add_argument("--db", required=True)
        return p

    command("init")
    command("migrate")
    p = command("summary")
    p.add_argument("--warehouse", action="append")
    p = command("import")
    p.add_argument("--manifest-id", required=True)
    p.add_argument("--file", required=True, help="JSON-lines manifest")
    p.add_argument("--chunk-size", type=int, default=EngineConfig.chunk_size)
    p = command("dispatch")
    p.add_argument("--wave-id", required=True)
    p.add_argument("--warehouse", action="append")
    p.add_argument("--limit", type=int, default=500)
    p.add_argument("--now", type=int, default=0)
    p = command("reserve")
    p.add_argument("--warehouse", required=True)
    p.add_argument("--ref", required=True)
    p.add_argument("--bays", type=int, default=1)
    p = command("quote")
    p.add_argument("--origin", required=True)
    p.add_argument("--dest", required=True)
    p.add_argument("--tier", required=True)
    p.add_argument("--weight", type=int, required=True)
    p.add_argument("--at", type=int, default=0)
    p = command("simulate-peak")
    p.add_argument("--arrivals", required=True, help="JSON-lines arrival trace")
    p.add_argument("--manifest-id", default="PEAK")
    p.add_argument("--rate-per-s", type=int, default=EngineConfig.rate_per_s)
    p.add_argument("--burst", type=int, default=EngineConfig.burst)
    p.add_argument("--service-per-tick", type=int, default=EngineConfig.service_per_tick)
    p.add_argument("--warehouse-slots", type=int, default=EngineConfig.warehouse_slots)
    p.add_argument("--express-slots", type=int, default=EngineConfig.express_slots)
    return parser


def _run(args: argparse.Namespace) -> tuple[dict, int]:
    if args.cmd == "init":
        init_db(args.db).close()
        return {"db": args.db, "initialized": True}, 0

    if args.cmd == "migrate":
        conn = connect(args.db)
        try:
            return migrate(conn), 0
        finally:
            conn.close()

    cfg = EngineConfig()
    if args.cmd == "import":
        cfg = replace(cfg, chunk_size=args.chunk_size)
    elif args.cmd == "simulate-peak":
        cfg = replace(
            cfg,
            rate_per_s=args.rate_per_s,
            burst=args.burst,
            service_per_tick=args.service_per_tick,
            warehouse_slots=args.warehouse_slots,
            express_slots=args.express_slots,
        )
    engine = DispatchEngine(args.db, cfg)
    try:
        if args.cmd == "summary":
            return engine.repository.warehouse_load_summary(args.warehouse), 0
        if args.cmd == "import":
            return engine.import_manifest(args.manifest_id, _read_jsonl(args.file)).to_dict(), 0
        if args.cmd == "dispatch":
            return engine.run_dispatch(args.wave_id, args.warehouse, args.limit, args.now), 0
        if args.cmd == "reserve":
            return engine.allocator.reserve(args.warehouse, args.ref, args.bays), 0
        if args.cmd == "quote":
            return engine.quote(args.origin, args.dest, args.tier, args.weight, args.at), 0
        report = engine.run_peak(_read_jsonl(args.arrivals), args.manifest_id).to_dict()
        return report, 0 if report["within_budget"] else 3
    finally:
        engine.close()


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        payload, code = _run(args)
    except FleetScaleError as exc:
        print(json.dumps({"error": type(exc).__name__, "message": str(exc)}, sort_keys=True))
        return 2
    print(json.dumps(payload, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
FLEETSCALE_EOF

# Upgrade the shipped database in place (safe to repeat).
if [ -f "${APP_DIR}/data/fleetscale.db" ]; then
  PYTHONPATH="${APP_DIR}" python3 -m fleetscale.cli migrate --db "${APP_DIR}/data/fleetscale.db"
fi
echo "FleetScale optimisation applied."
