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


def connect(db_path: str | Path) -> sqlite3.Connection:
    """Open a connection in explicit-transaction (autocommit) mode."""
    conn = sqlite3.connect(str(db_path), timeout=0, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db(db_path: str | Path) -> sqlite3.Connection:
    """Create the schema if needed and return an open connection."""
    conn = connect(db_path)
    conn.executescript(SCHEMA)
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
