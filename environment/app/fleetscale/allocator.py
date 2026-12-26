"""Dock-bay reservations for sorting hubs."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from pathlib import Path
from typing import Callable

from .db import connect
from .models import NotFoundError, ValidationError

PlanFn = Callable[[str, str], dict]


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


class BayAllocator:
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

    def _bump(self, name: str) -> None:
        with self._metrics_lock:
            self._metrics[name] += 1

    def metrics(self) -> dict[str, int]:
        with self._metrics_lock:
            return dict(self._metrics)

    def reserve(self, warehouse_id: str, ref: str, bays: int = 1) -> dict:
        """Reserve ``bays`` docks under the unique reference ``ref``."""
        if bays < 1:
            raise ValidationError("bays must be >= 1")
        conn = connect(self.db_path)
        try:
            wh = conn.execute("SELECT * FROM warehouses WHERE id = ?", (warehouse_id,)).fetchone()
            if wh is None:
                raise NotFoundError(f"unknown warehouse {warehouse_id}")
            if wh["reserved_bays"] + bays > wh["dock_bays"]:
                self._bump("rejected_full")
                return {"status": "FULL", "warehouse_id": warehouse_id, "ref": ref, "bays": bays, "plan": None}
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE warehouses SET reserved_bays = ? WHERE id = ?",
                (wh["reserved_bays"] + bays, warehouse_id),
            )
            plan = self.plan_fn(warehouse_id, ref)
            conn.execute(
                "INSERT INTO bay_reservations (ref, warehouse_id, bays, plan_json) VALUES (?, ?, ?, ?)",
                (ref, warehouse_id, bays, json.dumps(plan, sort_keys=True)),
            )
            conn.execute("COMMIT")
            self._bump("reserved")
            return {"status": "RESERVED", "warehouse_id": warehouse_id, "ref": ref, "bays": bays, "plan": plan}
        except sqlite3.OperationalError:
            self._bump("lock_errors")
            raise
        finally:
            conn.close()

    def release(self, ref: str) -> bool:
        """Release an ACTIVE reservation; returns False when there is nothing to release."""
        conn = connect(self.db_path)
        try:
            row = conn.execute("SELECT * FROM bay_reservations WHERE ref = ?", (ref,)).fetchone()
            if row is None or row["status"] != "ACTIVE":
                return False
            used = conn.execute(
                "SELECT reserved_bays FROM warehouses WHERE id = ?", (row["warehouse_id"],)
            ).fetchone()["reserved_bays"]
            conn.execute(
                "UPDATE warehouses SET reserved_bays = ? WHERE id = ?", (used - row["bays"], row["warehouse_id"])
            )
            conn.execute("UPDATE bay_reservations SET status = 'RELEASED' WHERE ref = ?", (ref,))
            return True
        finally:
            conn.close()

    def close(self) -> None:
        """Release any resources held by the allocator."""
