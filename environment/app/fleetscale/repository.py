"""Read model for dispatch planning."""

from __future__ import annotations

import sqlite3
from typing import Iterable

from .models import TIER_RANK, Vehicle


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
    def fetch_dispatch_batch(
        self, warehouse_ids: Iterable[str] | None = None, limit: int = 500
    ) -> list[dict]:
        """Pending parcels in dispatch order, enriched for planning and billing."""
        pending = [
            dict(r)
            for r in self.conn.execute("SELECT id, warehouse_id, tier, due_at FROM parcels WHERE status = 'PENDING'")
        ]
        if warehouse_ids is not None:
            wanted = set(warehouse_ids)
            pending = [p for p in pending if p["warehouse_id"] in wanted]
        pending.sort(key=lambda p: (TIER_RANK[p["tier"]], p["due_at"], p["id"]))

        batch: list[dict] = []
        for head in pending[: max(0, limit)]:
            row = dict(self.conn.execute("SELECT * FROM parcels WHERE id = ?", (head["id"],)).fetchone())
            origin = self.get_warehouse(row["warehouse_id"])
            dest = self.get_warehouse(row["dest_warehouse_id"])
            origin_region = origin["region"] if origin else None
            dest_region = dest["region"] if dest else None
            tariff = None
            if origin_region is not None and dest_region is not None:
                tariff = self.find_tariff(origin_region, dest_region, row["tier"], row["ready_at"])
            home = self.conn.execute(
                "SELECT COUNT(*) AS n FROM vehicles WHERE warehouse_id = ? AND status = 'AVAILABLE'",
                (row["warehouse_id"],),
            ).fetchone()["n"]
            batch.append(
                {
                    "id": row["id"],
                    "manifest_id": row["manifest_id"],
                    "parcel_code": row["parcel_code"],
                    "warehouse_id": row["warehouse_id"],
                    "warehouse_name": origin["name"] if origin else None,
                    "origin_region": origin_region,
                    "dest_warehouse_id": row["dest_warehouse_id"],
                    "dest_region": dest_region,
                    "tier": row["tier"],
                    "weight": row["weight"],
                    "x": row["x"],
                    "y": row["y"],
                    "ready_at": row["ready_at"],
                    "due_at": row["due_at"],
                    "home_vehicles": home,
                    "tariff_id": tariff["id"] if tariff else None,
                    "tariff_cents": (
                        tariff["base_cents"] + tariff["per_unit_cents"] * row["weight"] if tariff else None
                    ),
                }
            )
        return batch

    def fetch_available_vehicles(
        self, warehouse_ids: Iterable[str] | None = None, now: int = 0
    ) -> list[Vehicle]:
        """AVAILABLE vehicles whose shift has not ended at ``now``, ordered by id."""
        ids = self.list_warehouse_ids() if warehouse_ids is None else sorted(set(warehouse_ids))
        fleet: list[Vehicle] = []
        for wid in ids:
            heads = self.conn.execute(
                "SELECT id FROM vehicles WHERE warehouse_id = ? AND status = 'AVAILABLE'", (wid,)
            ).fetchall()
            for head in heads:
                r = self.conn.execute("SELECT * FROM vehicles WHERE id = ?", (head["id"],)).fetchone()
                if r["window_end"] >= now:
                    fleet.append(
                        Vehicle(
                            r["id"], r["warehouse_id"], r["x"], r["y"], r["capacity"],
                            r["max_stops"], r["speed"], r["window_start"], r["window_end"],
                        )
                    )
        fleet.sort(key=lambda v: v.id)
        return fleet

    def warehouse_load_summary(self, warehouse_ids: Iterable[str] | None = None) -> dict[str, dict]:
        """Backlog and spare capacity per known warehouse, keyed by id."""
        ids = self.list_warehouse_ids() if warehouse_ids is None else sorted(set(warehouse_ids))
        out: dict[str, dict] = {}
        for wid in ids:
            wh = self.get_warehouse(wid)
            if wh is None:
                continue
            load = self.conn.execute(
                "SELECT COUNT(*) AS n, COALESCE(SUM(weight), 0) AS w FROM parcels"
                " WHERE warehouse_id = ? AND status = 'PENDING'",
                (wid,),
            ).fetchone()
            cars = self.conn.execute(
                "SELECT COUNT(*) AS n FROM vehicles WHERE warehouse_id = ? AND status = 'AVAILABLE'", (wid,)
            ).fetchone()
            out[wid] = {
                "pending": load["n"],
                "pending_weight": load["w"],
                "vehicles": cars["n"],
                "free_bays": wh["dock_bays"] - wh["reserved_bays"],
            }
        return out
