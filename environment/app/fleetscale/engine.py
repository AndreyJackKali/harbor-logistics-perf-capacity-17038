"""Dispatch engine tying import, matching, docks, routing and admission together."""

from __future__ import annotations

import hashlib
import json
import threading
import time
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from .allocator import BayAllocator
from .cache import RouteCache
from .capacity import AdmissionController
from .config import EngineConfig
from .db import QueryProfiler, connect
from .importer import ImportReport, ManifestImporter
from .matcher import SpatioTemporalMatcher
from .models import TIERS, NotFoundError, Parcel, ValidationError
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
        self.conn = connect(db_path)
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
            return int(cur.lastrowid)

    # -- import ----------------------------------------------------------------
    def import_manifest(self, manifest_id: str, rows: Iterable[Mapping[str, Any]]) -> ImportReport:
        return self.importer.import_rows(manifest_id, rows)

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
        for a in assigned:
            self.conn.execute(
                "INSERT INTO assignments (parcel_id, wave_id, vehicle_id, pickup_at, eta, cost, tariff_cents)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                (a["parcel_id"], wave_id, a["vehicle_id"], a["pickup_at"], a["eta"], a["cost"], a["tariff_cents"]),
            )
            self.conn.execute("UPDATE parcels SET status = 'ASSIGNED' WHERE id = ?", (a["parcel_id"],))

    def complete_wave(self, wave_id: str) -> int:
        """Free every dock held by a wave; returns the number of released reservations."""
        return sum(1 for ref in self._wave_docks.pop(wave_id, []) if self.allocator.release(ref))

    # -- peak pipeline -------------------------------------------------------------
    def run_peak(self, arrivals: Iterable[Mapping[str, Any]], manifest_id: str = "PEAK") -> dict:
        """Replay an arrival trace in virtual time and summarise the outcome."""
        cfg = self.config
        trace = sorted(enumerate(arrivals), key=lambda p: (p[1]["at_ms"], p[0]))
        admission = AdmissionController(
            cfg.rate_per_s, cfg.burst, cfg.warehouse_slots, cfg.express_slots, cfg.tick_ms
        )
        counters = {t: {"offered": 0, "admitted": 0, "shed": 0, "completed": 0, "within_sla": 0} for t in TIERS}
        queue: list[tuple[int, dict]] = []
        cursor = 0
        tick = 0
        while cursor < len(trace) or queue:
            tick_end = (tick + 1) * cfg.tick_ms
            while cursor < len(trace) and trace[cursor][1]["at_ms"] < tick_end:
                item = dict(trace[cursor][1])
                cursor += 1
                stats = counters[item["tier"]]
                stats["offered"] += 1
                if admission.admit(item["tier"], item["warehouse_id"], item["at_ms"]).admitted:
                    stats["admitted"] += 1
                    queue.append((item["at_ms"], item))
                else:
                    stats["shed"] += 1
            work, queue = queue[: cfg.service_per_tick], queue[cfg.service_per_tick :]
            if work:
                self.import_manifest(manifest_id, [w[1] for w in work])
                wave_id = f"{manifest_id}-T{tick}"
                self.run_dispatch(wave_id, {w[1]["warehouse_id"] for w in work}, cfg.service_per_tick)
                self.complete_wave(wave_id)
                for at_ms, item in work:
                    admission.release(item["warehouse_id"])
                    stats = counters[item["tier"]]
                    stats["completed"] += 1
                    if tick_end - at_ms <= cfg.express_sla_ms:
                        stats["within_sla"] += 1
            tick += 1
        express = counters["EXPRESS"]
        return {
            "offered": sum(c["offered"] for c in counters.values()),
            "completed": sum(c["completed"] for c in counters.values()),
            "admission": counters,
            "express_sla_pct": (
                round(100.0 * express["within_sla"] / express["offered"], 2) if express["offered"] else 100.0
            ),
        }
