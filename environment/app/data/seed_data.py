"""Deterministic synthetic data generator (no real-world data of any kind).

Usage: python seed_data.py <db_path> [--parcels N] [--vehicles N] [--seed S]
"""

from __future__ import annotations

import argparse
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fleetscale.db import init_db  # noqa: E402

REGIONS = ("NORTH", "EAST", "SOUTH", "WEST", "CENTRAL", "COAST")
MAP_SIZE = 2400
HOT_HUBS = 3
WAREHOUSES = 24


def build(db_path: str, parcels: int = 3000, vehicles: int = 900, seed: int = 8025) -> None:
    target = Path(db_path)
    if target.exists():
        target.unlink()
    rng = random.Random(seed)
    conn = init_db(target)
    try:
        conn.execute("BEGIN")
        hubs = []
        for i in range(WAREHOUSES):
            hot = i < HOT_HUBS
            hub = (
                f"WH-{i:03d}", f"Synthetic Hub {i:03d}", REGIONS[i % len(REGIONS)],
                rng.randrange(100, MAP_SIZE - 100), rng.randrange(100, MAP_SIZE - 100),
                int(hot), 40 if hot else 16,
            )
            hubs.append(hub)
        conn.executemany(
            "INSERT INTO warehouses (id, name, region, x, y, is_hot, dock_bays) VALUES (?, ?, ?, ?, ?, ?, ?)", hubs
        )

        def pick_hub():
            return hubs[rng.randrange(HOT_HUBS)] if rng.random() < 0.4 else rng.choice(hubs)

        fleet = []
        for i in range(vehicles):
            hub = pick_hub()
            start = rng.randrange(0, 1140, 30)
            fleet.append(
                (
                    f"VH-{i:05d}", hub[0], hub[3] + rng.randint(-150, 150), hub[4] + rng.randint(-150, 150),
                    rng.choice((600, 900, 1500)), rng.randint(3, 8), rng.randint(5, 12), start,
                    start + rng.choice((120, 180, 240)), "AVAILABLE" if rng.random() < 0.92 else "MAINTENANCE",
                )
            )
        conn.executemany("INSERT INTO vehicles VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", fleet)

        tariffs = []
        for origin in REGIONS:
            for dest in REGIONS:
                for tier, base in (("EXPRESS", 1800), ("PRIORITY", 1200), ("STANDARD", 700)):
                    if tier != "STANDARD" and rng.random() < 0.15:
                        continue
                    for start in (0, 360, 840):
                        tariffs.append((origin, dest, tier, start, base + rng.randint(0, 400), rng.randint(2, 9)))
        conn.executemany(
            "INSERT INTO tariffs (origin_region, dest_region, tier, effective_from, base_cents, per_unit_cents)"
            " VALUES (?, ?, ?, ?, ?, ?)",
            tariffs,
        )

        rows = []
        for i in range(parcels):
            hub = pick_hub()
            ready = rng.randrange(0, 1200)
            tier = rng.choices(("EXPRESS", "PRIORITY", "STANDARD"), (2, 3, 5))[0]
            due = ready + {"EXPRESS": 90, "PRIORITY": 180, "STANDARD": 300}[tier] + rng.randrange(0, 60)
            rows.append(
                (
                    f"SEED-{i // 500:03d}", f"PX-{i:06d}", hub[0], rng.choice(hubs)[0], tier, rng.randint(5, 220),
                    hub[3] + rng.randint(-150, 150), hub[4] + rng.randint(-150, 150), ready, due,
                )
            )
        conn.executemany(
            "INSERT INTO parcels (manifest_id, parcel_code, warehouse_id, dest_warehouse_id, tier, weight, x, y,"
            " ready_at, due_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            rows,
        )
        conn.execute(
            "UPDATE warehouses SET"
            " inbound_count = (SELECT COUNT(*) FROM parcels p WHERE p.warehouse_id = warehouses.id),"
            " inbound_weight = (SELECT COALESCE(SUM(weight), 0) FROM parcels p WHERE p.warehouse_id = warehouses.id)"
        )
        conn.execute("COMMIT")
    finally:
        conn.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("db_path")
    ap.add_argument("--parcels", type=int, default=3000)
    ap.add_argument("--vehicles", type=int, default=900)
    ap.add_argument("--seed", type=int, default=8025)
    ns = ap.parse_args()
    build(ns.db_path, ns.parcels, ns.vehicles, ns.seed)
    print(f"seeded {ns.db_path}: parcels={ns.parcels} vehicles={ns.vehicles} seed={ns.seed}")
