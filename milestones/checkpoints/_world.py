"""Small synthetic world shared by the milestone checkpoints."""

from __future__ import annotations

import json
import tempfile
from contextlib import contextmanager
from pathlib import Path

from fleetscale.db import init_db


def record(code, wid="W0", dest="W1", tier="STANDARD", weight=10, ready=10, due=300):
    return dict(parcel_code=code, warehouse_id=wid, dest_warehouse_id=dest, tier=tier, weight=weight,
                x=100, y=100, ready_at=ready, due_at=due)


@contextmanager
def world(bays=10):
    with tempfile.TemporaryDirectory() as td:
        path = Path(td) / "w.db"
        conn = init_db(path)
        conn.execute("BEGIN")
        conn.executemany(
            "INSERT INTO warehouses (id, name, region, x, y, dock_bays) VALUES (?, ?, ?, ?, ?, ?)",
            [(f"W{i}", f"Hub {i}", ("NORTH", "SOUTH")[i % 2], 100 + 600 * i, 100, bays) for i in range(4)],
        )
        conn.executemany(
            "INSERT INTO vehicles VALUES (?, ?, ?, 100, 500, 8, 10, 0, 900, 'AVAILABLE')",
            [(f"V{i:02d}", f"W{i % 4}", 100 + 600 * (i % 4) + i) for i in range(40)],
        )
        conn.executemany(
            "INSERT INTO tariffs (origin_region, dest_region, tier, effective_from, base_cents, per_unit_cents)"
            " VALUES (?, ?, 'STANDARD', 0, 500, 2)",
            [(a, b) for a in ("NORTH", "SOUTH") for b in ("NORTH", "SOUTH")],
        )
        conn.execute("COMMIT")
        try:
            yield path, conn
        finally:
            conn.close()


def passed(milestone, **facts):
    print(json.dumps({"milestone": milestone, "passed": True, **facts}, sort_keys=True))
