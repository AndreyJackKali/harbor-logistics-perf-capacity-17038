# Milestone Breakdown & Cross-Module Dependency Graph

```text
                  +----------------------------------------------+
                  | M1: set-based reads, indexes, WAL migration  |
                  |     (db.py, repository.py)                   |
                  +---+-----------+-----------+-----------+------+
                      |           |           |           |
                      v           v           v           |
                 +---------+ +---------+ +---------+      |
                 | M2      | | M3      | | M4      |      |
                 | matcher | | alloc.  | | cache   |      |
                 +----+----+ +--+---+--+ +----+----+      |
                      |         |   |         |           |
                      |         |   +----+    |           |
                      |         |        v    |           v
                      |         |     +--+----+-----------+--+
                      |         |     | M5: chunked import   |
                      |         |     |     (importer.py)    |
                      |         |     +----------+-----------+
                      v         v                v
                 +----+---------+----------------+-----------+
                 | M6: admission control, peak pipeline,     |
                 |     CapacityReport (capacity/engine/cli)  |
                 +-------------------------------------------+
```

(M4 feeds M6 directly; it does not depend on M5. The machine-readable edges are in `milestones.json`.)

## Where the coupling is real

1. **M1 -> M2 -> M3 -> M6.** Batch order and parcel `id` order decide matching ties. The matching result decides how many docks each hub needs, and a hub without free docks turns its matches into `deferred` parcels. One wrong tie changes the wave digest.
2. **M3 <-> M5.** Both write `warehouses`. An importer that keeps its transaction open while reading the source starves dock reservations, and an absolute counter write on either side loses the other's update.
3. **M4 <-> M1.** Publishing a tariff must drop exactly the affected lanes, including faster tiers that fall back to `STANDARD`. Every cold lane costs three SELECTs, which the M6 SQL budget accounts for.
4. **M6 -> all.** Admission control bounds what reaches M1-M5, and `CapacityReport` judges each of them against one set of budgets.

## Checkpoints

```bash
python3 milestones/run_checkpoints.py --app-dir /app --output /tmp/checkpoints.json
```

Each `checkpoints/check_m*.py` also runs standalone with the application on `PYTHONPATH`. It prints one JSON line and exits 0 on success.
