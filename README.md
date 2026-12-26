# FleetScale: Logistics Sorting & Route Matching — Performance & Capacity Engineering (Harbor v1.0)

> **Task ID**: `fleetscale-logistics-perf-capacity-08025` (ClawHunt `#17038`)  
> **Domain**: Logistics Dispatch (`物流调度`)  
> **Task Type**: Performance & Capacity Engineering (`性能与容量工程` / Ultra Long Horizon)  
> **Difficulty**: Expert (`专家`)  
> **Format**: Harbor v1.0 (`task.toml`, `instruction.md`, `environment/`, `solution/`, `tests/`)  
> **License**: `Apache-2.0` (with explicit AI model training, evaluation, and derivative modification grant — see [PROVENANCE_AND_LICENSE.md](PROVENANCE_AND_LICENSE.md))

---

## 1. Overview & Coupled Bottleneck Architecture (`M1`–`M6`)

`FleetScale` is a self-contained Python 3.12 + SQLite multi-module logistics hub sorting, dock-bay allocation, and vehicle route-matching system (`environment/app/fleetscale/`). On small inputs (`21/21` baseline correctness tests in `environment/app/tests_legacy/`), the baseline passes cleanly, **but under realistic dispatch wave load it collapses across 6 tightly coupled performance & capacity bottlenecks**:

| Milestone | Scope & Modules | Performance / Capacity Bottleneck -> Engineered Invariant |
|---|---|---|
| **M1** | Set-Based Reads, Composite Indexes & In-Place WAL Migration (`db.py`, `repository.py`) | Eliminates N+1 per-parcel SQL storm (`2,969` queries -> `<= 3` set-based SQL statements per batch) + idempotent v1->v2 SQLite WAL migration with 5 covering indexes (`ix_parcels_status_wh_due`, `ix_vehicles_wh_status`, `ix_vehicles_status_end`, `ix_bays_wh_status`, `ix_tariffs_lane`) |
| **M2** | Spatio-Temporal Index for Greedy Route Matching (`matcher.py`) | Replaces `O(P * V)` nested Haversine/grid scan (`360,000` pair comparisons -> `~1,518` indexed candidate checks) while preserving 100% exact tie-break equivalence `(score, distance, vehicle_id)` |
| **M3** | Atomic Dock-Bay Allocation Under Hot-Hub Contention (`allocator.py`) | Moves slow dock planning outside write transactions, enforces atomic conditional SQLite bay reservation with zero oversubscription, bounded lock-wait retries, and idempotent `ref` handling under multi-thread contention |
| **M4** | Byte-Bounded LRU+TTL Single-Flight Cache & Coherent Lane Invalidation (`cache.py`) | Caps memory strictly by both `max_entries` and `max_bytes` (`peak=26.3 MB` unbounded OOM -> strict byte budget + oversize rejection), coalesces concurrent cold-miss stampedes (`single-flight`), and invalidates exact affected lanes upon tariff updates |
| **M5** | Streaming Chunked Idempotent Manifest Import (`importer.py`) | Replaces row-by-row autocommit write amplification (`2,100` commits -> `6` bounded chunk transactions) without materialising full manifests in RAM, allowing dock writers to interleave and isolating bad records to their chunk while maintaining exact hub weight rollups |
| **M6** | Priority Token-Bucket Admission Control, Unified Capacity Budget & CLI (`capacity.py`, `engine.py`, `cli.py`) | Protects `EXPRESS`/`PRIORITY` SLA (`100%` hit rate) during overload floods via reserved token floors & warehouse slots, sheds excess `STANDARD` traffic cheaply (`HTTP 429` structured shed before DB import), and emits deterministic `CapacityReport` & CLI outputs |

---

## 2. Verified Quality Gates (Measured Offline in `--network none` Docker)

| Acceptance Gate | Measured Result | Evidence |
|---|---|---|
| **NOP / Empty Submission (`reward = 0`)** | **FAIL (`reward = 0`)** — `46 failed, 21 passed in 14.19s` (`21/21` legacy pass, `46/46` M1–M6 perf/capacity tests fail) | `audit/docker_verification.json`, `audit/docker_verification.md` |
| **Oracle Reference Solution (`solution/solve.sh`)** | **PASS (`reward = 1`)** — `67 passed in 4.61s` (Run #1) & `67 passed in 4.74s` (Run #2 determinism) | `solution/solve.sh`, `audit/docker_verification.json` |
| **Semantic Mutation Testing (`24` Mutants, `M1`–`M6`)** | **`24/24 KILLED` (`100.0%` kill rate, `0` invalid)** | `audit/mutants.json`, `audit/mutation_report.json`, `audit/mutation_report.md` |
| **Milestone DAG & Checkpoints (`M1`–`M6`)** | **`6/6 PASSED`** (`0.053s–0.114s` per checkpoint, cycle-free DAG) | `milestones/milestones.json`, `milestones/dependency_graph.mmd`, `audit/checkpoints_oracle_output.json` |
| **Pre-Delivery Blind Model Trial & Anti-Cheat Audit** | Blind sandbox trial (`audit/model_trial_log.json`, `audit/model_trial_report.md`) + **`7/7 PASS` (`AC-01..AC-07`)** | `audit/anti_cheat_audit.json`, `audit/anti_cheat_audit.md` |
| **Provenance & AI Training/Eval License** | **`Apache-2.0`**, 100% original code & synthetic data, explicit AI training/eval/modification grant | `LICENSE`, `PROVENANCE_AND_LICENSE.md` |

---

## 3. Verbatim Offline Docker Reproduction (`--network none`)

### A. Build & Run Empty / NOP Baseline (`reward = 0`)
```bash
docker build -t fleetscale-harbor:v1 environment/
docker run --rm --network none -v "$(pwd)/tests:/tests:ro" -v /tmp/nop_logs:/logs/verifier fleetscale-harbor:v1 bash /tests/test.sh
cat /tmp/nop_logs/reward.txt
# 0
```
Measured NOP `pytest` summary (`reward = 0`):
```text
46 failed, 21 passed in 14.19s
```

### B. Run Oracle Reference Solution (`reward = 1`, Deterministic Across Consecutive Runs)
```bash
docker run --rm --network none \
  -v "$(pwd)/solution:/solution:ro" -v "$(pwd)/tests:/tests:ro" -v /tmp/oracle_logs:/logs/verifier \
  fleetscale-harbor:v1 bash -lc "bash /solution/solve.sh && bash /tests/test.sh"
cat /tmp/oracle_logs/reward.txt
# 1
```
Measured Oracle `pytest` output (`reward = 1`):
```text
{"indexes": ["ix_bays_wh_status", "ix_parcels_status_wh_due", "ix_tariffs_lane", "ix_vehicles_status_end", "ix_vehicles_wh_status"], "migrated": true, "schema_version": 2}
FleetScale optimisation applied.
...................................................................      [100%]
67 passed in 4.61s
```
