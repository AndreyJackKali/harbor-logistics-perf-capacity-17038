# Provenance, Licensing & Compliance Attestation

- **Task ID / Repository:** `fleetscale-logistics-perf-capacity-08025` (`https://github.com/AndreyJackKali/harbor-logistics-perf-capacity-17038`)
- **ClawHunt Order:** `#17038` (`[客户代发] B4 性能与容量工程·物流调度·专家·#08025`)
- **Author:** `VeridianLabs`
- **Primary License:** **Apache License 2.0 (`Apache-2.0`)** — see root `LICENSE`.
- **Delivery Date (UTC):** `2026-12-26`

## 1. Source & Originality Provenance

All code, Harbor task instructions (`instruction.md`, `task.toml`), baseline application modules (`environment/app/fleetscale/`), deterministic synthetic workload & seed generators (`environment/app/data/seed_data.py`), reference solution (`solution/solve.sh`), grading tests (`tests/test.sh`, `tests/test_outputs.py`), milestone checkpoints (`milestones/`), and audit scripts (`audit/`) in this repository are **100% original work** authored specifically for this Harbor benchmark task.

This task is **NOT** derived by deleting code from an existing open-source repository and reconstructing a specification; its engineering difficulty comes strictly from genuine cross-module performance and capacity coupling across M1–M6 (SQLite WAL migration & set-based N+1 elimination, 2D spatio-temporal matching index, atomic dock-bay allocation under hot-hub contention, byte-bounded LRU+TTL single-flight cache with lane invalidation, streaming chunked idempotent manifest import, and priority token-bucket admission control with unified capacity budgeting).

| Path / Component | Origin | License | Notes |
|---|---|---|---|
| `environment/app/**` | Original author code | Apache-2.0 | Deterministic baseline logistics system + synthetic seed generator + 21 legacy tests |
| `instruction.md`, `task.toml` | Original author specification | Apache-2.0 | Harbor v1.0 format (`separate`, `no-network`) |
| `solution/solve.sh` | Original reference implementation | Apache-2.0 | Verified offline in Docker (`reward=1`, `67/67` tests pass) |
| `tests/test.sh`, `tests/test_outputs.py` | Original grading test suite | Apache-2.0 | Mutation-tested (`24/24 = 100.0%` kill rate) |
| `milestones/**`, `audit/**` | Original verification artifacts | Apache-2.0 | Checkpoints (`6/6 PASS`), DAG, mutation/trial/anti-cheat logs |

## 2. Third-Party Open-Source Dependencies

| Package / Base Image | Version | License | Usage |
|---|---|---|---|
| `python:3.12-slim` (Docker base) | Python 3.12 | PSF-2.0 / Debian DFSG | Offline deterministic execution runtime (`sqlite3` stdlib) |
| `pytest` | `8.3.4` (pinned) | MIT | Automated grading and regression runner |

No copyleft-incompatible, commercial, closed-source, or proprietary third-party code or assets are included.

## 3. Compliance & Privacy Self-Check

- [x] **Zero Real Production Data:** All hubs, vehicles, bays, tariffs, parcels, and traffic waves are generated deterministically from fixed PRNG seeds (`environment/app/data/seed_data.py`).
- [x] **Zero PII / PHI:** Zero real personal names, phone numbers, street addresses, emails, government IDs, or proprietary carrier records exist anywhere in the repository or Docker image.
- [x] **Zero Valid Credentials / Secrets:** Verified by `audit/anti_cheat_check.py` (`AC-03`: zero API keys, tokens, private keys, or external runtime URLs).
- [x] **Offline Reproducibility:** Zero external network calls at runtime or grading time (`network_mode = "no-network"`, verified via `docker run --network none`).

## 4. Explicit Rights Grant for AI Training & Evaluation

Under the **Apache License 2.0**, the author (`VeridianLabs`) explicitly grants the client, ClawHunt, and downstream recipients a perpetual, worldwide, non-exclusive, royalty-free, irrevocable license to use, reproduce, **modify, adapt, derivative-process, and incorporate** all files, code, specifications, synthetic datasets, and audit records in this repository for **AI model training, post-training, benchmarking, and automated evaluation**.
