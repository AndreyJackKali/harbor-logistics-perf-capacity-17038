"""Tunable capacity knobs of the dispatch engine."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class EngineConfig:
    # matching
    max_radius: int = 120
    parcels_per_bay: int = 8
    # manifest import
    chunk_size: int = 500
    # route cache
    cache_max_entries: int = 512
    cache_max_bytes: int = 16 * 1024 * 1024
    cache_ttl_s: float = 900.0
    # dock-bay allocator
    busy_timeout_ms: int = 5000
    max_retries: int = 5
    # peak pipeline (virtual time)
    tick_ms: int = 1000
    service_per_tick: int = 60
    express_sla_ms: int = 2000
    # admission control
    rate_per_s: int = 60
    burst: int = 60
    warehouse_slots: int = 64
    express_slots: int = 24
    # capacity budgets
    max_selects_per_unit: int = 12
    max_commits_per_unit: int = 2
    max_comparisons_per_parcel: int = 100
    min_express_sla_pct: float = 99.0
