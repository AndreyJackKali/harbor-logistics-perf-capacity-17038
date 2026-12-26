"""Expansion of a warehouse lane into its full (heavy) route matrix."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from .scoring import distance

LANE_SPEED: dict[str, int] = {"EXPRESS": 12, "PRIORITY": 9, "STANDARD": 6}
MATRIX_BYTES = 48 * 1024


@dataclass(frozen=True)
class RouteMatrix:
    """Expanded lane: transit time, leg matrix and effective-dated tariff schedule.

    ``tariffs`` holds ``(tier, effective_from, tariff_id, base_cents, per_unit_cents)``
    rows for the lane's own tier plus the STANDARD fallback tier.
    """

    origin_id: str
    dest_id: str
    tier: str
    origin_region: str
    dest_region: str
    transit_minutes: int
    legs: bytes
    tariffs: tuple[tuple[str, int, int, int, int], ...]

    @property
    def nbytes(self) -> int:
        return len(self.legs)


def expand_legs(origin_id: str, dest_id: str, tier: str, size: int = MATRIX_BYTES) -> bytes:
    seed = f"{origin_id}|{dest_id}|{tier}".encode()
    out = bytearray()
    counter = 0
    while len(out) < size:
        out += hashlib.sha256(seed + counter.to_bytes(4, "big")).digest()
        counter += 1
    return bytes(out[:size])


def transit_minutes(ox: int, oy: int, dx: int, dy: int, tier: str) -> int:
    dist = distance(ox, oy, dx, dy)
    return 30 + -(-dist // LANE_SPEED[tier])


def pick_tariff(
    schedule: tuple[tuple[str, int, int, int, int], ...], tier: str, at: int
) -> tuple[str, int, int, int, int] | None:
    """Latest version effective at ``at`` for ``tier``, falling back to STANDARD."""
    for wanted in (tier, "STANDARD"):
        live = [row for row in schedule if row[0] == wanted and row[1] <= at]
        if live:
            return max(live, key=lambda row: (row[1], row[2]))
    return None
