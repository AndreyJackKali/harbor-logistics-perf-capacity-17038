"""Core domain types shared by every FleetScale module.

Units: coordinates and distances are integers in 0.1 km, weights are integers in
0.1 kg, wall-clock schedule values (``ready_at``, ``due_at``, ``window_*``) are
integer minutes since the start of the planning day, money is integer cents.
"""

from __future__ import annotations

from dataclasses import dataclass, field

TIER_RANK: dict[str, int] = {"EXPRESS": 0, "PRIORITY": 1, "STANDARD": 2}
TIERS: tuple[str, ...] = tuple(TIER_RANK)


class FleetScaleError(Exception):
    """Base class for all domain errors."""


class ValidationError(FleetScaleError):
    """A record or argument violates the domain rules."""


class NotFoundError(FleetScaleError):
    """A referenced entity does not exist."""


class LockRetryExhausted(FleetScaleError):
    """The database stayed locked beyond the configured retry budget."""


@dataclass(frozen=True)
class Parcel:
    id: int
    warehouse_id: str
    tier: str
    weight: int
    x: int
    y: int
    ready_at: int
    due_at: int


@dataclass(frozen=True)
class Vehicle:
    id: str
    warehouse_id: str
    x: int
    y: int
    capacity: int
    max_stops: int
    speed: int
    window_start: int
    window_end: int


@dataclass(frozen=True)
class Assignment:
    parcel_id: int
    vehicle_id: str
    distance: int
    pickup_at: int
    cost: int
    alternates: tuple[str, ...] = ()


@dataclass
class MatchResult:
    assignments: list[Assignment] = field(default_factory=list)
    unassigned: list[int] = field(default_factory=list)
    comparisons: int = 0
