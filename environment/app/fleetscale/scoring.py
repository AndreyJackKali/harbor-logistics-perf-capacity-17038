"""Pair feasibility and cost rules (business-owned; the single source of truth)."""

from __future__ import annotations

from math import isqrt

from .models import Parcel, Vehicle


def distance(ax: int, ay: int, bx: int, by: int) -> int:
    """Integer Euclidean distance, rounded down."""
    dx = ax - bx
    dy = ay - by
    return isqrt(dx * dx + dy * dy)


def evaluate_pair(
    parcel: Parcel,
    vehicle: Vehicle,
    used_weight: int,
    used_stops: int,
    max_radius: int,
) -> tuple[int, int, int] | None:
    """Return ``(cost, distance, pickup_at)`` or ``None`` when the pair is infeasible."""
    if used_stops >= vehicle.max_stops:
        return None
    if used_weight + parcel.weight > vehicle.capacity:
        return None
    dist = distance(parcel.x, parcel.y, vehicle.x, vehicle.y)
    if dist > max_radius:
        return None
    travel = -(-dist // vehicle.speed)
    pickup_at = max(parcel.ready_at, vehicle.window_start + travel)
    if pickup_at > vehicle.window_end or pickup_at > parcel.due_at:
        return None
    wait = pickup_at - parcel.ready_at
    load_penalty = used_weight * 50 // vehicle.capacity
    return dist * 4 + wait * 3 + load_penalty, dist, pickup_at
