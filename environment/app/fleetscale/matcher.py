"""Greedy priority matching of parcels to vehicles."""

from __future__ import annotations

from typing import Iterable

from .models import TIER_RANK, Assignment, MatchResult, Parcel, Vehicle
from .scoring import distance, evaluate_pair


class SpatioTemporalMatcher:
    """Assigns parcels in priority order to the cheapest feasible vehicle.

    ``result.comparisons`` counts every parcel/vehicle pair that was examined.
    """

    def __init__(self, max_radius: int = 120) -> None:
        self.max_radius = max_radius

    def match(self, parcels: Iterable[Parcel], vehicles: Iterable[Vehicle]) -> MatchResult:
        fleet = list(vehicles)
        used_weight = {v.id: 0 for v in fleet}
        used_stops = {v.id: 0 for v in fleet}
        result = MatchResult()

        for parcel in sorted(parcels, key=lambda p: (TIER_RANK[p.tier], p.due_at, p.id)):
            ranked: list[tuple[int, int, str, int]] = []
            for vehicle in fleet:
                result.comparisons += 1
                if distance(parcel.x, parcel.y, vehicle.x, vehicle.y) > self.max_radius:
                    continue
                scored = evaluate_pair(
                    parcel, vehicle, used_weight[vehicle.id], used_stops[vehicle.id], self.max_radius
                )
                if scored is None:
                    continue
                cost, dist, pickup_at = scored
                ranked.append((cost, dist, vehicle.id, pickup_at))
            if not ranked:
                result.unassigned.append(parcel.id)
                continue
            ranked.sort()
            cost, dist, vehicle_id, pickup_at = ranked[0]
            used_weight[vehicle_id] += parcel.weight
            used_stops[vehicle_id] += 1
            result.assignments.append(
                Assignment(
                    parcel_id=parcel.id,
                    vehicle_id=vehicle_id,
                    distance=dist,
                    pickup_at=pickup_at,
                    cost=cost,
                    alternates=tuple(r[2] for r in ranked[1:3]),
                )
            )
        return result
