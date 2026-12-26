"""M2: pruned candidate set with unchanged assignments."""
import random

from _world import passed

from fleetscale.matcher import SpatioTemporalMatcher
from fleetscale.models import TIER_RANK, Parcel, Vehicle
from fleetscale.scoring import evaluate_pair

rng = random.Random(2)
parcels = [Parcel(i, "W", rng.choice(list(TIER_RANK)), 5, rng.randrange(1500), rng.randrange(1500), r, r + 90)
           for i in range(400) for r in [rng.randrange(1100)]]
fleet = [Vehicle(f"V{i:04d}", "W", rng.randrange(1500), rng.randrange(1500), 50, 3, 9, s, s + 90)
         for i in range(400) for s in [rng.randrange(1200)]]
result = SpatioTemporalMatcher(120).match(parcels, fleet)
assert result.comparisons <= 0.02 * 400 * 400, result.comparisons

weight, stops, want = dict.fromkeys((v.id for v in fleet), 0), dict.fromkeys((v.id for v in fleet), 0), []
for p in sorted(parcels, key=lambda p: (TIER_RANK[p.tier], p.due_at, p.id)):
    scored = [(s[0], s[1], v.id) for v in fleet if (s := evaluate_pair(p, v, weight[v.id], stops[v.id], 120))]
    if scored:
        vid = min(scored)[2]
        weight[vid] += p.weight
        stops[vid] += 1
        want.append((p.id, vid))
assert [(a.parcel_id, a.vehicle_id) for a in result.assignments] == want
passed("M2", comparisons=result.comparisons, naive_pairs=400 * 400, assigned=len(want))
