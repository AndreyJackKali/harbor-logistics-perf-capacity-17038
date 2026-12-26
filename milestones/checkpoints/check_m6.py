"""M6: EXPRESS survives a 3x overload and the unified report is within budget."""
import random

from _world import passed, record, world

from fleetscale.engine import DispatchEngine

with world() as (path, _):
    rng = random.Random(6)
    trace = [{"at_ms": rng.randrange(3000), **record(f"A{i}", f"W{rng.randrange(4)}",
              tier=rng.choices(("EXPRESS", "PRIORITY", "STANDARD"), (20, 30, 50))[0], weight=5)} for i in range(540)]
    engine = DispatchEngine(path)
    report = engine.run_peak(trace).to_dict()
    engine.close()
    assert report["express_sla_pct"] >= 99.0
    assert report["admission"]["STANDARD"]["shed"] > 0
    assert all(s["status"] == 429 and s["code"] == "SHED_CAPACITY" for s in report["shed"])
    assert report["within_budget"], report["violations"]
    passed("M6", express_sla_pct=report["express_sla_pct"], shed=len(report["shed"]), completed=report["completed"])
