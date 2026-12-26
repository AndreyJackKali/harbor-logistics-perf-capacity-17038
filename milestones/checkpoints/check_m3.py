"""M3: concurrent reservations never fail on locks nor oversubscribe docks."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from _world import passed, world

from fleetscale.allocator import BayAllocator, oversubscribed_bays

with world(bays=10) as (path, conn):
    pool = [BayAllocator(path), BayAllocator(path)]
    with ThreadPoolExecutor(8) as ex:
        out = Counter(ex.map(lambda i: pool[i % 2].reserve("W0", f"r{i}")["status"], range(40)))
    assert out == {"RESERVED": 10, "FULL": 30}, out
    assert oversubscribed_bays(conn) == 0
    assert pool[0].reserve("W0", "r0")["status"] in ("DUPLICATE", "FULL")
    assert sum(a.metrics()["lock_errors"] for a in pool) == 0
    for a in pool:
        a.close()
    passed("M3", outcomes=dict(out))
