"""M4: byte and entry bounds, TTL, single flight."""
import threading
from concurrent.futures import ThreadPoolExecutor

from _world import passed

from fleetscale.cache import RouteCache

now = [0.0]
cache = RouteCache(lambda k: bytes(1000), max_entries=50, max_bytes=8000, ttl_s=5, clock=lambda: now[0])
for i in range(100):
    cache.get(i)
s = cache.stats()
assert (s["entries"], s["bytes"], s["peak_bytes"], s["evictions"]) == (8, 8000, 8000, 92), s
now[0] = 5
cache.get(99)
assert cache.stats()["expirations"] == 1

calls, gate = [], threading.Event()
shared = RouteCache(lambda k: calls.append(k) or gate.wait(2) and b"x")
with ThreadPoolExecutor(6) as ex:
    futures = [ex.submit(shared.get, "cold") for _ in range(6)]
    gate.set()
    assert {f.result() for f in futures} == {b"x"}
assert calls == ["cold"]
passed("M4", retained_bytes=s["bytes"], loads_for_six_callers=len(calls))
