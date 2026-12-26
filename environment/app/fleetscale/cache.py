"""In-process cache for expanded route matrices."""

from __future__ import annotations

import time
from typing import Any, Callable, Hashable


def default_sizeof(value: Any) -> int:
    """Accounted payload size: ``value.nbytes`` when present, else ``len(value)``."""
    nbytes = getattr(value, "nbytes", None)
    return int(nbytes) if nbytes is not None else len(value)


class RouteCache:
    """Read-through cache. The capacity arguments are accepted but advisory in v1."""

    def __init__(
        self,
        loader: Callable[[Hashable], Any],
        max_entries: int = 512,
        max_bytes: int = 16 * 1024 * 1024,
        ttl_s: float = 900.0,
        clock: Callable[[], float] = time.monotonic,
        sizeof: Callable[[Any], int] = default_sizeof,
    ) -> None:
        self.loader = loader
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.ttl_s = ttl_s
        self.clock = clock
        self.sizeof = sizeof
        self._data: dict[Hashable, Any] = {}
        self._hits = 0
        self._misses = 0

    def get(self, key: Hashable) -> Any:
        if key in self._data:
            self._hits += 1
            return self._data[key]
        self._misses += 1
        value = self.loader(key)
        self._data[key] = value
        return value

    def __len__(self) -> int:
        return len(self._data)

    def stats(self) -> dict[str, int]:
        return {"hits": self._hits, "misses": self._misses, "entries": len(self._data)}
