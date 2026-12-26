"""Admission control for the peak pipeline."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Decision:
    admitted: bool
    status: int = 200
    code: str = "ADMITTED"
    reason: str | None = None
    retry_after_ms: int = 0


class AdmissionController:
    """v1 has no overload policy: every request is accepted."""

    def __init__(
        self,
        rate_per_s: int,
        burst: int,
        warehouse_slots: int = 64,
        express_slots: int = 24,
        slot_retry_ms: int = 1000,
    ) -> None:
        self.rate_per_s = rate_per_s
        self.burst = burst
        self.warehouse_slots = warehouse_slots
        self.express_slots = express_slots
        self.slot_retry_ms = slot_retry_ms

    def admit(self, tier: str, warehouse_id: str, now_ms: int) -> Decision:
        return Decision(admitted=True)

    def release(self, warehouse_id: str) -> None:
        """Signal that an admitted request finished processing."""
