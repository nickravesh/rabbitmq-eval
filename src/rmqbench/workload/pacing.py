"""Open-loop rate profiles and pacing scheduler."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class RateProfile:
    """Rate profile supporting steady rate and scheduled burst rate."""

    base_rate: float = 1000.0
    burst_factor: float = 1.0
    burst_at_s: float = 0.0
    burst_duration_s: float = 0.0
    warmup_s: float = 0.0

    @classmethod
    def from_workload(
        cls,
        spec_workload: Any,
        warmup_s: float = 0.0,
    ) -> RateProfile:
        """Construct RateProfile from workload spec or dictionary."""
        if hasattr(spec_workload, "model_dump"):
            data = spec_workload.model_dump()
        elif isinstance(spec_workload, dict):
            data = spec_workload
        else:
            data = getattr(spec_workload, "__dict__", {})

        base_rate = float(data.get("rate_total", 1000.0)) / max(1, int(data.get("producers", 1)))
        burst_factor = float(data.get("burst_factor", 1.0) or 1.0)
        burst_at_s = float(data.get("burst_at_s", 0.0) or 0.0)
        burst_duration_s = float(data.get("burst_duration_s", 0.0) or 0.0)
        return cls(
            base_rate=base_rate,
            burst_factor=burst_factor,
            burst_at_s=burst_at_s,
            burst_duration_s=burst_duration_s,
            warmup_s=warmup_s,
        )

    def rate_at(self, t_rel_s: float) -> float:
        """Return scheduled rate at relative second t_rel_s."""
        if self.burst_duration_s > 0 and self.burst_factor > 1.0:
            start_s = self.warmup_s + self.burst_at_s
            end_s = start_s + self.burst_duration_s
            if start_s <= t_rel_s < end_s:
                return self.base_rate * self.burst_factor
        return self.base_rate


class Pacer:
    """Open-loop message release scheduler tracking intended timestamps."""

    def __init__(
        self,
        profile: RateProfile,
        t_zero_ns: int,
        warmup_s: float = 0.0,
        duration_s: float = 0.0,
    ) -> None:
        self.profile = profile
        self.t_zero_ns = t_zero_ns
        self.warmup_s = warmup_s
        self.duration_s = duration_s
        self.cur_intended_ns = t_zero_ns
        self.slots_emitted = 0
        self.skipped_slots = 0

    def due(self, now_ns: int) -> list[int]:
        """Return list of intended times for all slots due up to now_ns."""
        slots: list[int] = []
        while True:
            t_rel_s = (self.cur_intended_ns - self.t_zero_ns) / 1e9
            rate = self.profile.rate_at(t_rel_s)
            if rate <= 0:
                break
            interval_ns = int(1e9 / rate)
            next_ns = self.cur_intended_ns + interval_ns
            if next_ns <= now_ns:
                slots.append(next_ns)
                self.cur_intended_ns = next_ns
                self.slots_emitted += 1
            else:
                break
        return slots

    def skip_to(self, now_ns: int) -> int:
        """Drop elapsed slots during an outage without emitting catch-up burst."""
        dropped = 0
        while True:
            t_rel_s = (self.cur_intended_ns - self.t_zero_ns) / 1e9
            rate = self.profile.rate_at(t_rel_s)
            if rate <= 0:
                break
            interval_ns = int(1e9 / rate)
            next_ns = self.cur_intended_ns + interval_ns
            if next_ns <= now_ns:
                dropped += 1
                self.cur_intended_ns = next_ns
                self.slots_emitted += 1
            else:
                break
        self.skipped_slots += dropped
        return dropped
