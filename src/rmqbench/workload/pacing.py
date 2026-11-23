"""Open-loop rate profiles and pacing scheduler."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class RateProfile:
    """Rate profile supporting steady rate, scheduled burst rate, and linear ramp."""

    base_rate: float = 1000.0
    burst_factor: float = 1.0
    burst_at_s: float = 0.0
    burst_duration_s: float = 0.0
    warmup_s: float = 0.0
    ramp_from_rate: float | None = None
    ramp_to_rate: float | None = None
    ramp_duration_s: float | None = None

    @classmethod
    def from_workload(
        cls,
        spec_workload: Any,
        n_producers: float | None = None,
        warmup_s: float = 0.0,
        **kwargs: Any,
    ) -> RateProfile:
        """Construct RateProfile from workload spec or dictionary."""
        if hasattr(spec_workload, "model_dump"):
            data = spec_workload.model_dump()
        elif isinstance(spec_workload, dict):
            data = spec_workload
        else:
            data = getattr(spec_workload, "__dict__", {})

        if isinstance(n_producers, float) and "warmup_s" not in kwargs:
            warmup_s = n_producers
            num_prod = int(data.get("producers", 1))
        elif n_producers is not None:
            num_prod = int(n_producers)
        else:
            num_prod = int(data.get("producers", 1))
        num_prod = max(1, num_prod)

        base_rate = float(data.get("rate_total", 1000.0)) / num_prod
        pattern = data.get("pattern")
        # §4.1: nested `burst: {factor, at_s, duration_s}`; flat burst_* keys are accepted as a fallback.
        burst = data.get("burst") or {}
        burst_factor = float(burst.get("factor") or data.get("burst_factor") or 1.0)
        burst_at_s = float(burst.get("at_s") or data.get("burst_at_s") or 0.0)
        burst_duration_s = float(burst.get("duration_s") or data.get("burst_duration_s") or 0.0)
        if pattern is not None and pattern != "burst":
            burst_factor, burst_duration_s = 1.0, 0.0

        ramp_data = (data.get("ramp") or {}) if pattern in (None, "ramp") else {}
        ramp_from = ramp_data.get("from_rate")
        ramp_to = ramp_data.get("to_rate")
        ramp_dur = ramp_data.get("duration_s")
        ramp_from_rate = (float(ramp_from) / num_prod) if ramp_from is not None else None
        ramp_to_rate = (float(ramp_to) / num_prod) if ramp_to is not None else None
        ramp_duration_s = float(ramp_dur) if ramp_dur is not None else None

        return cls(
            base_rate=base_rate,
            burst_factor=burst_factor,
            burst_at_s=burst_at_s,
            burst_duration_s=burst_duration_s,
            warmup_s=warmup_s,
            ramp_from_rate=ramp_from_rate,
            ramp_to_rate=ramp_to_rate,
            ramp_duration_s=ramp_duration_s,
        )

    def rate_at(self, t_rel_s: float) -> float:
        """Return scheduled rate at relative second t_rel_s."""
        if (
            self.ramp_duration_s is not None
            and self.ramp_duration_s > 0
            and self.ramp_from_rate is not None
            and self.ramp_to_rate is not None
        ):
            start_s = self.warmup_s
            end_s = start_s + self.ramp_duration_s
            if t_rel_s <= start_s:
                return self.ramp_from_rate
            elif t_rel_s >= end_s:
                return self.ramp_to_rate
            else:
                frac = (t_rel_s - start_s) / self.ramp_duration_s
                return self.ramp_from_rate + frac * (self.ramp_to_rate - self.ramp_from_rate)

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

    def next_wakeup_ns(self) -> int:
        """Return the monotonic nanosecond timestamp when the next slot is due."""
        t_rel_s = (self.cur_intended_ns - self.t_zero_ns) / 1e9
        rate = self.profile.rate_at(t_rel_s)
        if rate <= 0:
            return self.cur_intended_ns + 1_000_000_000
        interval_ns = int(1e9 / rate)
        return self.cur_intended_ns + interval_ns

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
