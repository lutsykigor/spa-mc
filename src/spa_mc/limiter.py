"""Adaptive concurrency limiter: TCP-Vegas queue estimation with AIMD backoff.

Pure, clock-free logic (samples are passed in), so it is deterministic to test and
usable from any asyncio application, not only inside a spa-mc worker.

The steady-state rule follows Netflix concurrency-limits `VegasLimit`:

    queue = ceil(limit * (1 - rtt_noload / rtt_smoothed))
    app-limited (in_flight * 2 < limit) -> no change
    queue <= threshold                  -> limit + beta
    queue <  alpha                      -> limit + threshold
    queue >  beta                       -> limit - threshold
    otherwise (alpha <= queue <= beta)  -> hold

with threshold = log10(limit), alpha = a * log10(limit), beta = b * log10(limit), log10 floored at 1.
Netflix uses a = 3, b = 6; spa-mc defaults to 1 and 2 (`LimiterConfig.alpha`, `.beta`), because requests beyond the
limit wait in the router's shared queue, where any worker can take them, rather than inside one worker.
The queue is estimated from the smoothed RTT: one request's RTT depends on where it landed in the loop's queue, and
judging each alone lets a few lucky fast samples ratchet the limit up.
Hard signals (drop, timeout, event-loop stall) apply a multiplicative decrease.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class LimiterConfig:
    initial_limit: int = 8
    min_limit: int = 2
    max_limit: int = 1000
    backoff_ratio: float = 0.9
    timeout: float | None = None
    smoothing: float = 1.0
    probe_multiplier: int = 30
    # How many requests may queue inside one worker (times log10 of the limit) before the limit stops growing / shrinks.
    alpha: float = 1.0
    beta: float = 2.0


@dataclass(slots=True)
class VegasLimiter:
    config: LimiterConfig = field(default_factory=LimiterConfig)
    limit: float = 0.0
    in_flight: int = 0
    rtt_noload: float = math.inf
    rtt_short: float = 0.0
    completed: int = 0
    shed: int = 0
    drops: int = 0
    stalls: int = 0
    _samples_since_probe: int = 0
    _window_min: float = math.inf

    def __post_init__(self) -> None:
        self.limit = float(self.config.initial_limit)

    @property
    def effective_limit(self) -> int:
        return max(self.config.min_limit, min(self.config.max_limit, int(self.limit)))

    @property
    def has_capacity(self) -> bool:
        return self.in_flight < self.effective_limit

    def try_acquire(self) -> bool:
        if self.in_flight >= self.effective_limit:
            self.shed += 1
            return False
        self.in_flight += 1
        return True

    def release(self, rtt: float, dropped: bool = False) -> None:
        in_flight_at_sample = self.in_flight
        self.in_flight = max(0, self.in_flight - 1)
        self.completed += 1
        timed_out = self.config.timeout is not None and rtt > self.config.timeout
        if dropped or timed_out:
            self.drops += 1
            self._multiplicative_decrease()
            return
        if rtt <= 0.0:
            return
        self._observe_rtt(rtt)
        self._vegas_update(rtt, in_flight_at_sample)

    def on_stall(self) -> None:
        self.stalls += 1
        self._multiplicative_decrease()

    def _multiplicative_decrease(self) -> None:
        self.limit = max(float(self.config.min_limit), math.floor(self.limit * self.config.backoff_ratio))

    def _observe_rtt(self, rtt: float) -> None:
        self.rtt_short = rtt if self.rtt_short == 0.0 else 0.3 * rtt + 0.7 * self.rtt_short
        self._samples_since_probe += 1
        self._window_min = min(self._window_min, rtt)
        # Periodically forget the minimum so a permanently slower workload re-baselines. The new baseline is the
        # fastest sample of the window just ended, not the sample that happens to arrive now: under steady load that
        # one is usually queued, and taking it as the no-load RTT makes queueing look free and the limit climb.
        if self._samples_since_probe >= self.config.probe_multiplier * max(1, self.effective_limit):
            self._samples_since_probe = 0
            self.rtt_noload = self._window_min
            self._window_min = math.inf
        elif rtt < self.rtt_noload:
            self.rtt_noload = rtt

    def _vegas_update(self, rtt: float, in_flight: int) -> None:
        limit = self.limit
        if in_flight * 2 < limit:
            return
        log_l = max(1.0, math.log10(limit))
        threshold, alpha, beta = log_l, self.config.alpha * log_l, self.config.beta * log_l
        queue = math.ceil(limit * (1 - self.rtt_noload / self.rtt_short))
        if queue <= threshold:
            target = limit + beta
        elif queue < alpha:
            target = limit + threshold
        elif queue > beta:
            target = limit - threshold
        else:
            return
        target = max(float(self.config.min_limit), min(float(self.config.max_limit), target))
        self.limit = (1 - self.config.smoothing) * limit + self.config.smoothing * target
