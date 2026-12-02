"""Adaptive concurrency limiters: how many requests one event loop runs at once.

Pure, clock-free logic (samples are passed in), so both are deterministic to test and usable from any asyncio
application, not only inside a spa-mc worker. `make_limiter` picks one from `LimiterConfig.algorithm`.

`LoopLimiter` (the default) reads load from the event loop itself. Once per window the caller reports how busy the
loop's thread was (CPU time / wall time), how many requests' worth of CPU work waited for the loop (loop lag divided by
CPU time per request), and whether requests were waiting for a slot. With demand, a core that is not yet busy
(`busy_target`) or has almost nothing queued (`queue_low`) gets a higher limit; a busy core with more than
`queue_high` requests queued gets a lower one. A request awaiting I/O neither uses the core nor delays the loop, so
I/O-bound handlers grow the limit until the core is actually busy, while CPU-bound ones settle where only a request or
two waits for it. Lag alone cannot tell these apart: a loop running 1.5 ms request slices fires its timers late even
when it is idle 40% of the time (and Linux rounds timer waits up to whole milliseconds).

`VegasLimiter` infers queueing from response times instead (measured: correct for CPU-only handlers, but the jitter of
an I/O wait reads as queueing and costs 13-20% throughput on handlers that also wait). Its steady-state rule follows
Netflix concurrency-limits `VegasLimit`:

    queue = ceil(limit * (1 - rtt_noload / rtt_smoothed))
    app-limited (in_flight * 2 < limit) -> no change
    queue <= threshold                  -> limit + beta
    queue <  alpha                      -> limit + threshold
    queue >  beta                       -> limit - threshold
    otherwise (alpha <= queue <= beta)  -> hold

with threshold = log10(limit), alpha = a * log10(limit), beta = b * log10(limit), log10 floored at 1.
a and b are `LimiterConfig.alpha` and `.beta`, 3 and 6 as in Netflix's implementation. Lower values (1 and 2) keep
fewer requests on each worker, which lowers tail latency for purely CPU-bound handlers, but for requests that also wait
on I/O the jitter of that wait reads as queueing and holds the limit too low (measured: 20% less throughput).
The queue is estimated from the smoothed RTT: one request's RTT depends on where it landed in the loop's queue, and
judging each alone lets a few lucky fast samples ratchet the limit up.
Hard signals (drop, timeout, event-loop stall) apply a multiplicative decrease in both.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Literal


@dataclass(frozen=True, slots=True)
class LimiterConfig:
    algorithm: Literal['loop', 'vegas'] = 'loop'
    initial_limit: int = 8
    min_limit: int = 2
    max_limit: int = 1000
    backoff_ratio: float = 0.9
    timeout: float | None = None
    smoothing: float = 1.0
    probe_multiplier: int = 30
    # Vegas: how many requests may queue inside one worker (times log10 of the limit) before it stops growing/shrinks.
    alpha: float = 3.0
    beta: float = 6.0
    # Loop: requests' worth of CPU work waiting for the loop below which the limit grows and above which it shrinks.
    queue_low: float = 1.0
    queue_high: float = 2.0
    # Loop: grow while the loop's thread is busier than this share of the time...
    busy_target: float = 0.95
    # ... and change by this share of the limit per window, at least 1.
    step: float = 0.1


def make_limiter(config: LimiterConfig) -> LoopLimiter | VegasLimiter:
    if config.algorithm == 'vegas':
        return VegasLimiter(config)
    if config.algorithm == 'loop':
        return LoopLimiter(config)
    raise ValueError(f"limiter algorithm must be 'loop' or 'vegas', not {config.algorithm!r}")


@dataclass(slots=True)
class LoopLimiter:
    config: LimiterConfig = field(default_factory=LimiterConfig)
    limit: float = 0.0
    in_flight: int = 0
    rtt_noload: float = math.inf
    rtt_short: float = 0.0
    completed: int = 0
    shed: int = 0
    drops: int = 0
    stalls: int = 0
    _peak_in_flight: int = 0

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
        self._peak_in_flight = max(self._peak_in_flight, self.in_flight)
        return True

    def release(self, rtt: float, dropped: bool = False) -> None:
        """Account one finished request; its RTT is only reported (telemetry), a drop or timeout backs off."""
        self.in_flight = max(0, self.in_flight - 1)
        self.completed += 1
        if rtt > 0.0:
            self.rtt_short = rtt if self.rtt_short == 0.0 else 0.3 * rtt + 0.7 * self.rtt_short
            self.rtt_noload = min(self.rtt_noload, rtt)
        if dropped or (self.config.timeout is not None and rtt > self.config.timeout):
            self.drops += 1
            self._multiplicative_decrease()

    def on_stall(self) -> None:
        self.stalls += 1
        self._multiplicative_decrease()

    def on_window(self, queued: float, demand: bool, busy: float = 1.0) -> None:
        """One observation window ended.

        `queued`: requests' worth of CPU work that waited for the loop (mean loop lag / CPU time per request).
        `demand`: requests were waiting for a slot (in this worker or upstream) at some point in the window.
        `busy`: share of the window the loop's thread spent on the CPU.
        """
        peak, self._peak_in_flight = self._peak_in_flight, self.in_flight
        limit = self.limit
        change = max(1.0, limit * self.config.step)
        saturated = busy >= self.config.busy_target
        if saturated and queued > self.config.queue_high:
            target = limit - change
        elif demand and peak >= self.effective_limit and (not saturated or queued < self.config.queue_low):
            # The core has spare time and the limit, not the traffic, held requests back.
            target = limit + change
        else:
            return
        self.limit = max(float(self.config.min_limit), min(float(self.config.max_limit), target))

    def _multiplicative_decrease(self) -> None:
        self.limit = max(float(self.config.min_limit), math.floor(self.limit * self.config.backoff_ratio))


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
