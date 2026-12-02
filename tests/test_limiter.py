import math
import random

import pytest

from spa_mc.limiter import LimiterConfig, LoopLimiter, VegasLimiter, make_limiter

NOLOAD = 0.001


def limiter_at(limit: int, **overrides) -> VegasLimiter:
    # Netflix's queue targets, so the expected steps below are the published VegasLimit ones.
    config = LimiterConfig(initial_limit=limit, min_limit=2, max_limit=1000, alpha=3, beta=6, **overrides)
    limiter = VegasLimiter(config)
    limiter.rtt_noload = NOLOAD
    return limiter


def sample(limiter: VegasLimiter, rtt: float, in_flight: int) -> None:
    limiter.in_flight = in_flight
    limiter.release(rtt)


def rtt_for_queue(limit: float, queue: float) -> float:
    return NOLOAD / (1 - queue / limit)


def test_no_queue_increases_by_beta():
    limiter = limiter_at(100)
    sample(limiter, NOLOAD, in_flight=60)
    assert limiter.limit == pytest.approx(100 + 6 * math.log10(100))


def test_small_queue_increases_by_log():
    limiter = limiter_at(100)
    sample(limiter, rtt_for_queue(100, 4), in_flight=60)
    assert limiter.limit == pytest.approx(102)


def test_queue_between_alpha_and_beta_holds():
    limiter = limiter_at(100)
    sample(limiter, rtt_for_queue(100, 9), in_flight=60)
    assert limiter.limit == 100


def test_queue_above_beta_decreases_by_log():
    limiter = limiter_at(100)
    sample(limiter, rtt_for_queue(100, 20), in_flight=60)
    assert limiter.limit == pytest.approx(98)


def test_app_limited_samples_do_not_move_the_limit():
    limiter = limiter_at(100)
    sample(limiter, rtt_for_queue(100, 50), in_flight=10)
    assert limiter.limit == 100


def test_drop_applies_multiplicative_decrease():
    limiter = limiter_at(100)
    limiter.in_flight = 1
    limiter.release(NOLOAD, dropped=True)
    assert limiter.limit == 90
    assert limiter.drops == 1


def test_timeout_applies_multiplicative_decrease():
    limiter = limiter_at(100, timeout=0.05)
    sample(limiter, 0.06, in_flight=60)
    assert limiter.limit == 90


def test_stall_applies_multiplicative_decrease_down_to_min():
    limiter = limiter_at(100)
    limiter.on_stall()
    assert limiter.limit == 90
    for _ in range(100):
        limiter.on_stall()
    assert limiter.effective_limit == 2
    assert limiter.stalls == 101


def test_limit_never_exceeds_max():
    limiter = VegasLimiter(LimiterConfig(initial_limit=95, max_limit=100))
    limiter.rtt_noload = NOLOAD
    for _ in range(10):
        sample(limiter, NOLOAD, in_flight=90)
    assert limiter.effective_limit == 100


def test_try_acquire_sheds_at_the_limit():
    limiter = VegasLimiter(LimiterConfig(initial_limit=3, min_limit=3, max_limit=3))
    assert [limiter.try_acquire() for _ in range(5)] == [True, True, True, False, False]
    assert limiter.in_flight == 3
    assert limiter.shed == 2


def test_light_jittery_traffic_keeps_the_limit_stable():
    """Sequential traffic with latency jitter must not erode the limit (no hold band / gate would)."""
    limiter = VegasLimiter(LimiterConfig(initial_limit=50))
    rng = random.Random(7)
    for _ in range(2000):
        assert limiter.try_acquire()
        limiter.release(NOLOAD * rng.uniform(1.0, 1.5))
    assert limiter.limit == 50


def saturated_cpu_bound_limits(config: LimiterConfig) -> tuple[list[int], VegasLimiter]:
    """CPU-bound requests on a full worker: each waits behind 0..limit-1 others, then runs for NOLOAD."""
    limiter = VegasLimiter(config)
    limiter.rtt_noload = NOLOAD
    rng = random.Random(1)
    limits = []
    for _ in range(3000):
        limit = limiter.effective_limit
        sample(limiter, NOLOAD * (1 + rng.randrange(limit)), in_flight=limit)
        limits.append(limiter.effective_limit)
    return limits[-1000:], limiter


def test_a_saturated_cpu_bound_worker_settles_at_a_small_steady_limit():
    """Queueing only adds latency there, so the limit must come down from 100 and stay put; re-baselining must not
    mistake a queued request for the no-load RTT (that used to let the limit climb)."""
    recent, limiter = saturated_cpu_bound_limits(LimiterConfig(initial_limit=100))
    assert max(recent) <= 8
    assert min(recent) >= 4
    assert limiter.rtt_noload == pytest.approx(NOLOAD)


def test_lower_queue_targets_settle_lower_for_cpu_only_services():
    recent, _ = saturated_cpu_bound_limits(LimiterConfig(initial_limit=100, alpha=1, beta=2))
    assert sum(2 <= limit <= 4 for limit in recent) >= 0.9 * len(recent)
    assert max(recent) <= 10


def test_the_default_targets_still_grow_the_limit_when_requests_do_not_queue():
    limiter = VegasLimiter(LimiterConfig())
    limiter.rtt_noload = NOLOAD
    for _ in range(200):
        sample(limiter, NOLOAD, in_flight=limiter.effective_limit)
    assert limiter.effective_limit > 100


def test_probe_rebaselines_after_a_permanent_workload_shift():
    limiter = VegasLimiter(LimiterConfig(initial_limit=10, probe_multiplier=5))
    for _ in range(3):
        sample(limiter, NOLOAD, in_flight=8)
    shifted = NOLOAD * 5
    for _ in range(200):
        sample(limiter, shifted, in_flight=int(limiter.limit))
    assert limiter.rtt_noload == pytest.approx(shifted)
    assert limiter.effective_limit > 10


def settle_loop_limiter(limiter, cpu: float, wait: float, windows: int = 400) -> list[int]:
    """Saturating traffic on one loop: each request needs `cpu` of the loop and then awaits I/O for `wait`.

    The core is busy once limit * cpu >= cpu + wait; each request beyond that waits for the loop.
    """
    saturate_at = (cpu + wait) / cpu
    limits = []
    for _ in range(windows):
        limit = limiter.effective_limit
        limiter.in_flight = 0
        for _ in range(limit):
            limiter.try_acquire()
        busy = min(1.0, limit / saturate_at)
        # A loop running request-sized slices reads about half a request of lag even with nothing queued.
        limiter.on_window(queued=0.5 * busy + max(0.0, limit - saturate_at), demand=True, busy=busy)
        limits.append(limiter.effective_limit)
    return limits[-100:]


def test_loop_limiter_settles_cpu_bound_work_with_a_request_or_two_waiting():
    recent = settle_loop_limiter(LoopLimiter(LimiterConfig(initial_limit=100)), cpu=1.0, wait=0.0)
    assert set(recent) <= {2, 3}


def test_loop_limiter_grows_for_handlers_that_wait_until_the_core_is_busy():
    # 1 ms of CPU and 5 ms of waiting: about 6 in flight keep the core busy.
    assert set(settle_loop_limiter(LoopLimiter(LimiterConfig(initial_limit=2)), cpu=1.0, wait=5.0)) <= {7, 8}
    # Mostly waiting (50 ms per 1 ms of CPU): it climbs to about 51 from the default start.
    recent = settle_loop_limiter(LoopLimiter(LimiterConfig()), cpu=1.0, wait=50.0)
    assert 51 <= min(recent) and max(recent) <= 53


def test_loop_limiter_holds_without_demand_or_when_traffic_does_not_fill_it():
    limiter = LoopLimiter(LimiterConfig(initial_limit=10))
    limiter.on_window(queued=0.0, demand=False, busy=0.3)
    assert limiter.limit == 10
    for _ in range(4):
        limiter.try_acquire()
    limiter.on_window(queued=0.0, demand=True, busy=0.3)
    assert limiter.limit == 10


def test_loop_lag_without_a_busy_core_is_not_read_as_queueing():
    """Timer lag from request-sized slices on a part-idle loop must not hold the limit down (seen on Linux)."""
    limiter = LoopLimiter(LimiterConfig(initial_limit=6))
    for _ in range(6):
        limiter.try_acquire()
    limiter.on_window(queued=1.4, demand=True, busy=0.6)
    assert limiter.effective_limit == 7
    limiter.on_window(queued=5.0, demand=False, busy=0.6)
    assert limiter.effective_limit == 7


def test_loop_limiter_backs_off_on_stalls_and_drops():
    limiter = LoopLimiter(LimiterConfig(initial_limit=100))
    limiter.on_stall()
    assert limiter.limit == 90
    limiter.try_acquire()
    limiter.release(0.001, dropped=True)
    assert limiter.limit == 81
    assert (limiter.stalls, limiter.drops, limiter.in_flight) == (1, 1, 0)


def test_the_algorithm_is_chosen_by_the_config():
    assert isinstance(make_limiter(LimiterConfig()), LoopLimiter)
    assert isinstance(make_limiter(LimiterConfig(algorithm='vegas')), VegasLimiter)
    with pytest.raises(ValueError, match='algorithm'):
        make_limiter(LimiterConfig(algorithm='gradient'))
