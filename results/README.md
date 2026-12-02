# Results

## Tests

| platform | Python | result | log |
|---|---|---|---|
| Linux (Docker `python:3.14-slim`, arm64, 10 vCPUs) | 3.14.8 | **75 passed, 1 skipped** (the container-limit test, run separately below) | [tests-linux-py3.14.txt](tests-linux-py3.14.txt) |
| Linux, container started with `--cpus=2` | 3.14.8 | container-limit, budget and auto-sizing tests **pass**; spa-mc sizes to 2 workers while Python reports 10 CPUs | [tests-linux-cpus2-py3.14.txt](tests-linux-cpus2-py3.14.txt) |
| macOS (Apple M5) | 3.14.8 | **73 passed, 3 skipped** (pinning, `reuseport` and cgroup limits need Linux/Windows) | [tests-macos-py3.14.txt](tests-macos-py3.14.txt) |
| Windows 11 (Intel i7-1360P, 12 cores / 16 threads) | 3.14 | **74 passed, 2 skipped** (`reuseport` and cgroup limits need Linux); 15 full runs in a row, plus CI on every push | [tests-windows-py3.14.txt](tests-windows-py3.14.txt) |

The suite was run three to five times per platform at each stage. Repetition caught one intermittent failure: a torn
telemetry read on Apple silicon, about once in twenty runs, which led to the checksummed records described below.

What the suite proves, in short:

- `spa_mc.start_server` behaves like `asyncio.start_server`: takes the handler function, serves until `serve_forever()`
  is cancelled, honours `start_serving=False`, `limit`, `sock` and `host=None`, refuses new connections after `close()`
  while finishing accepted ones, rejects lambdas and closures up front, and runs handlers defined in the main script
  without re-running its `__main__` block;
- workers are distinct interpreters and distinct OS threads in **one PID**, and CPU-bound handlers on 4 workers finish
  **≥ 2x** faster than on 1 (3.2x measured locally);
- 300 concurrent clients each get their own reply; connections spread over all workers;
- the router sends **no** traffic to a worker whose loop is frozen (`least_loaded`), while `round_robin` does and those
  requests wait > 250 ms;
- 10 requests against a limit of 3 **all complete**, never more than 3 running at once; when every worker is full the
  router pauses accepting and still completes everything; `stop()` serves connections that were still queued;
- shedding happens only when asked for: `overload='shed'` rejects exactly the excess (replies arrive intact), and
  `max_queue_wait` rejects only connections that waited too long;
- the limit contracts after a real stall, does **not** contract when the loop is merely busy, and treats a request
  timeout as a drop;
- a crashing handler does not take its worker down; start-up failures raise with the worker's error and leave no threads
  or interpreters behind; `stop()` releases threads, interpreters and descriptors;
- a worker frozen in the middle of a telemetry write does not stop the acceptor;
- checksummed telemetry reads under a truly parallel writer are never torn (plain reads tear 1–2% of the time; see `bench/probes/torn_reads.py`);
- on Linux each worker thread's real OS affinity is exactly its assigned CPU; on Windows its ideal processor is;
- `workers='auto'` starts one worker per CPU in the budget, honours a container CPU limit, and follows a budget that
  shrinks (workers parked, traffic avoids them) and grows (workers unparked, new ones started) while running;
- with `park_on_steal=True` a worker whose CPU is taken stops receiving traffic and returns once the CPU is free;
  by default it keeps serving.

## Benchmarks: preliminary, do not quote

The [harness](../bench/run_bench.py) compares five ways to serve the same handler (read a number, burn ~1 ms of
pure-Python CPU, reply) under 64 concurrent closed-loop clients, plus a noisy-neighbour scenario in which worker 0
loses its core for 60 ms every 250 ms.

The two complete runs below come from a **fanless MacBook Air (Apple M5) that throttled during the session**:
its calibration loop drifted from 49 ms to 96 ms, and endpoint-security agents used about one core throughout.
Scenarios were interleaved per round, so they shared the same conditions, but absolute numbers are not representative.
They also predate the cross-platform handoff and queue-by-default (in these runs only the round-robin noisy
scenario shed any requests: 1–73 per round).
Re-measure on an actively cooled machine before drawing conclusions.

Median of 3 rounds, 4 workers, 8 s per scenario:

| scenario | run 1 req/s | run 1 p99 ms | run 2 req/s | run 2 p99 ms |
|---|---:|---:|---:|---:|
| asyncio, single loop | 650 | 123 | 959 | 88 |
| asyncio + 4 threads (GIL build) | 624 | 147 | 942 | 105 |
| pre-fork, 4 processes | 1444 | 99 | 2093 | 89 |
| **spa-mc, 4 workers** | **1460** | **71** | **2157** | **58** |
| asyncio + 4 threads (free-threaded 3.14t) | 1331 | 67 | 2006 | 49 |
| noisy: spa-mc round-robin, no valve | 1273 | 207 | 1989 | 133 |
| **noisy: spa-mc least-loaded + valve** | **1313** | **97** | **2047** | **79** |

What both runs agree on, and no more:

- The GIL build gains nothing from threads for this CPU-bound handler; every multi-core model gives roughly 2.0–2.3x over the single loop.
- spa-mc matches pre-fork processes on throughput (within 1–3%) with a lower p99, in one process.
- The free-threaded build is within about 10% on throughput with a lower p99 in both runs, and has no subinterpreter
  restrictions at all. On this workload spa-mc has no clear advantage over it.
- Under the simulated noisy neighbour, load-aware routing plus the valve cut p99 by 40–53% at equal throughput
  (against spa-mc's own round-robin; pre-fork was not given the stall in these runs),
  trading a higher median (the stalled worker is avoided, so the others queue a little more).

### Does parking workers off a contended CPU pay off?

Same laptop, interleaved rounds, median of 3, `workers='auto'` (10 workers), external busy-loop processes on all CPUs:

| competing processes | parking | req/s | p50 ms | p99 ms | workers active at the end |
|---:|---|---:|---:|---:|---|
| 10 | on | 1570 | 18.6 | 167 | 2–4 of 10 |
| 10 | off | 1907 | 11.9 | 209 | 10 of 10 |
| 4 | on | 2141 | 15.7 | 150 | 8–9 of 10 |
| 4 | off | 2177 | 13.5 | 174 | 10 of 10 |

Parking lowered throughput in every round (by 18% under full contention) and improved p99 by 13–20%.
Under fair-share scheduling a parked worker's CPU time goes to the competing processes, not to the other workers.
So parking is opt-in (`park_on_steal=True`) for tail-latency-sensitive services; the default keeps every worker serving.
Logs: [hog-10.log](macos-preliminary/hog-10.log), [hog-4.log](macos-preliminary/hog-4.log).

Raw logs and JSON: [macos-preliminary/](macos-preliminary/) (`cooldown-attempt.log` shows the machine failing to
return to its cold calibration within 10 minutes of rest).

### Windows, fixed clock

A second run on a Windows 11 laptop (Intel i7-1360P, 4 P-cores + 8 E-cores) with the clock held near 2.2 GHz: a
dedicated power plan with turbo boost off and the maximum processor state lowered for both core classes, so every
scenario ran at the same speed. Same harness, 4 workers, median of 3 interleaved rounds, 8 s per scenario; no
errors and nothing shed.

| scenario | req/s | vs single loop | p50 ms | p99 ms |
|---|---:|---:|---:|---:|
| asyncio, single loop | 283 | 1.0x | 233 | 239 |
| asyncio + 4 threads (GIL build) | 272 | 0.96x | 242 | 247 |
| **pre-fork, 4 processes** | **1101** | **3.89x** | **54** | 145 |
| **spa-mc, 4 workers** | 1022 | 3.61x | 60 | **131** |
| asyncio + 4 threads (free-threaded 3.14t) | 781 | 2.76x | 82 | **92** |
| noisy: spa-mc round-robin, no valve | 858 | — | 21 | 347 |
| **noisy: spa-mc least-loaded + valve** | **1029** | — | 63 | **122** |

- spa-mc and pre-fork are close: pre-fork had 7% more throughput, spa-mc a 9% lower p99, and the two swapped places
  between rounds.
- spa-mc served 31% more requests than free-threaded threads with a lower median; free-threaded had the lowest p99.
- Under the noisy neighbour, load-aware routing plus the valve cut p99 by 65% and served 20% more requests, but that
  is against spa-mc's own round-robin; against pre-fork given the same stall, p99 is about 25% lower (see below).
- The calibration baseline came out slow (218.5 ms), so every per-scenario check reads 0.69–0.86 rather than ~1.0.
  All scenarios share that reference, so the comparison holds.

Pre-fork on Windows needs two workarounds in [server.py](../bench/server.py), without which only one child serves:
children use the selector event loop (the proactor's I/O completion port can own a shared socket in only one
process), and the parent waits for every child to report ready before blocking on stdin (a pending read on that pipe
blocks child start-up).

Log and JSON: [windows-i7-1360p-fixed-clock.log](windows-i7-1360p-fixed-clock.log),
[windows-i7-1360p-fixed-clock.json](windows-i7-1360p-fixed-clock.json).

### Windows, noisy neighbours for every model

Same laptop and fixed clock, 4 workers, median of 3 interleaved rounds, 8 s per scenario; no errors and nothing shed.
Two kinds of interference, now applied to pre-fork as well as spa-mc:

- **stall**: worker 0 (or pre-fork process 0) blocks its loop for 60 ms every 250 ms;
- **neighbours**: 16 competing processes, each busy and idle in turn for random periods averaging 80 ms
  (`--suite neighbours`, `--burst-ms`), like other tenants on a shared machine.

| scenario | req/s | p50 ms | p99 ms | p99 by round |
|---|---:|---:|---:|---|
| pre-fork, no interference | **1110** | 55 | 141 | 128 / 141 / 137 |
| spa-mc, no interference | 1073 | 58 | **104** | 104 / 110 / 99 |
| free-threaded, no interference | 781 | 82 | **99** | 99 / 97 / 85 |
| stall: pre-fork | **1050** | 58 | 162 | 162 / 156 / 154 |
| stall: spa-mc least-loaded + valve | 1033 | 64 | **121** | 121 / 135 / 121 |
| stall: spa-mc round-robin, no valve | 876 | 17 | 308 | 305 / 368 / 308 |
| neighbours: pre-fork | **775** | 76 | 194 | 173 / 199 / 194 |
| neighbours: spa-mc round-robin, no valve | 748 | 79 | 183 | 156 / 183 / 185 |
| neighbours: spa-mc least-loaded + valve | 746 | 84 | **180** | 165 / 189 / 180 |
| neighbours: free-threaded | 551 | 117 | 140 | 130 / 144 / 140 |

spa-mc's p99 was lower than pre-fork's in every round of every comparison, at 2–4% less throughput:

- **No interference**: 26% lower p99 (104 against 141 ms), 3% less throughput.
- **Stall**: 25% lower p99 (121 against 162 ms), 2% less throughput. A frozen pre-fork process stops accepting new
  connections, but the ones it already took wait for it; spa-mc's load-aware routing steers around the stalled worker.
  Round-robin without the valve is far worse than either.
- **Neighbours**: 7% lower p99 (180 against 194 ms), 4% less throughput, with either routing policy. Real contention
  slows all processes alike, so there is less to steer around.
- The throughput gap is the cost of spa-mc's acceptor-to-worker handoff; the p99 gain comes from that same acceptor
  handing out one connection at a time, where a pre-fork process takes a batch of waiting connections per wake-up.
- Free-threaded threads have the lowest p99 without interference and under neighbours, at 25–30% less throughput.

An earlier run of this suite, with a video playing in the background, gave noisier and less consistent numbers
(spa-mc and pre-fork level under the stall, spa-mc 15–25% lower p99 under neighbours); the run above was taken on an
otherwise idle machine. Log and JSON: [windows-i7-1360p-neighbours.log](windows-i7-1360p-neighbours.log),
[windows-i7-1360p-neighbours.json](windows-i7-1360p-neighbours.json).

### Windows, one shared queue in the router

Connections that find every worker full now wait in one FIFO in the router and go to whichever worker frees a slot
first; a worker signals the router the moment it does. With the default limit of 100 per worker that queue rarely
fills, so the effect shows with a small limit. `--suite dispatch`, same laptop and fixed clock, 4 workers, median of
3 interleaved rounds; no errors and nothing shed. p99 is given per round.

| scenario | req/s | p99 ms by round |
|---|---:|---|
| pre-fork | **1115** | 136 / 133 / 141 |
| spa-mc, default limit | 1084 | 119 / 104 / 103 |
| spa-mc, limit 4, 1 sent ahead | 1041 | **85 / 77 / 84** |
| spa-mc, limit 4, 2 sent ahead | 1049 | 95 / 81 / 84 |
| stall: pre-fork | **1074** | 175 / 161 / 138 |
| stall: spa-mc, default limit | 1028 | **134 / 114 / 119** |
| stall: spa-mc, limit 4, 1 sent ahead | 986 | 128 / 122 / 122 |
| stall: spa-mc, limit 4, 2 sent ahead | 1006 | 130 / 121 / 122 |
| neighbours: pre-fork | **770** | 196 / 183 / 168 |
| neighbours: spa-mc, default limit | 738 | 172 / 169 / 165 |
| neighbours: spa-mc, limit 4, 1 sent ahead | 728 | **105 / 106 / 107** |
| neighbours: spa-mc, limit 4, 2 sent ahead | 730 | 106 / 107 / 107 |

- Under competing processes a limit of 4 cuts p99 by about 36% against both the default and pre-fork, at the default's
  throughput.
- With no interference it cuts p99 by about 20%, at 3–4% less throughput. Without a connection sent ahead
  (`worker_queue=0`) the loss was 7–8%: a worker with few slots idles while the next connection travels to it.
- Under the stall every spa-mc setting is about the same, and all beat pre-fork.
- An adaptive limit starting at 8 climbed back and behaved like the default; it does not find the small limit by itself.

Log and JSON: [windows-i7-1360p-dispatch-ahead.log](windows-i7-1360p-dispatch-ahead.log),
[windows-i7-1360p-dispatch-ahead.json](windows-i7-1360p-dispatch-ahead.json); the earlier run without sending ahead,
including the adaptive limit: [windows-i7-1360p-dispatch.log](windows-i7-1360p-dispatch.log),
[windows-i7-1360p-dispatch.json](windows-i7-1360p-dispatch.json).

### Windows, adaptive limit that settles low

*Superseded: the default is now the loop limiter (see the next section). Vegas, described here, remains available as
`LimiterConfig(algorithm='vegas')`.*

The adaptive limit used to climb under CPU-bound load, for two reasons. Each request's RTT depends on where it landed
in the loop's queue, and a few fast samples raised the limit by 6 while a slow one lowered it by 1, so it swung between
5 and 34. And the periodic re-baseline took the next sample as the no-load RTT; under steady load that one is usually
queued, which made queueing look free. The limiter now estimates queueing from the smoothed RTT, re-baselines from the
fastest sample of the last window, and its queue targets default to 1–2 requests per worker (Netflix's are 3–6), with
one connection sent ahead to each worker (`worker_queue=1`). Same suite and conditions as above; "limit 100" is the
previous default.

| scenario | req/s | p99 ms by round |
|---|---:|---|
| pre-fork | 1076 | 140 / 156 / 138 |
| spa-mc, limit 100 (previous default) | **1095** | 100 / 98 / 96 |
| spa-mc, fixed limit 4 | 1012 | 84 / 80 / 84 |
| spa-mc, adaptive, targets 3–6 | 1047 | 93 / 82 / 95 |
| **spa-mc, adaptive, targets 1–2 (new default)** | 1060 | **75 / 70 / 79** |
| stall: pre-fork | **1056** | 146 / 144 / 159 |
| stall: spa-mc, limit 100 | 1022 | 124 / 124 / 149 |
| stall: spa-mc, fixed limit 4 | 984 | 125 / 123 / 126 |
| stall: spa-mc, adaptive 3–6 | 1009 | 120 / 117 / 119 |
| stall: spa-mc, adaptive 1–2 | 1002 | 124 / 123 / 130 |
| neighbours: pre-fork | **751** | 200 / 182 / 218 |
| neighbours: spa-mc, limit 100 | 746 | 168 / 153 / 170 |
| neighbours: spa-mc, fixed limit 4 | 697 | 110 / 114 / 109 |
| neighbours: spa-mc, adaptive 3–6 | 687 | 129 / 125 / 115 |
| neighbours: spa-mc, adaptive 1–2 | 695 | **109 / 112 / 109** |

- The new default matches or beats the hand-set limit of 4 without being told the workload. Against the previous
  default: p99 −25% with no interference (75 against 98 ms) at 3% less throughput, and −33% under competing processes
  (109 against 165 ms) at 7% less throughput.
- Against pre-fork: with no interference, p99 −46% at 1.5% less throughput; under competing processes, p99 −45%
  (109 against 200 ms) at 7% less throughput; under the stall, p99 −15%.
- An earlier run of this suite, before the re-baseline fix, gave the same picture (new default p99 75–80 ms quiet,
  107–109 ms under neighbours, throughput −3–4% against the previous default).
- For a handler that mostly waits (20 ms per request), the same defaults grow the limit to dozens per worker.

Log and JSON: [windows-i7-1360p-adaptive.log](windows-i7-1360p-adaptive.log),
[windows-i7-1360p-adaptive.json](windows-i7-1360p-adaptive.json).

### Windows, restricted to 4 cores: does sizing pay off?

Every server runs restricted to 4 efficiency cores (CPUs 8–11, `--suite sized`), as in a 4-CPU container, while
Python still reports 16 CPUs; the clock is capped at about 1.08 GHz with turbo off. A pre-fork server sized the usual
way starts `os.cpu_count()` = 16 processes; spa-mc `auto` reads the affinity mask and starts 4 workers. Median of 3
interleaved rounds, 8 s each; no errors and nothing shed.

| scenario | req/s | p50 ms | p99 ms by round |
|---|---:|---:|---|
| pre-fork, 16 processes | **366** | **62** | 1280 / 1425 / 1211 |
| pre-fork, 4 processes | **368** | 171 | 420 / 411 / 402 |
| spa-mc, 16 workers | 318 | 204 | 510 / 568 / 476 |
| **spa-mc, auto (4)** | 344 | 190 | **232 / 235 / 232** |
| neighbours: pre-fork, 16 | 363 | 63 | 1477 / 1301 / 1451 |
| neighbours: pre-fork, 4 | 365 | 155 | 368 / 430 / 444 |
| neighbours: spa-mc, 16 | 312 | 198 | 518 / 505 / 502 |
| **neighbours: spa-mc, auto (4)** | 330 | 196 | **242 / 246 / 231** |

- Oversubscription costs pre-fork no throughput here: CPU-bound processes with a small memory footprint switch every
  scheduler quantum at little cost. So sizing gives spa-mc no raw-throughput win; it stays 6–9% behind pre-fork,
  likely because its router thread shares the same 4 cores and every connection is handed over once.
- It wins the tail: p99 about 235 ms, against 1.2–1.5 s for pre-fork with 16 processes (whose greedy processes hold
  batches of connections while waiting for a core) and about 410 ms even for pre-fork sized correctly.
- Sizing matters to spa-mc too: forced to 16 workers, its p99 doubles and throughput drops 8%.

Before this run spa-mc read only the *number* of allowed CPUs on Windows and assumed they were 0..n-1; it now reads
the affinity mask. Log and JSON: [windows-i7-1360p-sized.log](windows-i7-1360p-sized.log),
[windows-i7-1360p-sized.json](windows-i7-1360p-sized.json).

### Windows and Linux, a realistic workload, and a limit read from the event loop

Every run so far used one synthetic handler. `--app api` ([api_app.py](../bench/api_app.py)) serves an HTTP/1.1
order-pricing endpoint instead: parse a JSON order of 12 items, look the products up in SQLite (20 000 rows), price
the lines (tax, discount, shipping, a small risk score), await a simulated upstream service for 5 ms, reply with JSON
and an ETag. About 1 ms of CPU per request at this clock. `--suite models`, 4 workers, clock capped at about 1.08 GHz
with turbo off, median of 3 interleaved rounds, 8 s each; no errors and nothing shed. Linux runs in Docker on the same
laptop (python:3.14-slim, kernel 6.18 under WSL2, 16 CPUs); free-threaded is CPython 3.14t with the GIL disabled.
p99 is given per round.

**What the realistic workload exposed.** On it, spa-mc first ran 22% behind pre-fork on Windows and 27% on Linux.
Probing one cause at a time on Linux:

| change | req/s | conclusion |
|---|---:|---|
| spa-mc as it was (Vegas limit) | 1937 | |
| no router (`reuseport`) | 1809 | the router is not the bottleneck |
| workers not pinned | 1897 | pinning is not it |
| no concurrency limit | 2310 | the limit cost 13–16% |
| the request's CPU work alone: 4 subinterpreters against 4 processes | 3% slower | the interpreters run the code at full speed; SQLite alone is 40% slower (process-wide locks), under 10% of a request |

The Vegas limit read the jitter of the 5 ms upstream wait as queueing and held each worker at 8–9 requests while its
core was 20% idle. The new default limit (`LoopLimiter`) reads load from the event loop instead: the core's busy share
and how late its timers fire. It grows the limit until the core is busy and settles CPU-bound workers at 2–3 (checked
on real load on both systems). The router also reads each worker's telemetry once per batch now, not once per
candidate per connection (2.3 s to 0.9 s of its CPU over a 6 s run).

**Realistic workload**

| scenario | Windows req/s | Windows p99 ms | Linux req/s | Linux p99 ms |
|---|---:|---|---:|---|
| asyncio, single loop | 464 | 154 / 150 / 149 | 834 | 118 / 103 / 148 |
| pre-fork, 4 processes | **1491** | 65 / 59 / 63 | 2612 | 48 / 44 / 36 |
| **spa-mc, loop limit (default)** | 1367 | **64 / 61 / 59** | 2162 | 44 / 45 / 48 |
| spa-mc, Vegas limit | 1365 | 72 / 64 / 69 | 1925 | 45 / 44 / 44 |
| free-threaded, 4 threads | 907 | 106 / 75 / 78 | **2836** | **32 / 24 / 30** |
| neighbours: pre-fork | **1179** | 82 / 80 / 81 | 1904 | 64 / 36 / 66 |
| neighbours: spa-mc, loop limit | 1168 | **73 / 73 / 79** | 1603 | 66 / 48 / 70 |
| neighbours: spa-mc, Vegas limit | 1154 | 75 / 84 / 75 | 1408 | 67 / 47 / 70 |
| neighbours: free-threaded | 690 | 110 / 115 / 108 | **2051** | **48 / 78 / 53** |

**CPU-only workload** (the earlier handler, at this clock)

| scenario | Windows req/s | Windows p99 ms | Linux req/s | Linux p99 ms |
|---|---:|---|---:|---|
| asyncio, single loop | 146 | 488 / 474 / 476 | 133 | 528 / 693 / 607 |
| pre-fork, 4 processes | **536** | 291 / 263 / 287 | 472 | 417 / 333 / 326 |
| **spa-mc, loop limit (default)** | 524 | **162 / 186 / 175** | 428 | 184 / 196 / 190 |
| spa-mc, Vegas limit | 535 | 174 / 168 / 169 | 438 | 225 / 226 / 214 |
| free-threaded, 4 threads | 404 | 186 / 182 / 203 | **536** | **146 / 169 / 151** |
| neighbours: pre-fork | **394** | 353 / 453 / 404 | 301 | 464 / 457 / 491 |
| neighbours: spa-mc, loop limit | 368 | 236 / 228 / 246 | 284 | 277 / 280 / 303 |
| neighbours: spa-mc, Vegas limit | 374 | **229 / 231 / 233** | 289 | 284 / 331 / 293 |
| neighbours: free-threaded | 291 | 273 / 249 / 253 | **368** | **207 / 312 / 236** |

- **Against pre-fork.** On Windows spa-mc is level: 2–9% less throughput, p99 equal on the realistic workload and
  about 40% lower on the CPU-only one. On Linux it trails: 9% (CPU-only) to 17% (realistic) less throughput; its p99 is
  about 45% lower on the CPU-only workload and equal on the realistic one. The rest of the gap is per-request cost
  inside the workers (SQLite's process-wide locks, a few percent slower parallel execution, the handoff), not the
  limit or the router.
- **Against free-threaded Python.** On Windows spa-mc is far ahead (51–69% more throughput on the realistic workload,
  30% on the CPU-only one). On Linux free-threaded is the fastest model on both workloads and has the lowest p99:
  25–31% more throughput than spa-mc.
- **Loop limit against Vegas.** On Linux's realistic workload the loop limit gives 12–14% more throughput at the same
  p99; on the CPU-only workload it keeps a slightly lower p99 than Vegas on Linux (184–196 against 214–226 ms) at 2%
  less throughput; on Windows the two are within a few percent.
- Against a single asyncio loop, spa-mc gives 2.6–3.6x the throughput in one process.

Logs and JSON: Windows [realistic](windows-i7-1360p-api.log) ([json](windows-i7-1360p-api.json)),
[CPU-only](windows-i7-1360p-cpu-loop.log) ([json](windows-i7-1360p-cpu-loop.json)); Linux
[realistic](linux-docker-i7-1360p-api.log) ([json](linux-docker-i7-1360p-api.json)),
[CPU-only](linux-docker-i7-1360p-cpu.log) ([json](linux-docker-i7-1360p-cpu.json)). Diagnostic runs, before the loop
limit: [no router](linux-docker-i7-1360p-api-reuseport.log), [unpinned](linux-docker-i7-1360p-api-pinning.log).

### Reproducing on a cooled machine

```bash
uv sync --python 3.14
uv python install 3.14t
uv run python bench/run_bench.py --python-ft "$(uv python find 3.14t)" --out results/<machine>.json
```

On Windows (PowerShell), the last line is:

```powershell
uv run python bench/run_bench.py --python-ft (uv python find 3.14t) --out results/windows.json
```
