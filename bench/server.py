"""Benchmark server in one of several concurrency models.

Prints `READY <port>`, serves until its stdin is closed, then shuts down (works on Linux, macOS and Windows).

usage: server.py MODE WORKERS [--noisy] [--routing R] [--no-limiter] [--park] [--adapt-interval S]

WORKERS is a number, `cpu` for os.cpu_count(), or `auto` for spa-mc.
"""

import argparse
import asyncio
import multiprocessing
import os
import signal
import socket
import sys
from concurrent.futures import ThreadPoolExecutor

import api_app
import bench_app

import spa_mc


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument('mode', choices=['single', 'threads', 'prefork', 'spa-mc'])
    parser.add_argument('workers')
    parser.add_argument('--noisy', action='store_true')
    parser.add_argument('--routing', default='least_loaded')
    parser.add_argument('--no-limiter', action='store_true')
    parser.add_argument('--park', action='store_true')
    parser.add_argument('--adapt-interval', type=float, default=1.0)
    parser.add_argument('--worker-queue', type=int, default=1)
    parser.add_argument('--max-limit', type=int, help="fix each worker's concurrency limit at this value")
    parser.add_argument('--initial-limit', type=int, help="starting value of each worker's adaptive limit")
    parser.add_argument('--limiter', choices=['loop', 'vegas'], help='adaptive limit algorithm (default: loop)')
    parser.add_argument(
        '--vegas', help='alpha,beta queue targets of the vegas limit, e.g. 1,2 (implies --limiter vegas)'
    )
    parser.add_argument('--affinity', help='restrict the server to these CPUs, as a mask, e.g. 0xf00 (Windows, Linux)')
    parser.add_argument('--no-pin', action='store_true', help='spa-mc: do not bind workers to CPUs')
    parser.add_argument('--app', choices=['cpu', 'api'], default='cpu', help='cpu: burn n iterations; api: see api_app')
    args = parser.parse_args()
    # An environment variable, so pre-fork children started with `spawn` (Windows) serve the same app.
    os.environ['SPA_BENCH_APP'] = args.app
    if args.affinity:
        restrict_to_cpus(int(args.affinity, 0))
    if args.workers == 'cpu':
        # What a pre-fork server sized the usual way starts: one worker per CPU Python reports.
        args.workers = os.cpu_count()
    elif args.workers != 'auto' or args.mode != 'spa-mc':
        args.workers = int(args.workers)
    if args.mode == 'prefork':
        prefork(args.workers, args.noisy)
    else:
        asyncio.run(serve(args))


async def serve(args: argparse.Namespace) -> None:
    if args.mode == 'spa-mc':
        limiter = None
        if not args.no_limiter:
            limiter = spa_mc.LimiterConfig()
            if args.max_limit:
                limiter = spa_mc.LimiterConfig(initial_limit=args.max_limit, max_limit=args.max_limit)
            elif args.initial_limit or args.vegas or args.limiter:
                overrides = {}
                if args.limiter:
                    overrides['algorithm'] = args.limiter
                if args.initial_limit:
                    overrides['initial_limit'] = args.initial_limit
                if args.vegas:
                    overrides['algorithm'] = 'vegas'
                    overrides['alpha'], overrides['beta'] = map(float, args.vegas.split(','))
                limiter = spa_mc.LimiterConfig(**overrides)
        on_start = 'bench_app:stall_worker_zero' if args.noisy else None
        engine = spa_mc.Engine(
            'api_app:handle' if args.app == 'api' else 'bench_app:handle',
            workers=args.workers,
            park_on_steal=args.park,
            pin=not args.no_pin,
            adapt_interval=args.adapt_interval,
            routing=args.routing,
            limiter=limiter,
            on_start=on_start,
            shed_response=b'BUSY\n',
        )
        _, port = await engine.serve_tcp('127.0.0.1', 0, backlog=4096)
        announce(port)
        await wait_for_stdin_eof()
        active = engine.router_stats().active
        print(f'  spa-mc: {active.count(True)} of {len(active)} workers active at the end', file=sys.stderr)
        await engine.stop()
        return
    handler = app_handler()
    if args.mode == 'threads':
        asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=args.workers))
        handler = api_app.handle_threaded if args.app == 'api' else threaded_handle
    server = await asyncio.start_server(handler, '127.0.0.1', 0, backlog=4096)
    announce(server.sockets[0].getsockname()[1])
    await wait_for_stdin_eof()
    server.close()


def app_handler():
    return api_app.handle if os.environ.get('SPA_BENCH_APP') == 'api' else bench_app.handle


async def threaded_handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    n = int(await reader.readline())
    result = await asyncio.to_thread(bench_app.work, n)
    writer.write(f'{result}\n'.encode())
    await writer.drain()
    writer.close()


async def wait_for_stdin_eof() -> None:
    await asyncio.to_thread(sys.stdin.buffer.read)


def prefork(workers: int, noisy: bool = False) -> None:
    """N single-loop processes sharing one listening socket (the gunicorn-style baseline).

    With `noisy`, child 0 gets the same simulated noisy neighbour as spa-mc's worker 0.
    """
    listener = socket.create_server(('127.0.0.1', 0), backlog=4096)
    listener.setblocking(False)
    if sys.platform == 'win32':
        children = _spawn_windows_children(listener, workers, noisy)
    else:
        children = _fork_children(listener, workers, noisy)
    announce(listener.getsockname()[1])
    sys.stdin.buffer.read()
    for child in children:
        child.terminate()
    for child in children:
        child.join()


def _fork_children(listener: socket.socket, workers: int, noisy: bool) -> list:
    children = []
    for index in range(workers):
        pid = os.fork()
        if pid == 0:
            asyncio.run(child_loop(listener, stall=noisy and index == 0))
            os._exit(0)
        children.append(_ForkedChild(pid))
    return children


def _spawn_windows_children(listener: socket.socket, workers: int, noisy: bool) -> list:
    context = multiprocessing.get_context('spawn')
    children, pipes = [], []
    for index in range(workers):
        parent_end, child_end = context.Pipe()
        child = context.Process(target=windows_child, args=(child_end, noisy and index == 0))
        child.start()
        parent_end.send(listener.share(child.pid))
        children.append(child)
        pipes.append(parent_end)
    # Wait until every child serves before announcing READY. The caller then blocks reading stdin, and on Windows a
    # pending read on a pipe also blocks any process that queries it, which Python does while starting up:
    # children not yet started would hang until shutdown, leaving the first one to serve all the traffic.
    for child, pipe in zip(children, pipes):
        if not pipe.poll(60) or pipe.recv() != 'ready':
            raise RuntimeError(f'pre-fork child {child.pid} did not start')
    return children


def windows_child(pipe, stall: bool) -> None:
    listener = socket.fromshare(pipe.recv())
    listener.setblocking(False)
    # Not the default proactor loop: it registers the listener with this process's I/O completion port, and a socket
    # can belong to only one, so in every child but the first that fails (WinError 87) and its accept loop dies.
    # A selector loop accepts on readiness, so every child takes connections.
    asyncio.run(
        child_loop(listener, on_ready=lambda: pipe.send('ready'), stall=stall), loop_factory=asyncio.SelectorEventLoop
    )


async def child_loop(listener: socket.socket, on_ready=None, stall: bool = False) -> None:
    if stall:
        bench_app.stall_worker_zero(_WorkerZero)
    server = await asyncio.start_server(app_handler(), sock=listener)
    if on_ready:
        on_ready()
    await server.serve_forever()


class _WorkerZero:
    worker_id = 0


class _ForkedChild:
    def __init__(self, pid: int) -> None:
        self.pid = pid

    def terminate(self) -> None:
        os.kill(self.pid, signal.SIGTERM)

    def join(self) -> None:
        os.waitpid(self.pid, 0)


def restrict_to_cpus(mask: int) -> None:
    """Like a container CPU set: this process, and the processes and threads it starts, run only on these CPUs."""
    if hasattr(os, 'sched_setaffinity'):
        os.sched_setaffinity(0, {cpu for cpu in range(mask.bit_length()) if mask >> cpu & 1})
        return
    import ctypes

    kernel32 = ctypes.WinDLL('kernel32', use_last_error=True)
    kernel32.GetCurrentProcess.restype = ctypes.c_void_p
    kernel32.SetProcessAffinityMask.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
    if not kernel32.SetProcessAffinityMask(kernel32.GetCurrentProcess(), mask):
        raise ctypes.WinError(ctypes.get_last_error())


def announce(port: int) -> None:
    print(f'READY {port}', flush=True)


if __name__ == '__main__':
    main()
