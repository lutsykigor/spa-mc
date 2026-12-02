"""CPU discovery and per-thread pinning (Linux affinity, Windows ideal processor; macOS has no thread-affinity API)."""

from __future__ import annotations

import ctypes
import math
import os
import sys
from pathlib import Path

# A Windows affinity mask covers one processor group (at most 64 logical CPUs).
WINDOWS_GROUP_SIZE = 64


def available_cpus() -> list[int]:
    """The logical CPUs this process may run on."""
    if hasattr(os, 'sched_getaffinity'):
        return sorted(os.sched_getaffinity(0))
    if sys.platform == 'win32':
        # The affinity mask names the CPUs; a count alone would wrongly assume they are 0..n-1.
        cpus = _windows_process_affinity()
        if cpus:
            return cpus
        return list(range(min(os.process_cpu_count() or 1, WINDOWS_GROUP_SIZE)))
    return list(range(os.process_cpu_count() or 1))


def _windows_process_affinity() -> list[int]:
    """The CPUs in this process's affinity mask (processor group 0); empty if it cannot be read."""
    kernel32 = ctypes.WinDLL('kernel32', use_last_error=True)
    kernel32.GetCurrentProcess.restype = ctypes.c_void_p
    kernel32.GetProcessAffinityMask.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_size_t),
        ctypes.POINTER(ctypes.c_size_t),
    ]
    kernel32.GetProcessAffinityMask.restype = ctypes.c_int
    process_mask, system_mask = ctypes.c_size_t(0), ctypes.c_size_t(0)
    if not kernel32.GetProcessAffinityMask(
        kernel32.GetCurrentProcess(), ctypes.byref(process_mask), ctypes.byref(system_mask)
    ):
        return []
    return [cpu for cpu in range(WINDOWS_GROUP_SIZE) if process_mask.value >> cpu & 1]


def physical_cpus() -> list[int]:
    """One logical CPU per physical core (SMT siblings collapsed) on Linux and Windows; else all CPUs."""
    cpus = available_cpus()
    if sys.platform == 'win32':
        return _windows_physical_cpus(cpus)
    if not sys.platform.startswith('linux'):
        return cpus
    chosen, seen = [], set()
    for cpu in cpus:
        siblings = Path(f'/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list')
        try:
            key = siblings.read_text().strip()
        except OSError:
            key = str(cpu)
        if key not in seen:
            seen.add(key)
            chosen.append(cpu)
    return chosen


def cpu_budget() -> list[int]:
    """The CPUs workers should use: one per physical core, no more than the container's CPU quota allows."""
    cpus = physical_cpus()
    quota = cpu_quota()
    if quota is not None:
        cpus = cpus[: max(1, math.ceil(quota))]
    return cpus


_RELATION_PROCESSOR_CORE = 0


def _windows_physical_cpus(cpus: list[int]) -> list[int]:
    """The lowest allowed logical CPU of each physical core in processor group 0; `cpus` unchanged if unknown."""
    kernel32 = ctypes.WinDLL('kernel32', use_last_error=True)
    query = kernel32.GetLogicalProcessorInformationEx
    query.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint32)]
    query.restype = ctypes.c_int
    size = ctypes.c_uint32(0)
    query(_RELATION_PROCESSOR_CORE, None, ctypes.byref(size))
    buffer = ctypes.create_string_buffer(size.value)
    if not size.value or not query(_RELATION_PROCESSOR_CORE, buffer, ctypes.byref(size)):
        return cpus
    allowed = set(cpus)
    chosen = []
    offset = 0
    # SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX: Relationship, Size, then PROCESSOR_RELATIONSHIP whose first
    # GROUP_AFFINITY (Mask, Group) starts 32 bytes in.
    while offset < size.value:
        record_size = int.from_bytes(buffer.raw[offset + 4 : offset + 8], 'little')
        mask = int.from_bytes(buffer.raw[offset + 32 : offset + 40], 'little')
        group = int.from_bytes(buffer.raw[offset + 40 : offset + 42], 'little')
        if group == 0:
            core = [cpu for cpu in range(WINDOWS_GROUP_SIZE) if mask >> cpu & 1 and cpu in allowed]
            if core:
                chosen.append(core[0])
        offset += record_size or size.value
    return sorted(chosen) or cpus


CGROUP_ROOT = Path('/sys/fs/cgroup')
PROC_CGROUP = Path('/proc/self/cgroup')


def cpu_quota(cgroup_root: Path = CGROUP_ROOT, proc_cgroup: Path = PROC_CGROUP) -> float | None:
    """CPUs' worth of time the process's cgroup allows (v2 `cpu.max` or v1 CFS quota); None when unlimited or unknown.

    Python's own CPU counts ignore this, so a container limited to 2 CPUs on a 64-core host otherwise looks like 64.
    """
    try:
        entries = proc_cgroup.read_text().splitlines()
    except OSError:
        return None
    limits = []
    for entry in entries:
        hierarchy, controllers, path = entry.split(':', 2)
        if hierarchy == '0':
            limits += _cgroup_v2_limits(cgroup_root, path)
        elif 'cpu' in controllers.split(','):
            limits += _cgroup_v1_limits(cgroup_root / controllers, path)
    return min(limits) if limits else None


def _cgroup_v2_limits(root: Path, path: str) -> list[float]:
    limits = []
    for directory in _cgroup_dirs(root, path):
        try:
            quota, period = (directory / 'cpu.max').read_text().split()
        except OSError, ValueError:
            continue
        if quota != 'max':
            limits.append(int(quota) / int(period))
    return limits


def _cgroup_v1_limits(root: Path, path: str) -> list[float]:
    limits = []
    for directory in _cgroup_dirs(root, path):
        try:
            quota = int((directory / 'cpu.cfs_quota_us').read_text())
            period = int((directory / 'cpu.cfs_period_us').read_text())
        except OSError, ValueError:
            continue
        if quota > 0 and period > 0:
            limits.append(quota / period)
    return limits


def _cgroup_dirs(root: Path, path: str) -> list[Path]:
    """The process's cgroup and its ancestors; a limit set on any of them applies."""
    directory = root / path.lstrip('/')
    if not directory.is_dir():
        # Inside a container the host-side path is not mounted; the container's own cgroup is the root.
        return [root]
    dirs = [directory]
    while directory != root and root in directory.parents:
        directory = directory.parent
        dirs.append(directory)
    return dirs


def pin_current_thread(cpu: int) -> bool:
    """Bind the calling OS thread to `cpu`. Returns False where the OS has no such API (macOS).

    On Windows this sets the thread's *ideal processor*, a placement hint, rather than restricting it to the CPU.
    A worker restricted to one CPU (by an affinity mask or a CPU Set) cannot move when a higher-priority thread takes
    that CPU, such as the main interpreter's acceptor after an I/O priority boost; measured on a hybrid laptop CPU,
    such workers stalled for 0.3-2.5 s under load, while with the hint they stayed under 5 ms of loop lag.
    """
    if hasattr(os, 'sched_setaffinity'):
        # On Linux pid 0 means the calling thread, not the whole process.
        os.sched_setaffinity(0, {cpu})
        return True
    if sys.platform == 'win32':
        kernel32 = _kernel32()
        if kernel32.SetThreadIdealProcessor(kernel32.GetCurrentThread(), cpu) == _WINDOWS_FAILED:
            raise ctypes.WinError(ctypes.get_last_error())
        return True
    return False


def current_thread_cpus() -> set[int] | None:
    """The CPUs the calling thread is bound to: its affinity on Linux, its ideal processor on Windows."""
    if hasattr(os, 'sched_getaffinity'):
        return os.sched_getaffinity(0)
    if sys.platform == 'win32':
        kernel32 = _kernel32()
        number = _ProcessorNumber()
        if not kernel32.GetThreadIdealProcessorEx(kernel32.GetCurrentThread(), ctypes.byref(number)):
            raise ctypes.WinError(ctypes.get_last_error())
        return {number.Number}
    return None


_WINDOWS_FAILED = 0xFFFFFFFF


class _ProcessorNumber(ctypes.Structure):
    _fields_ = [('Group', ctypes.c_uint16), ('Number', ctypes.c_uint8), ('Reserved', ctypes.c_uint8)]


def _kernel32() -> ctypes.WinDLL:
    kernel32 = ctypes.WinDLL('kernel32', use_last_error=True)
    kernel32.GetCurrentThread.restype = ctypes.c_void_p
    kernel32.SetThreadIdealProcessor.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
    kernel32.SetThreadIdealProcessor.restype = ctypes.c_uint32
    kernel32.GetThreadIdealProcessorEx.argtypes = [ctypes.c_void_p, ctypes.POINTER(_ProcessorNumber)]
    kernel32.GetThreadIdealProcessorEx.restype = ctypes.c_int
    return kernel32
