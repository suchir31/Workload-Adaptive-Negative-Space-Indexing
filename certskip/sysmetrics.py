"""Portable macOS and Linux storage I/O, memory, and cache-control helpers."""
from dataclasses import dataclass
import os
from pathlib import Path
import platform
import subprocess
import sys

from . import _native


@dataclass(frozen=True)
class IOSnapshot:
    physical_read_bytes: int
    physical_write_bytes: int
    logical_read_bytes: int
    logical_write_bytes: int
    pageins: int
    phys_footprint_bytes: int
    peak_rss_bytes: int
    physical_read_supported: bool
    logical_read_supported: bool


def capture_io() -> IOSnapshot:
    raw = _native.io_counters()
    return IOSnapshot(
        physical_read_bytes=int(raw["physical_read_bytes"]),
        physical_write_bytes=int(raw["physical_write_bytes"]),
        logical_read_bytes=int(raw["logical_read_bytes"]),
        logical_write_bytes=int(raw["logical_write_bytes"]),
        pageins=int(raw["pageins"]),
        phys_footprint_bytes=int(raw["phys_footprint_bytes"]),
        peak_rss_bytes=int(raw["peak_rss_bytes"]),
        physical_read_supported=bool(raw["physical_read_supported"]),
        logical_read_supported=bool(raw["logical_read_supported"]),
    )


def delta_io(before: IOSnapshot, after: IOSnapshot) -> dict:
    return {
        "physical_read_bytes": max(0, after.physical_read_bytes - before.physical_read_bytes),
        "physical_write_bytes": max(0, after.physical_write_bytes - before.physical_write_bytes),
        "logical_read_bytes": max(0, after.logical_read_bytes - before.logical_read_bytes),
        "logical_write_bytes": max(0, after.logical_write_bytes - before.logical_write_bytes),
        "pageins": max(0, after.pageins - before.pageins),
        "peak_rss_bytes": max(before.peak_rss_bytes, after.peak_rss_bytes),
        "phys_footprint_bytes": after.phys_footprint_bytes,
        "physical_read_supported": after.physical_read_supported,
        "logical_read_supported": after.logical_read_supported,
    }


def try_drop_linux_page_cache() -> dict:
    """Attempt controlled Linux page-cache eviction when running with sufficient privileges.

    Never fakes cold storage: explicitly reports whether /proc/sys/vm/drop_caches succeeded.
    """
    if sys.platform != "linux":
        return {"supported": False, "dropped": False, "method": "unsupported_platform",
                "reason": f"Platform {sys.platform} does not expose /proc/sys/vm/drop_caches"}
    drop_path = Path("/proc/sys/vm/drop_caches")
    if not drop_path.exists():
        return {"supported": False, "dropped": False, "method": "missing_procfs",
                "reason": "/proc/sys/vm/drop_caches not found"}
    try:
        os.sync()
        drop_path.write_text("3\n")
        return {"supported": True, "dropped": True, "method": "verified_linux_drop_caches",
                "reason": "sync + echo 3 > /proc/sys/vm/drop_caches succeeded"}
    except OSError as exc:
        return {"supported": False, "dropped": False, "method": "unprivileged_linux",
                "reason": str(exc)}


def apply_fd_cache_hint(fd: int) -> dict:
    """Request OS cache bypass/eviction hint on a file descriptor."""
    ok = _native.set_nocache(fd)
    if sys.platform == "darwin":
        return {"applied": bool(ok), "label": "os_cache_bypass_hint_f_nocache",
                "is_verified_cold_storage": False}
    if sys.platform == "linux":
        return {"applied": bool(ok), "label": "os_cache_bypass_hint_fadvise_dontneed",
                "is_verified_cold_storage": False}
    return {"applied": False, "label": "unsupported", "is_verified_cold_storage": False}


def platform_capabilities() -> dict:
    info = {
        "platform": sys.platform,
        "platform_detail": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "io_counters": _native.io_counters(),
    }
    if sys.platform == "darwin":
        try:
            mem = int(subprocess.check_output(["sysctl", "-n", "hw.memsize"]).decode().strip())
            info["total_ram_bytes"] = mem
        except Exception:
            pass
        info["cache_control_note"] = (
            "macOS supports F_NOCACHE on adapter file descriptors as an OS cache-bypass hint "
            "(not verified cold storage); native DuckDB opens files internally without F_NOCACHE."
        )
    elif sys.platform == "linux":
        info["drop_caches_writable"] = os.access("/proc/sys/vm/drop_caches", os.W_OK)
        info["cache_control_note"] = (
            "Linux supports /proc/self/io read_bytes (physical) and rchar (logical), "
            "posix_fadvise(POSIX_FADV_DONTNEED) hints, and /proc/sys/vm/drop_caches when privileged."
        )
    return info
