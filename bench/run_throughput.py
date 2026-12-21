#!/usr/bin/env python3
"""Throughput and peak-memory benchmark for workloads W1-W4 (see docs/BENCHMARKS.md).

Runs every workload `--reps` times, interleaved (W1 W2 W3 W4, W1 W2 W3 W4, ...) so that
a slow period of the machine affects all workloads alike. Each run is a fresh
process reading a pre-generated file. Records raw results, a summary (median and
range) and a manifest of the machine and inputs.

Usage, from the `weir` directory, after `cargo build --release`:
    python -I bench/run_throughput.py --events 1000000 --reps 5

Standard library only. Peak memory: PeakWorkingSetSize via GetProcessMemoryInfo on
Windows, ru_maxrss via wait4 on Linux/macOS.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import platform
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CLOCK = "fixed:1798761600000"
WORKLOADS = {
    "W1": ("w1.toml", "clean"),
    "W2": ("w2.toml", "clean"),
    "W3": ("w3.toml", "clean"),
    "W4": ("w3.toml", "faulty"),
    # Experiment E1: watermark frequency (W2 with N = 1 and N = 1000 instead of 100).
    "E1-N1": ("w2_n1.toml", "clean"),
    "E1-N1000": ("w2_n1000.toml", "clean"),
}


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def cpu_name() -> str:
    if sys.platform == "win32":
        import winreg
        try:
            key = winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE,
                                 r"HARDWARE\DESCRIPTION\System\CentralProcessor\0")
            return winreg.QueryValueEx(key, "ProcessorNameString")[0].strip()
        except OSError:
            pass
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"


def total_memory_bytes() -> int | None:
    if sys.platform == "win32":
        import ctypes

        class MemoryStatus(ctypes.Structure):
            _fields_ = [("dwLength", ctypes.c_ulong), ("dwMemoryLoad", ctypes.c_ulong),
                        ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
                        ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
                        ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong),
                        ("ullAvailExtendedVirtual", ctypes.c_ulonglong)]
        status = MemoryStatus()
        status.dwLength = ctypes.sizeof(MemoryStatus)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            return int(status.ullTotalPhys)
        return None
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                return int(line.split()[1]) * 1024
    except OSError:
        pass
    return None


def run_measured(cmd: list[str]) -> tuple[int, float, int | None]:
    """Run a command; return (exit code, wall seconds, peak memory in bytes)."""
    start = time.perf_counter()
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes

        class Counters(ctypes.Structure):
            _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD),
                        ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
                        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
                        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                        ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t)]
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        code = proc.wait()
        wall = time.perf_counter() - start
        counters = Counters()
        counters.cb = ctypes.sizeof(Counters)
        # Popen keeps the process handle open after wait(), so the counters are still readable.
        ok = ctypes.windll.kernel32.K32GetProcessMemoryInfo(
            int(proc._handle), ctypes.byref(counters), counters.cb)
        return code, wall, int(counters.PeakWorkingSetSize) if ok else None
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    _, status, usage = os.wait4(proc.pid, 0)
    wall = time.perf_counter() - start
    proc.returncode = os.waitstatus_to_exitcode(status)
    scale = 1 if sys.platform == "darwin" else 1024  # ru_maxrss is bytes on macOS, KiB on Linux
    return proc.returncode, wall, usage.ru_maxrss * scale


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--events", type=int, default=1_000_000)
    parser.add_argument("--devices", type=int, default=1000)
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--workloads", default="W1,W2,W3,W4")
    parser.add_argument("--warmup-rounds", type=int, default=1,
                        help="unrecorded runs of every workload before measuring (the first run "
                             "after a build was 3x slower on Windows, presumably the virus scanner)")
    parser.add_argument("--binary", default=str(ROOT / "target" / "release" / "weir"))
    parser.add_argument("--out", default=None)
    args = parser.parse_args()

    binary = Path(args.binary)
    if not binary.exists() and binary.with_suffix(".exe").exists():
        binary = binary.with_suffix(".exe")
    stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    out = Path(args.out) if args.out else ROOT / "bench" / "results" / f"throughput-{stamp}"
    out.mkdir(parents=True, exist_ok=True)
    scratch = ROOT / "data" / "bench"
    scratch.mkdir(parents=True, exist_ok=True)
    workloads = [w.strip() for w in args.workloads.split(",")]

    inputs = {}
    for profile in sorted({WORKLOADS[w][1] for w in workloads}):
        path = scratch / f"{profile}-{args.events}-{args.devices}-{args.seed}.ndjson"
        if not path.exists():
            subprocess.run([str(binary), "gen", "--profile", profile, "--events", str(args.events),
                            "--devices", str(args.devices), "--seed", str(args.seed),
                            "--out", str(path)], check=True)
        inputs[profile] = path

    rustc = subprocess.run(["rustc", "-V"], capture_output=True, text=True).stdout.strip()
    manifest = {
        "started": dt.datetime.now().isoformat(timespec="seconds"),
        "os": platform.platform(),
        "cpu": cpu_name(),
        "logical_cpus": os.cpu_count(),
        "memory_bytes": total_memory_bytes(),
        "python": platform.python_version(),
        "rustc": rustc,
        "binary": str(binary.relative_to(ROOT)) if binary.is_relative_to(ROOT) else str(binary),
        "binary_sha256": sha256(binary),
        "events": args.events, "devices": args.devices, "seed": args.seed, "reps": args.reps,
        "inputs": {p: {"file": path.name, "bytes": path.stat().st_size, "sha256": sha256(path)}
                   for p, path in inputs.items()},
        "configs": {w: {"file": WORKLOADS[w][0],
                        "sha256": sha256(ROOT / "bench" / "configs" / WORKLOADS[w][0])}
                    for w in workloads},
        "warmup_rounds": args.warmup_rounds,
        "method": "fresh process per run; interleaved order; unrecorded warm-up rounds first; "
                  "wall time from Python perf_counter around the process and from the "
                  "engine's own metrics.json",
    }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")

    raw = []
    rounds = [("warmup", i) for i in range(1, args.warmup_rounds + 1)]
    rounds += [("measured", i) for i in range(1, args.reps + 1)]
    for kind, rep in rounds:
        for w in workloads:
            config_file, profile = WORKLOADS[w]
            run_dir = scratch / f"out-{w}"
            cmd = [str(binary), "run", "--config", str(ROOT / "bench" / "configs" / config_file),
                   "--input", str(inputs[profile]), "--out", str(run_dir), "--clock", CLOCK]
            code, wall, peak = run_measured(cmd)
            metrics = json.loads((run_dir / "metrics.json").read_text()) if code == 0 else {}
            if kind == "warmup":
                print(f"warm-up {rep} {w}: exit {code}, {wall:.3f} s (not recorded)", flush=True)
                continue
            record = {
                "workload": w, "rep": rep, "exit_code": code,
                "process_wall_s": round(wall, 4),
                "engine_wall_ms": metrics.get("wall_time_ms"),
                "lines_in": (metrics.get("source") or {}).get("lines"),
                "peak_working_set_bytes": peak,
                "edges": metrics.get("edges"),
                "state": metrics.get("state"),
            }
            raw.append(record)
            lines_per_s = record["lines_in"] / wall if record["lines_in"] else None
            print(f"rep {rep} {w}: exit {code}, {wall:.3f} s, "
                  f"{lines_per_s:,.0f} lines/s, peak {peak / 2**20 if peak else 0:.1f} MiB",
                  flush=True)
    with (out / "raw.jsonl").open("w") as f:
        for r in raw:
            f.write(json.dumps(r) + "\n")

    summary = {}
    for w in workloads:
        runs = [r for r in raw if r["workload"] == w and r["exit_code"] == 0]
        if not runs:
            continue
        rates = [r["lines_in"] / r["process_wall_s"] for r in runs]
        engine_rates = [r["lines_in"] / (r["engine_wall_ms"] / 1000) for r in runs]
        peaks = [r["peak_working_set_bytes"] for r in runs if r["peak_working_set_bytes"]]
        summary[w] = {
            "runs": len(runs),
            "lines_in": runs[0]["lines_in"],
            "process_lines_per_s": {"median": statistics.median(rates), "min": min(rates), "max": max(rates)},
            "engine_lines_per_s": {"median": statistics.median(engine_rates),
                                   "min": min(engine_rates), "max": max(engine_rates)},
            "peak_working_set_mib": {"median": statistics.median(peaks) / 2**20,
                                     "min": min(peaks) / 2**20, "max": max(peaks) / 2**20} if peaks else None,
        }
    (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"\nresults in {out}")
    print("| Workload | Lines | Throughput, median (min-max), lines/s | Peak working set, median MiB |")
    print("|---|---|---|---|")
    for w, s in summary.items():
        p = s["process_lines_per_s"]
        mem = s["peak_working_set_mib"]["median"] if s["peak_working_set_mib"] else float("nan")
        print(f"| {w} | {s['lines_in']:,} | {p['median']:,.0f} ({p['min']:,.0f}-{p['max']:,.0f}) | {mem:.1f} |")
    return 0 if all(r["exit_code"] == 0 for r in raw) else 1


if __name__ == "__main__":
    sys.exit(main())
