#!/usr/bin/env python3
"""Open-loop latency benchmark for W1 at several fixed input rates.

Wraps `weir bench-latency` (see crates/weir-telemetry/src/latency.rs for what is
measured). For each rate it runs `--reps` times and keeps every raw report.

Usage, from the `weir` directory, after `cargo build --release`:
    python -I bench/run_latency.py --rates 10000,50000,100000,200000 --reps 3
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
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rates", default="10000,50000,100000,200000")
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--duration-s", type=int, default=10)
    parser.add_argument("--warmup-s", type=int, default=2)
    parser.add_argument("--config", default=str(ROOT / "bench" / "configs" / "w1.toml"))
    parser.add_argument("--binary", default=str(ROOT / "target" / "release" / "weir"))
    parser.add_argument("--out", default=None)
    args = parser.parse_args()

    binary = Path(args.binary).resolve()
    if not binary.exists() and binary.with_suffix(".exe").exists():
        binary = binary.with_suffix(".exe")
    stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    out = Path(args.out) if args.out else ROOT / "bench" / "results" / f"latency-{stamp}"
    out.mkdir(parents=True, exist_ok=True)
    manifest = {
        "started": dt.datetime.now().isoformat(timespec="seconds"),
        "os": platform.platform(),
        "processor": platform.processor(),
        "logical_cpus": os.cpu_count(),
        "python": platform.python_version(),
        "rustc": subprocess.run(["rustc", "-V"], capture_output=True, text=True).stdout.strip(),
        "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "config_sha256": hashlib.sha256(Path(args.config).read_bytes()).hexdigest(),
        "rates": args.rates, "reps": args.reps,
        "duration_s": args.duration_s, "warmup_s": args.warmup_s,
    }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    reports = []
    for rep in range(1, args.reps + 1):
        for rate in [int(r) for r in args.rates.split(",")]:
            run_dir = ROOT / "data" / "bench" / f"latency-{rate}"
            result = subprocess.run(
                [str(binary), "bench-latency", "--config", args.config, "--rate", str(rate),
                 "--duration-s", str(args.duration_s), "--warmup-s", str(args.warmup_s),
                 "--out", str(run_dir)],
                capture_output=True, text=True)
            if result.returncode != 0:
                print(f"rate {rate}: failed\n{result.stderr}", file=sys.stderr)
                return 1
            report = json.loads(result.stdout)
            report["rep"] = rep
            reports.append(report)
            print(f"rep {rep} rate {rate:>7}/s: p50 {report['p50_us']:9.1f} us  p99 {report['p99_us']:9.1f} us  "
                  f"p99.9 {report['p999_us']:9.1f} us  max {report['max_us']:9.1f} us  "
                  f"kept up: {report['generator_kept_up']}", flush=True)
    with (out / "raw.jsonl").open("w") as f:
        for r in reports:
            f.write(json.dumps(r) + "\n")
    print("\n| Rate (records/s) | p50 µs | p99 µs | p99.9 µs | max µs | Generator kept up |")
    print("|---|---|---|---|---|---|")
    for rate in sorted({r["rate_per_s"] for r in reports}):
        runs = [r for r in reports if r["rate_per_s"] == rate]
        med = lambda k: statistics.median(r[k] for r in runs)  # noqa: E731
        kept = sum(r["generator_kept_up"] for r in runs)
        print(f"| {rate:,} | {med('p50_us'):.0f} | {med('p99_us'):.0f} | {med('p999_us'):.0f} | "
              f"{med('max_us'):.0f} | {kept}/{len(runs)} |")
    print(f"\nmedian over {args.reps} runs per rate; raw reports in {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
