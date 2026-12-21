#!/usr/bin/env python3
"""Differential test: engine vs oracle over many generated inputs.

For every (config, profile, seed) it generates an input with `weir gen`, runs the
engine and the oracle with the same fixed clock, and compares the outputs with
oracle/compare.py (docs/SEMANTICS.md §13).

Usage (from the `weir` directory, after `cargo build --release`):
    python -I tools/oracle_matrix.py --seeds 50 --events 4000 --devices 25

Exit code 0 if every comparison matched. A summary is written to
data/oracle_matrix/summary.json; the folders of failing cases are kept.
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import time
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CLOCK_MS = 1_798_761_600_000  # 2027-01-01: later than all generated data
CONFIGS = ["oracle_a", "oracle_b", "oracle_c"]
PROFILES = ["clean", "disorder", "faulty"]


def run(cmd: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--seeds", type=int, default=50)
    parser.add_argument("--first-seed", type=int, default=1)
    parser.add_argument("--events", type=int, default=4000)
    parser.add_argument("--devices", type=int, default=25)
    parser.add_argument("--binary", default=str(ROOT / "target" / "release" / "weir"))
    args = parser.parse_args()

    work = ROOT / "data" / "oracle_matrix"
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    cases, failures = [], []
    started = time.perf_counter()
    for config in CONFIGS:
        config_path = ROOT / "tests" / "configs" / f"{config}.toml"
        max_line = tomllib.loads(config_path.read_text())["pipeline"]["max_line_bytes"]
        for profile in PROFILES:
            for seed in range(args.first_seed, args.first_seed + args.seeds):
                case = work / f"{config}-{profile}-{seed}"
                case.mkdir()
                data = case / "input.ndjson"
                steps = [
                    [args.binary, "gen", "--profile", profile, "--seed", str(seed),
                     "--events", str(args.events), "--devices", str(args.devices),
                     "--max-line-bytes", str(max_line), "--out", str(data)],
                    [args.binary, "run", "--config", str(config_path), "--input", str(data),
                     "--out", str(case / "engine"), "--clock", f"fixed:{CLOCK_MS}"],
                    [sys.executable, "-I", str(ROOT / "oracle" / "weir_oracle.py"),
                     "--input", str(data), "--config", str(config_path),
                     "--clock-ms", str(CLOCK_MS), "--out", str(case / "oracle")],
                    [sys.executable, "-I", str(ROOT / "oracle" / "compare.py"),
                     str(case / "engine"), str(case / "oracle")],
                ]
                outcome = "match"
                for step in steps:
                    result = run(step)
                    if result.returncode != 0:
                        outcome = "mismatch" if step is steps[-1] else f"step failed: {step[1]}"
                        (case / "failure.txt").write_text(
                            " ".join(step) + "\n\n" + result.stdout + result.stderr)
                        break
                accounting = {}
                if (case / "engine" / "accounting.json").exists():
                    accounting = json.loads((case / "engine" / "accounting.json").read_text())
                cases.append({"config": config, "profile": profile, "seed": seed,
                              "outcome": outcome,
                              "lines_in": accounting.get("lines_in"),
                              "fully_late": accounting.get("fully_late"),
                              "partially_late": accounting.get("partially_late"),
                              "duplicates": accounting.get("duplicates"),
                              "invalid": accounting.get("invalid"),
                              "windows_emitted": accounting.get("windows_emitted"),
                              "alerts_emitted": accounting.get("alerts_emitted")})
                if outcome == "match":
                    shutil.rmtree(case)
                else:
                    failures.append(case.name)
                    print(f"FAIL {case.name}: {outcome}", flush=True)
    elapsed = time.perf_counter() - started
    summary = {"cases": len(cases), "matched": len(cases) - len(failures),
               "failures": failures, "seconds": round(elapsed, 1),
               "events_per_case": args.events, "devices": args.devices,
               "results": cases}
    (work / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    totals = {k: sum((c[k] or 0) for c in cases) for k in
              ("lines_in", "fully_late", "partially_late", "duplicates", "invalid",
               "windows_emitted", "alerts_emitted")}
    print(f"{summary['matched']}/{summary['cases']} cases matched in {elapsed:.0f} s; totals {totals}")
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
