#!/usr/bin/env python3
"""Compare engine outputs with oracle outputs using the policy in docs/SEMANTICS.md §13.

Usage:
    python -I compare.py ENGINE_DIR ORACLE_DIR

Exit code 0 if every file matches, 1 otherwise (with a short report on stdout).
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

# §13: each JSON Lines file and its sort key.
JSONL_FILES = {
    "windows.jsonl": ("window", "device_id", "sensor", "start_ms"),
    "late.jsonl": ("line",),
    "dead_letters.jsonl": ("line",),
    "duplicates.jsonl": ("line",),
    "alerts.jsonl": ("rule", "window", "device_id", "sensor", "start_ms"),
    "device_summary.jsonl": ("device_id",),
}
ACCOUNTING_FILE = "accounting.json"
DEAD_LETTER_FIELDS = ("line", "offset", "reason")  # §13: `raw` is not compared
MAX_SHOWN = 10


class FileProblem(Exception):
    """A file is missing or unreadable; that is an error, not a difference."""


def _reject_constant(token: str):
    raise ValueError(f"{token} is not JSON")


def parse_json(text: str):
    return json.loads(text, parse_constant=_reject_constant)


def canonical(value):
    """Hashable form of a parsed JSON value. Two values are equal under §13 exactly when
    their canonical forms are equal: same JSON type (so 1, 1.0 and true all differ) and
    floats equal bit for bit (float.hex() also tells -0.0 from 0.0)."""
    if value is None:
        return ("null",)
    if type(value) is bool:
        return ("bool", value)
    if type(value) is int:
        return ("int", value)
    if type(value) is float:
        return ("float", value.hex())
    if type(value) is str:
        return ("str", value)
    if type(value) is list:
        return ("array", tuple(canonical(v) for v in value))
    if type(value) is dict:
        return ("object", tuple(sorted((k, canonical(v)) for k, v in value.items())))
    raise TypeError(f"not a JSON value: {value!r}")


def sort_key(record: dict, keys: tuple) -> tuple:
    """Sort key that never fails, even on missing fields or unexpected types."""
    parts = []
    for key in keys:
        value = record.get(key)
        if key not in record:
            parts.append((3, ""))
        elif type(value) in (int, float):
            parts.append((0, value))
        elif type(value) is str:
            parts.append((1, value))
        else:
            parts.append((2, json.dumps(value, sort_keys=True)))
    return tuple(parts)


def show(record) -> str:
    text = json.dumps(record, sort_keys=True)  # ASCII only, safe on any console
    return text if len(text) <= 300 else text[:297] + "..."


def read_jsonl(path: Path) -> list:
    text = path.read_text(encoding="utf-8")
    lines = text.split("\n")
    if lines[-1] == "":  # the final LF does not start another record
        lines.pop()
    records = []
    for number, line in enumerate(lines, start=1):
        try:
            record = parse_json(line)
        except ValueError as e:
            raise FileProblem(f"{path}: line {number} is not valid JSON ({e})") from None
        if type(record) is not dict:
            raise FileProblem(f"{path}: line {number} is not a JSON object")
        records.append(record)
    return records


def read_both(name: str, engine_dir: Path, oracle_dir: Path, reader):
    """Read one file from each side. A missing file is an error on either side;
    an empty file and a missing file are not equivalent."""
    paths = {"engine": engine_dir / name, "oracle": oracle_dir / name}
    missing = [side for side, p in paths.items() if not p.is_file()]
    if missing:
        notes = []
        for side in missing:
            other = "oracle" if side == "engine" else "engine"
            empty = paths[other].is_file() and paths[other].stat().st_size == 0
            notes.append(f"missing in {side} dir"
                         + (f" ({other} has an empty file; empty is not the same as missing)"
                            if empty else ""))
        raise FileProblem("; ".join(notes))
    try:
        return reader(paths["engine"]), reader(paths["oracle"])
    except (OSError, UnicodeDecodeError) as e:
        raise FileProblem(str(e)) from None


def compare_jsonl(name: str, engine_dir: Path, oracle_dir: Path) -> tuple[bool, list]:
    keys = JSONL_FILES[name]
    engine, oracle = read_both(name, engine_dir, oracle_dir, read_jsonl)
    if name == "dead_letters.jsonl":
        project = lambda r: {k: r[k] for k in DEAD_LETTER_FIELDS if k in r}  # noqa: E731
        engine, oracle = [project(r) for r in engine], [project(r) for r in oracle]

    def count(records):
        counter, example = Counter(), {}
        for record in records:
            c = canonical(record)
            counter[c] += 1
            example.setdefault(c, record)
        return counter, example

    (e_count, e_example), (o_count, o_example) = count(engine), count(oracle)
    only_engine, only_oracle = e_count - o_count, o_count - e_count  # multiset difference
    head = f"{name}: engine {len(engine)} records, oracle {len(oracle)} records"
    if not only_engine and not only_oracle:
        return True, [head + " - OK"]
    diffs = [(sort_key(e_example[c], keys), "engine only", e_example[c], n)
             for c, n in only_engine.items()]
    diffs += [(sort_key(o_example[c], keys), "oracle only", o_example[c], n)
              for c, n in only_oracle.items()]
    diffs.sort(key=lambda d: (d[0], d[1]))  # by §13 sort key, engine before oracle
    lines = [head + f" - MISMATCH ({sum(only_engine.values())} only in engine, "
                    f"{sum(only_oracle.values())} only in oracle)"]
    for _, side, record, n in diffs[:MAX_SHOWN]:
        lines.append(f"    {side}{f' (x{n})' if n > 1 else ''}: {show(record)}")
    if len(diffs) > MAX_SHOWN:
        lines.append(f"    ... {len(diffs) - MAX_SHOWN} more differing records not shown")
    return False, lines


def read_object(path: Path) -> dict:
    try:
        value = parse_json(path.read_text(encoding="utf-8"))
    except ValueError as e:
        raise FileProblem(f"{path}: not valid JSON ({e})") from None
    if type(value) is not dict:
        raise FileProblem(f"{path}: not a JSON object")
    return value


def compare_accounting(engine_dir: Path, oracle_dir: Path) -> tuple[bool, list]:
    engine, oracle = read_both(ACCOUNTING_FILE, engine_dir, oracle_dir, read_object)
    diffs = []
    for key in sorted(set(engine) | set(oracle)):
        if key not in engine or key not in oracle:
            side = "engine" if key not in engine else "oracle"
            diffs.append(f"{key}: missing in {side}")
        elif canonical(engine[key]) != canonical(oracle[key]):
            e, o = engine[key], oracle[key]
            if type(e) is dict and type(o) is dict:  # e.g. invalid_by_reason
                for sub in sorted(set(e) | set(o)):
                    if sub not in e or sub not in o or canonical(e[sub]) != canonical(o[sub]):
                        diffs.append(f"{key}.{sub}: engine {show(e.get(sub, '<missing>'))}, "
                                     f"oracle {show(o.get(sub, '<missing>'))}")
            else:
                diffs.append(f"{key}: engine {show(e)}, oracle {show(o)}")
    if not diffs:
        return True, [f"{ACCOUNTING_FILE}: OK"]
    return False, [f"{ACCOUNTING_FILE}: MISMATCH"] + ["    " + d for d in diffs]


def compare_dirs(engine_dir: Path, oracle_dir: Path) -> tuple[bool, list]:
    """Compare all seven files; return (everything matches, report lines)."""
    all_ok, report = True, []
    for name in [*JSONL_FILES, ACCOUNTING_FILE]:
        try:
            if name == ACCOUNTING_FILE:
                ok, lines = compare_accounting(engine_dir, oracle_dir)
            else:
                ok, lines = compare_jsonl(name, engine_dir, oracle_dir)
        except FileProblem as e:
            ok, lines = False, [f"{name}: ERROR - {e}"]
        all_ok = all_ok and ok
        report.extend(lines)
    report.append("RESULT: all outputs match" if all_ok else "RESULT: outputs differ")
    return all_ok, report


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Compare engine and oracle outputs (§13)")
    parser.add_argument("engine_dir", type=Path)
    parser.add_argument("oracle_dir", type=Path)
    args = parser.parse_args(argv)
    sys.stdout.reconfigure(errors="backslashreplace")  # never crash on a Windows console
    ok, report = compare_dirs(args.engine_dir, args.oracle_dir)
    print("\n".join(report))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
