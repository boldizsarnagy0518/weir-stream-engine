#!/usr/bin/env python3
"""Weir oracle: an independent reference implementation of docs/SEMANTICS.md (v0.3).

It was written from docs/SEMANTICS.md (v0.1) alone, without reading the engine's
source, so that it cannot share the engine's bugs. The v0.2 changes (marked "v0.2"
below) settle gaps the first pass reported; the v0.3 change is the third accounting
equation in `Oracle.finish`. See README.md. It favours clarity over speed and uses
only the Python standard library. "§n" in comments refers to a SEMANTICS.md section.

Usage:
    python -I weir_oracle.py --input FILE --config TOML --clock-ms MS --out DIR
"""

from __future__ import annotations

import argparse
import heapq
import json
import math
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path

I64_MIN = -(2**63)  # also the initial watermark, "minus infinity" (§5)
I64_MAX = 2**63 - 1
U64_MAX = 2**64 - 1
MAX_EVENT_TIME_MS = 4_102_444_800_000  # 2100-01-01T00:00:00Z (§3 rule 10)

# §3: the twelve dead-letter reasons, in the order the checks run.
REASONS = (
    "line_too_long", "invalid_utf8", "malformed_json", "unsupported_schema_version",
    "schema_mismatch", "empty_device_id", "unknown_sensor", "unit_mismatch",
    "out_of_range", "timestamp_out_of_range", "future_timestamp", "key_budget",
)

# §3 sensor table: canonical unit (v2 only) and the inclusive valid range.
SENSORS = {
    "pressure": ("bar", 0.0, 400.0),
    "temperature": ("celsius", -40.0, 200.0),
    "vibration": ("mm_s", 0.0, 50.0),
    "flow": ("l_min", 0.0, 500.0),
}
QUALITIES = ("good", "uncertain", "bad")


# ----------------------------------------------------------------- configuration (§14)

class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class WindowSpec:
    name: str
    size: int
    slide: int  # a tumbling window has slide == size (§6)


@dataclass(frozen=True)
class AlertRule:
    name: str
    window: str
    sensor: str
    metric: str  # "mean", "min" or "max"
    direction: str  # "above" or "below"
    threshold: float


@dataclass(frozen=True)
class Config:
    max_line_bytes: int
    out_of_orderness: int  # B
    allowed_lateness: int  # L
    watermark_every_n: int  # N
    max_future_skew: int
    dedup_horizon: int  # H
    max_keys: int
    stuck_min_samples: int
    windows: tuple[WindowSpec, ...]
    alerts: tuple[AlertRule, ...]


def _int(table: dict, path: str, minimum: int | None = None) -> int:
    section, key = path.split(".")
    value = table.get(section, {}).get(key)
    if type(value) is not int:
        raise ConfigError(f"{path} must be an integer (got {value!r})")
    if minimum is not None and value < minimum:
        raise ConfigError(f"{path} must be >= {minimum}")
    return value


def _field(entry: dict, key: str, kind: type, where: str):
    value = entry.get(key)
    if type(value) is not kind:
        raise ConfigError(f"{where}.{key} must be a {kind.__name__} (got {value!r})")
    return value


def config_from_dict(raw: dict) -> Config:
    """Build a Config from parsed TOML. Only the keys listed in §14 are read."""
    windows = []
    for i, w in enumerate(raw.get("windows", [])):
        where = f"windows[{i}]"
        name = _field(w, "name", str, where)
        kind = _field(w, "kind", str, where)
        size = _field(w, "size_ms", int, where)
        if kind == "tumbling":
            slide = size  # slide_ms, if present, is ignored for tumbling windows
        elif kind == "sliding":
            slide = _field(w, "slide_ms", int, where)
        else:
            raise ConfigError(f"{where}.kind must be 'tumbling' or 'sliding'")
        if size < 1 or slide < 1:
            raise ConfigError(f"{where}: size_ms and slide_ms must be >= 1")
        windows.append(WindowSpec(name, size, slide))

    alerts = []
    for i, a in enumerate(raw.get("alerts", [])):
        where = f"alerts[{i}]"
        metric = _field(a, "metric", str, where)
        if metric not in ("mean", "min", "max"):
            raise ConfigError(f"{where}.metric must be mean, min or max")
        present = [d for d in ("above", "below") if d in a]
        if len(present) != 1:
            raise ConfigError(f"{where} needs exactly one of 'above' or 'below'")
        threshold = a[present[0]]
        if type(threshold) not in (int, float):
            raise ConfigError(f"{where}.{present[0]} must be a number")
        alerts.append(AlertRule(
            name=_field(a, "name", str, where), window=_field(a, "window", str, where),
            sensor=_field(a, "sensor", str, where), metric=metric,
            direction=present[0], threshold=float(threshold)))

    return Config(
        max_line_bytes=_int(raw, "pipeline.max_line_bytes", 0),
        out_of_orderness=_int(raw, "time.max_out_of_orderness_ms"),
        allowed_lateness=_int(raw, "time.allowed_lateness_ms"),
        watermark_every_n=_int(raw, "time.watermark_every_n_records", 1),
        max_future_skew=_int(raw, "time.max_future_skew_ms"),
        dedup_horizon=_int(raw, "dedup.horizon_ms"),
        max_keys=_int(raw, "limits.max_keys", 0),
        stuck_min_samples=_int(raw, "dq.stuck_min_samples"),
        windows=tuple(windows),
        alerts=tuple(alerts),
    )


# ----------------------------------------------------------------- framing (§1)

def frame_lines(data: bytes):
    """Yield (line_number, offset, line_bytes). The bytes exclude the LF; a CR is kept."""
    parts = data.split(b"\n")
    if parts[-1] == b"":  # input ends with LF (or is empty): no extra empty line
        parts.pop()
    offset = 0
    for number, part in enumerate(parts, start=1):
        yield number, offset, part
        offset += len(part) + 1  # + 1 for the LF


# ----------------------------------------------------------------- decoding and validation (§3)

class NegativeZero(int):
    """v0.2 (§3): the integer literal `-0`. As an integer it is 0; as a JSON number
    it converts to the nearest 64-bit float, which is -0.0."""

    def __new__(cls):
        return super().__new__(cls, 0)

    def __float__(self) -> float:
        return -0.0


def is_json_int(x) -> bool:
    # Python's json produces int only for literals without fraction and exponent.
    # bool is a subclass of int in Python, so it is excluded explicitly.
    return isinstance(x, int) and not isinstance(x, bool)


def is_json_number(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def is_json_string(x) -> bool:
    return type(x) is str


def _reject_constant(token: str):
    raise ValueError(f"{token} is not JSON")  # NaN, Infinity, -Infinity


def _parse_float(text: str) -> float:
    value = float(text)  # correctly rounded to the nearest 64-bit float
    if math.isinf(value):
        raise ValueError("number literal overflows a 64-bit float")
    return value


def _parse_int(text: str) -> int:
    # §3 rule 3 talks about *number literals*, so an integer literal whose magnitude
    # overflows a 64-bit float is malformed too. 400 digits are far beyond that and
    # the early exit also keeps us clear of Python's int-parsing digit limit.
    if len(text.lstrip("-")) > 400:
        raise ValueError("integer literal overflows a 64-bit float")
    if text == "-0":
        return NegativeZero()
    value = int(text)
    try:
        float(value)
    except OverflowError:
        raise ValueError("integer literal overflows a 64-bit float") from None
    return value


MAX_NESTING = 127  # v0.2 (§3 rule 3)


def _nesting_depth(text: str) -> int:
    """Deepest array/object nesting outside strings (the outermost object is 1)."""
    depth = deepest = 0
    in_string = escaped = False
    for ch in text:
        if in_string:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
        elif ch == '"':
            in_string = True
        elif ch in "[{":
            depth += 1
            deepest = max(deepest, depth)
        elif ch in "]}":
            depth -= 1
    return deepest


def _has_lone_surrogate(value) -> bool:
    if isinstance(value, str):
        return any(0xD800 <= ord(c) <= 0xDFFF for c in value)
    if isinstance(value, list):
        return any(_has_lone_surrogate(v) for v in value)
    return False  # nested objects were checked by their own hook call


def _pairs(pairs: list) -> dict:
    # v0.2 (§3 rule 3): an escape that encodes an unpaired surrogate is malformed,
    # even in an earlier copy of a repeated key, so check every pair before the
    # dict keeps only the last one.
    for key, value in pairs:
        if _has_lone_surrogate(key) or _has_lone_surrogate(value):
            raise ValueError("unpaired surrogate escape")
    return dict(pairs)


def parse_json_object(text: str) -> dict | None:
    """Return the object if `text` is exactly one JSON object (RFC 8259), else None."""
    if _nesting_depth(text) > MAX_NESTING:
        return None
    try:
        value = json.loads(text, parse_constant=_reject_constant,
                           parse_float=_parse_float, parse_int=_parse_int,
                           object_pairs_hook=_pairs)
    except (ValueError, RecursionError):  # JSONDecodeError is a ValueError
        return None
    return value if type(value) is dict else None


class DeadLetter(Exception):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Reading:
    device_id: str
    sensor: str
    event_time: int
    seq: int
    value: float


def validate(line: bytes, cfg: Config, ingest_ms: int, admitted_keys: set) -> Reading:
    """Run the §3 checks in order. Raise DeadLetter(reason) on the first failure."""
    # 1. line_too_long: counts every byte before the LF, including a trailing CR (§1).
    if len(line) > cfg.max_line_bytes:
        raise DeadLetter("line_too_long")
    if line.endswith(b"\r"):  # §1: then remove one trailing CR
        line = line[:-1]
    # 2. invalid_utf8 (strict decoding).
    try:
        text = line.decode("utf-8")
    except UnicodeDecodeError:
        raise DeadLetter("invalid_utf8") from None
    # 3. malformed_json (also empty / whitespace-only text and non-object values).
    obj = parse_json_object(text)
    if obj is None:
        raise DeadLetter("malformed_json")
    # 4. unsupported_schema_version.
    version = obj.get("schema_version")
    if not is_json_int(version) or version not in (1, 2):
        raise DeadLetter("unsupported_schema_version")
    # 5. schema_mismatch: required fields of that version (null fails every check).
    time_field = "ts_ms" if version == 1 else "event_time_ms"
    required = {
        "device_id": is_json_string,
        "sensor": is_json_string,
        time_field: lambda x: is_json_int(x) and I64_MIN <= x <= I64_MAX,
        "seq": lambda x: is_json_int(x) and 0 <= x <= U64_MAX,
        "value": is_json_number,
        "gateway_id": is_json_string,
    }
    if version == 2:
        required["unit"] = is_json_string
    for name, check in required.items():
        if name not in obj or not check(obj[name]):
            raise DeadLetter("schema_mismatch")
    if version == 2 and "quality" in obj:
        quality = obj["quality"]
        if not (is_json_string(quality) and quality in QUALITIES):
            raise DeadLetter("schema_mismatch")
    device_id, sensor = obj["device_id"], obj["sensor"]
    event_time, seq = obj[time_field], obj["seq"]
    value = float(obj["value"])  # JSON number -> nearest 64-bit float
    # 6. empty_device_id (no trimming).
    if device_id == "":
        raise DeadLetter("empty_device_id")
    # 7. unknown_sensor (exact match).
    if sensor not in SENSORS:
        raise DeadLetter("unknown_sensor")
    unit, low, high = SENSORS[sensor]
    # 8. unit_mismatch (version 2 only).
    if version == 2 and obj["unit"] != unit:
        raise DeadLetter("unit_mismatch")
    # 9. out_of_range (inclusive).
    if not (low <= value <= high):
        raise DeadLetter("out_of_range")
    # 10. timestamp_out_of_range.
    if event_time < 0 or event_time > MAX_EVENT_TIME_MS:
        raise DeadLetter("timestamp_out_of_range")
    # 11. future_timestamp (exact integer arithmetic, no overflow).
    if event_time > ingest_ms + cfg.max_future_skew:
        raise DeadLetter("future_timestamp")
    # 12. key_budget: admit a new stream key only while there is room.
    stream_key = (device_id, sensor)
    if stream_key not in admitted_keys:
        if len(admitted_keys) == cfg.max_keys:
            raise DeadLetter("key_budget")
        admitted_keys.add(stream_key)
    return Reading(device_id, sensor, event_time, seq, value)


# ----------------------------------------------------------------- windows (§6, §8)

def window_starts(t: int, size: int, slide: int) -> range:
    """§6: every multiple s of `slide` with s <= t < s + size, in ascending order.
    The first one is the smallest multiple of `slide` strictly greater than t - size."""
    first = ((t - size) // slide + 1) * slide  # // floors, also for negative numbers
    return range(first, t + 1, slide)


class WindowState:
    """§8 aggregates of one window for one stream key, updated in arrival order."""

    def __init__(self):
        self.count = 0
        self.sum = 0.0  # start from 0.0, add each value in arrival order
        self.min = self.max = None
        self.seq_min = self.seq_max = None

    def add(self, value: float, seq: int):
        if self.count == 0:
            self.min = self.max = value  # the first value initialises both
            self.seq_min = self.seq_max = seq
        else:
            if value < self.min:  # replace only if strictly less / greater
                self.min = value
            if value > self.max:
                self.max = value
            self.seq_min = min(self.seq_min, seq)
            self.seq_max = max(self.seq_max, seq)
        self.sum += value
        self.count += 1


# ----------------------------------------------------------------- the pipeline (§4 - §12)

class Oracle:
    def __init__(self, cfg: Config, ingest_ms: int):
        self.cfg = cfg
        self.ingest_ms = ingest_ms  # §2: fixed clock
        self.admitted_keys = set()  # §3 rule 12
        # §4 dedup set: dedup key -> event time. The heap holds the same entries ordered
        # by event time, so eviction can stop at the first entry that must stay.
        self.dedup = {}
        self.dedup_heap = []
        # §5 watermark state
        self.watermark = I64_MIN
        self.max_seen = None
        self.count = 0
        # §6/§7 windows holding state: (spec index, device_id, sensor, start) -> WindowState.
        # The heap holds (end + L, key): the watermark at which each window fires.
        self.open_windows = {}
        self.fire_heap = []
        # outputs and counters
        self.out = {name: [] for name in ("windows", "late", "dead_letters", "duplicates", "alerts")}
        self.devices = {}  # device_id -> counters for device_summary.jsonl (§10)
        self.lines_in = 0
        self.invalid_by_reason = dict.fromkeys(REASONS, 0)
        self.n = dict.fromkeys(("duplicates", "accepted", "on_time", "fully_late",
                                "partially_late", "late_assignments"), 0)

    def device(self, device_id: str) -> dict:
        if device_id not in self.devices:
            self.devices[device_id] = {
                "accepted": 0, "on_time": 0, "partially_late": 0, "fully_late": 0,
                "late_assignments": 0, "duplicates": 0, "max_lateness_ms": None}
        return self.devices[device_id]

    def process_line(self, number: int, offset: int, line: bytes):
        self.lines_in += 1  # §1: every line is one input record, including empty ones
        try:
            r = validate(line, self.cfg, self.ingest_ms, self.admitted_keys)
        except DeadLetter as dl:
            self.invalid_by_reason[dl.reason] += 1
            self.out["dead_letters"].append({
                "line": number, "offset": offset, "reason": dl.reason,
                "raw": line[:256].decode("utf-8", "replace")})
            return
        # §4 deduplication: the first copy wins; a duplicate changes nothing else.
        key = (r.device_id, r.sensor, r.seq)
        if key in self.dedup:
            self.n["duplicates"] += 1
            self.device(r.device_id)["duplicates"] += 1
            self.out["duplicates"].append({
                "line": number, "offset": offset, "device_id": r.device_id,
                "sensor": r.sensor, "seq": r.seq, "event_time_ms": r.event_time})
            return
        self.dedup[key] = r.event_time
        heapq.heappush(self.dedup_heap, (r.event_time, key))
        self.accept(number, offset, r)

    def accept(self, number: int, offset: int, r: Reading):
        cfg, w = self.cfg, self.watermark  # W before this reading updates it (§6)
        late_windows, on_time_assignments = [], 0
        for spec_index, spec in enumerate(cfg.windows):  # spec order, then ascending start
            for start in window_starts(r.event_time, spec.size, spec.slide):
                end = start + spec.size
                if w >= end + cfg.allowed_lateness:
                    late_windows.append({"window": spec.name, "start_ms": start, "end_ms": end})
                else:
                    on_time_assignments += 1
                    self.add_to_window((spec_index, r.device_id, r.sensor, start), end, r)
        # §6 classification. Partially late readings count as on time (§12).
        fully_late = bool(late_windows) and on_time_assignments == 0
        partially_late = bool(late_windows) and on_time_assignments > 0
        stats = self.device(r.device_id)
        for counters in (self.n, stats):  # global accounting (§12) and per device (§10)
            counters["accepted"] += 1
            counters["fully_late" if fully_late else "on_time"] += 1
            counters["partially_late"] += int(partially_late)
            counters["late_assignments"] += len(late_windows)
        if late_windows:  # §10: one late record per reading with a late assignment
            self.out["late"].append({
                "line": number, "offset": offset, "device_id": r.device_id,
                "sensor": r.sensor, "seq": r.seq, "event_time_ms": r.event_time,
                "watermark_ms": w, "fully_late": fully_late, "late_windows": late_windows})
            lateness = w - r.event_time  # W at arrival minus event time
            if stats["max_lateness_ms"] is None or lateness > stats["max_lateness_ms"]:
                stats["max_lateness_ms"] = lateness
        self.advance_watermark(r.event_time)

    def add_to_window(self, key: tuple, end: int, r: Reading):
        state = self.open_windows.get(key)
        if state is None:  # a window holds state only after its first on-time assignment (§7)
            state = self.open_windows[key] = WindowState()
            heapq.heappush(self.fire_heap, (end + self.cfg.allowed_lateness, key))
        state.add(r.value, r.seq)

    def advance_watermark(self, event_time: int):
        """§5, run after each accepted reading."""
        self.max_seen = event_time if self.max_seen is None else max(self.max_seen, event_time)
        self.count += 1
        if self.count == self.cfg.watermark_every_n:
            self.count = 0
            candidate = self.max_seen - self.cfg.out_of_orderness
            if candidate > self.watermark:  # W never decreases
                self.watermark = candidate
                self.fire_windows()
                self.evict_dedup()

    def fire_windows(self):
        """§7: fire every window with W >= end + L; each fires once and is dropped."""
        while self.fire_heap and self.watermark >= self.fire_heap[0][0]:
            _, key = heapq.heappop(self.fire_heap)
            self.emit_window(key, self.open_windows.pop(key))

    def evict_dedup(self):
        """§4: remove every entry with event_time < W - H."""
        limit = self.watermark - self.cfg.dedup_horizon
        while self.dedup_heap and self.dedup_heap[0][0] < limit:
            _, key = heapq.heappop(self.dedup_heap)
            del self.dedup[key]

    def emit_window(self, key: tuple, s: WindowState):
        spec_index, device_id, sensor, start = key
        spec = self.cfg.windows[spec_index]
        record = {
            "window": spec.name, "device_id": device_id, "sensor": sensor,
            "start_ms": start, "end_ms": start + spec.size,
            "count": s.count, "sum": s.sum, "min": s.min, "max": s.max,
            "mean": s.sum / s.count,  # one float division
            "seq_min": s.seq_min, "seq_max": s.seq_max,
            "seq_missing": (s.seq_max - s.seq_min + 1) - s.count,
            "stuck": s.count >= self.cfg.stuck_min_samples and s.min == s.max,
        }
        self.out["windows"].append(record)
        for rule in self.cfg.alerts:  # §9, rules in configuration order
            if rule.window != record["window"] or rule.sensor != record["sensor"]:
                continue
            value = record[rule.metric]
            fired = value > rule.threshold if rule.direction == "above" else value < rule.threshold
            if fired:
                self.out["alerts"].append({
                    "rule": rule.name, "window": spec.name, "device_id": device_id,
                    "sensor": sensor, "start_ms": start, "end_ms": start + spec.size,
                    "metric": rule.metric, "value": value, "threshold": rule.threshold,
                    "direction": rule.direction})

    def finish(self) -> dict:
        """End of input: W = +infinity, every remaining window fires (§5, §7)."""
        self.watermark = math.inf
        self.fire_windows()
        # §10: one record per device with at least one accepted reading, sorted by device_id.
        summary = [{"device_id": device_id, **self.devices[device_id]}
                   for device_id in sorted(self.devices)
                   if self.devices[device_id]["accepted"] > 0]
        n, dropped = self.n, 0  # dropped is always 0 for the oracle (§12)
        invalid = sum(self.invalid_by_reason.values())
        # §12: each accepted reading has size/slide assignments per spec; each one is
        # late or counted in exactly one window record.
        per_reading = sum(spec.size // spec.slide for spec in self.cfg.windows)
        on_time_assignments = sum(w["count"] for w in self.out["windows"])
        accounting = {
            "lines_in": self.lines_in, "dropped": dropped, "invalid": invalid,
            "invalid_by_reason": dict(self.invalid_by_reason),
            **n,
            "on_time_assignments": on_time_assignments,
            "windows_emitted": len(self.out["windows"]),
            "alerts_emitted": len(self.out["alerts"]),
            "invariant_holds": (
                self.lines_in == dropped + invalid + n["duplicates"] + n["accepted"]
                and n["accepted"] == n["on_time"] + n["fully_late"]
                and n["accepted"] * per_reading == on_time_assignments + n["late_assignments"]),
        }
        return {**self.out, "device_summary": summary, "accounting": accounting}


def run(data: bytes, cfg: Config, ingest_ms: int) -> dict:
    """Process a whole input in arrival order; return every output as Python values."""
    oracle = Oracle(cfg, ingest_ms)
    for number, offset, line in frame_lines(data):
        oracle.process_line(number, offset, line)
    return oracle.finish()


def write_outputs(outputs: dict, out_dir: Path):
    out_dir.mkdir(parents=True, exist_ok=True)
    for name in ("windows", "late", "dead_letters", "duplicates", "alerts", "device_summary"):
        with open(out_dir / f"{name}.jsonl", "w", encoding="utf-8", newline="\n") as f:
            for record in outputs[name]:
                f.write(json.dumps(record, allow_nan=False) + "\n")
    with open(out_dir / "accounting.json", "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(outputs["accounting"], indent=2, allow_nan=False) + "\n")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Weir oracle (docs/SEMANTICS.md v0.1)")
    parser.add_argument("--input", required=True, type=Path)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--clock-ms", required=True, type=int)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        with open(args.config, "rb") as f:
            cfg = config_from_dict(tomllib.load(f))
    except (OSError, tomllib.TOMLDecodeError, ConfigError) as e:
        print(f"weir_oracle: bad configuration: {e}", file=sys.stderr)
        return 2
    outputs = run(args.input.read_bytes(), cfg, args.clock_ms)
    write_outputs(outputs, args.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
