"""Hand-computed tests for the Weir oracle and compare.py.

Run from the `weir` directory:
    python -I -m unittest discover -s oracle/tests -v

Every expected value below was worked out by hand from docs/SEMANTICS.md; the comments
show the calculation. "§n" refers to a section of that document.
"""

import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ORACLE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ORACLE_DIR))

import compare  # noqa: E402
import weir_oracle as wo  # noqa: E402

DROP = object()  # pass as a field value to leave that field out
T10 = [{"name": "t10", "kind": "tumbling", "size_ms": 10}]


def encode(obj: dict) -> bytes:
    """Compact JSON, keys in insertion order. With one-digit ts/seq/value a v1 line is 97 bytes."""
    return json.dumps({k: v for k, v in obj.items() if v is not DROP}, separators=(",", ":")).encode()


def v1(dev="d", sensor="flow", ts=5, seq=1, value=2, gw="g", **extra) -> bytes:
    return encode({"schema_version": 1, "device_id": dev, "sensor": sensor, "ts_ms": ts,
                   "seq": seq, "value": value, "gateway_id": gw, **extra})


def v2(dev="d", sensor="flow", et=5, seq=1, value=2, unit="l_min", gw="g", **extra) -> bytes:
    return encode({"schema_version": 2, "device_id": dev, "sensor": sensor, "event_time_ms": et,
                   "seq": seq, "value": value, "unit": unit, "gateway_id": gw, **extra})


def run(lines, *, clock=10_000, max_line=1000, B=0, L=0, N=1, skew=1000, H=1000,
        max_keys=100, stuck=3, windows=T10, alerts=()):
    """Run the oracle. `lines` is raw bytes, or a list of lines that each get a final LF."""
    cfg = wo.config_from_dict({
        "pipeline": {"max_line_bytes": max_line},
        "time": {"max_out_of_orderness_ms": B, "allowed_lateness_ms": L,
                 "watermark_every_n_records": N, "max_future_skew_ms": skew},
        "dedup": {"horizon_ms": H},
        "limits": {"max_keys": max_keys},
        "dq": {"stuck_min_samples": stuck},
        "windows": list(windows),
        "alerts": list(alerts),
    })
    data = lines if isinstance(lines, bytes) else b"".join(line + b"\n" for line in lines)
    return wo.run(data, cfg, clock)


def dead(out):
    return [(r["line"], r["offset"], r["reason"]) for r in out["dead_letters"]]


def reasons(out):
    return {r["line"]: r["reason"] for r in out["dead_letters"]}


def by_window(records):
    return sorted(records, key=lambda r: (r["window"], r["device_id"], r["sensor"], r["start_ms"]))


def window(name, dev, sensor, start, end, count, total, lo, hi, mean, seq_min, seq_max,
           missing, stuck):
    return {"window": name, "device_id": dev, "sensor": sensor, "start_ms": start,
            "end_ms": end, "count": count, "sum": total, "min": lo, "max": hi, "mean": mean,
            "seq_min": seq_min, "seq_max": seq_max, "seq_missing": missing, "stuck": stuck}


class OracleTestCase(unittest.TestCase):
    def assertJsonEqual(self, actual, expected):
        """Equal values, and also equal JSON types and float bits (so 3 != 3.0, -0.0 != 0.0)."""
        self.assertEqual(actual, expected)
        self.assertEqual(compare.canonical(actual), compare.canonical(expected))


class Framing(OracleTestCase):
    def test_crlf_empty_lines_and_final_line_without_lf(self):
        # b"x\r\n\n\r\nyz" splits on LF into "x\r" | "" | "\r" | "yz" (no final LF, non-empty).
        # offsets: 0; 0+2+1=3; 3+0+1=4; 4+1+1=6. After stripping one CR the texts are
        # "x", "", "", "yz": none is a JSON object -> malformed_json.
        out = run(b"x\r\n\n\r\nyz")
        self.assertEqual(dead(out), [(1, 0, "malformed_json"), (2, 3, "malformed_json"),
                                     (3, 4, "malformed_json"), (4, 6, "malformed_json")])
        self.assertEqual(out["accounting"]["lines_in"], 4)

    def test_final_lf_adds_no_line_and_empty_input_has_none(self):
        self.assertEqual(run(b"")["accounting"]["lines_in"], 0)
        self.assertEqual(dead(run(b"\n")), [(1, 0, "malformed_json")])  # one empty line
        self.assertEqual(run(b"x\n")["accounting"]["lines_in"], 1)
        # "x" at 0, "" at 0+1+1=2
        self.assertEqual(dead(run(b"x\n\n")), [(1, 0, "malformed_json"), (2, 2, "malformed_json")])

    def test_line_too_long_counts_the_cr(self):
        # max_line_bytes = 3. "abc\r" is 4 bytes > 3 -> too long, although it is 3 after the
        # CR strip. "abc" (3) and "ab\r" (3) are not too long. Offsets: 0, 4+1=5, 5+3+1=9.
        out = run(b"abc\r\nabc\nab\r\n", max_line=3)
        self.assertEqual(dead(out), [(1, 0, "line_too_long"), (2, 5, "malformed_json"),
                                     (3, 9, "malformed_json")])
        self.assertEqual(out["dead_letters"][0]["raw"], "abc\r")  # not part of the contract


class Validation(OracleTestCase):
    def test_every_reason_once(self):
        # max_keys = 1: line 1 admits (d, flow), so the new key on line 13 has no room.
        # clock 10000 + skew 1000 = 11000 < 11001 -> future on line 12.
        lines = [
            v1(),                                   # 1 accepted
            b"x" * 201,                             # 2 201 > 200 bytes
            b'{"a":"\xff"}',                        # 3 0xFF is never valid UTF-8
            b"[1]",                                 # 4 not an object
            v1(schema_version=3),                   # 5
            v1(gw=DROP),                            # 6 gateway_id missing
            v1(dev=""),                             # 7
            v1(sensor="humidity"),                  # 8
            v2(unit="bar"),                         # 9 flow needs l_min
            v1(value=500.5),                        # 10 flow range is 0..500
            v1(ts=-1),                              # 11
            v1(ts=11_001),                          # 12
            v1(sensor="pressure", value=1),         # 13
        ]
        out = run(lines, max_line=200, max_keys=1)
        self.assertEqual([r for _, _, r in dead(out)], list(wo.REASONS))
        self.assertEqual(out["accounting"]["invalid_by_reason"], dict.fromkeys(wo.REASONS, 1))
        self.assertEqual((out["accounting"]["invalid"], out["accounting"]["accepted"]), (12, 1))

    def test_malformed_json_variants(self):
        lines = [
            b"[1]", b'"text"', b'{"a":NaN}', b'{"a":Infinity}', b'{"a":-Infinity}',
            b'{"a":1e400}', b'{"a":-1e400}',        # overflow a 64-bit float
            b" \t ",                                # whitespace only
            b"{} {}", b'{"a":1,}',                  # two values; trailing comma
            b"\xef\xbb\xbf{}",                      # BOM: valid UTF-8 but not JSON whitespace
            b'{"a":1' + b"0" * 400 + b"}",          # integer literal 10^400 overflows too
            b'{"a":1e-400}',                        # 13 underflow to 0.0 is fine -> no version
            b'{"schema_version":1} \t\r\r',         # 14 one CR stripped, " \t\r" is whitespace
            b'{"schema_version":3,"schema_version":1}',  # 15 last key wins -> version 1
            b'{"a":2' + b"0" * 308 + b"}",          # 16 2e308 > max float (1.797e308)
            b'{"a":1' + b"0" * 308 + b"}",          # 17 1e308 fits -> no version
        ]
        expected = {n: "malformed_json" for n in range(1, 13)}
        expected.update({13: "unsupported_schema_version", 14: "schema_mismatch",
                         15: "schema_mismatch", 16: "malformed_json",
                         17: "unsupported_schema_version"})
        self.assertEqual(reasons(run(lines)), expected)

    def test_json_integer_typing_and_field_rules(self):
        lines = [
            v1(schema_version=1.0),                 # 1 1.0 is not a JSON integer
            v1(schema_version=True),                # 2 booleans are not integers
            v1(schema_version="1"),                 # 3
            v1(schema_version=DROP),                # 4 missing
            v1(seq=1.0),                            # 5 schema_mismatch from here to 18
            b'{"schema_version":1,"device_id":"d","sensor":"flow","ts_ms":5e0,'
            b'"seq":1,"value":2,"gateway_id":"g"}',  # 6 5e0 is not an integer
            v1(seq=True),                           # 7
            v1(seq=-1),                             # 8 below [0, 2^64-1]
            v1(seq=2**64),                          # 9 above [0, 2^64-1]
            v1(ts=2**63),                           # 10 outside signed 64-bit
            v1(value="2"),                          # 11
            v1(value=True),                         # 12
            v1(dev=None),                           # 13 null
            v1(ts=DROP, event_time_ms=5),           # 14 v1 ignores event_time_ms -> ts_ms missing
            v2(quality=None),                       # 15 present but null
            v2(quality="GOOD"),                     # 16 not exactly good/uncertain/bad
            v2(unit=DROP),                          # 17
            v2(et=DROP, ts_ms=5),                   # 18 v2 ignores ts_ms
            v1(seq=2**64 - 1),                      # 19 accepted: top of the seq range
            v1(ts=2**63 - 1, seq=3),                # 20 fits the type -> rule 10 instead
            v2(seq=7, quality="bad", ts_ms="x"),    # 21 accepted: quality ok, ts_ms ignored
            v1(seq=8, unit=5, quality=None),        # 22 accepted: v1 ignores unit and quality
        ]
        expected = {n: "unsupported_schema_version" for n in range(1, 5)}
        expected.update({n: "schema_mismatch" for n in range(5, 19)})
        expected[20] = "timestamp_out_of_range"
        out = run(lines)
        self.assertEqual(reasons(out), expected)
        self.assertEqual(out["accounting"]["accepted"], 3)  # lines 19, 21, 22

    def test_precedence_when_several_rules_break(self):
        # max_keys = 0: anything that passes rules 1-11 fails rule 12.
        lines = [
            b"\xff" * 300,                          # too long AND invalid UTF-8 -> rule 1
            v2(dev="", sensor="humidity", unit="psi"),  # rules 6, 7, 8 -> rule 6
            v1(sensor="humidity", ts=-5),           # rules 7, 10 -> rule 7
            v1(unit="psi", value=999),              # v1 ignores unit -> rule 9
            v1(gw=DROP, dev=""),                    # rules 5, 6 -> rule 5
            v2(unit="bar", value=-1),               # rules 8, 9 -> rule 8
            v1(value=999, ts=99_999),               # rules 9, 11 -> rule 9
            v1(ts=99_999),                          # rules 11, 12 -> rule 11
            v1(),                                   # rule 12 only
        ]
        self.assertEqual([r for _, _, r in dead(run(lines, max_line=200, max_keys=0))], [
            "line_too_long", "empty_device_id", "unknown_sensor", "out_of_range",
            "schema_mismatch", "unit_mismatch", "out_of_range", "future_timestamp",
            "key_budget"])

    def test_value_and_timestamp_boundaries(self):
        # Clock at 2100-01-01 and skew 0, so only the range rules matter.
        lines = [
            v1(sensor="pressure", value=400),                # 1 ok (inclusive)
            v1(sensor="pressure", value=400.000001, seq=2),  # 2 out_of_range
            v1(sensor="temperature", value=-40),             # 3 ok
            v1(sensor="temperature", value=-40.5, seq=2),    # 4 out_of_range
            v1(sensor="vibration", value=50.0),              # 5 ok
            v1(sensor="flow", value=0),                      # 6 ok
            v1(sensor="flow", value=-0.0, seq=7),            # 7 ok: -0.0 >= 0 in IEEE 754
            v1(ts=0, seq=8),                                 # 8 ok
            v1(ts=4_102_444_800_000, seq=9),                 # 9 ok
            v1(ts=4_102_444_800_001, seq=10),                # 10 timestamp_out_of_range
        ]
        out = run(lines, clock=4_102_444_800_000, skew=0, windows=[])
        self.assertEqual(reasons(out), {2: "out_of_range", 4: "out_of_range",
                                        10: "timestamp_out_of_range"})
        # future: 11000 <= 10000 + 1000 is fine, 11001 is not.
        out = run([v1(ts=11_000), v1(ts=11_001, seq=2)], windows=[])
        self.assertEqual(reasons(out), {2: "future_timestamp"})

    def test_key_budget(self):
        # max_keys = 2. A dead letter never admits its key; a known key is always fine.
        lines = [
            v1(dev="d3", ts=99_999),                # 1 future_timestamp, d3 not admitted
            v1(dev="d1", sensor="flow"),            # 2 admitted (1 key)
            v1(dev="d1", sensor="pressure"),        # 3 admitted (2 keys)
            v1(dev="d2", sensor="flow"),            # 4 new key, 2 == max_keys -> key_budget
            v1(dev="d1", sensor="flow", seq=2),     # 5 known key -> accepted
            v1(dev="d1", sensor="flow", seq=2),     # 6 known key -> duplicate (§4)
            v1(dev="d3"),                           # 7 still not admitted -> key_budget
        ]
        out = run(lines, max_keys=2, windows=[])
        self.assertEqual(reasons(out), {1: "future_timestamp", 4: "key_budget", 7: "key_budget"})
        self.assertEqual((out["accounting"]["accepted"], out["accounting"]["duplicates"]), (3, 1))


class ValidationV02(OracleTestCase):
    """Rules added in SEMANTICS.md v0.2 to settle gaps found in the first pass."""

    def test_integer_minus_zero(self):
        # seq -0 is the integer 0; value -0 converts to -0.0 (the nearest float).
        line = (b'{"schema_version":1,"device_id":"d","sensor":"flow","ts_ms":5,'
                b'"seq":-0,"value":-0,"gateway_id":"g"}')
        out = run([line])
        self.assertEqual(dead(out), [])
        w = out["windows"][0]
        self.assertEqual((w["seq_min"], w["count"]), (0, 1))
        self.assertEqual(str(w["min"]), "-0.0")  # first value initialises min (§8)

    def test_unpaired_surrogates_are_malformed_even_when_discarded(self):
        lone = (b'{"schema_version":1,"device_id":"\\ud800","sensor":"flow","ts_ms":5,'
                b'"seq":1,"value":2,"gateway_id":"g"}')
        discarded = (b'{"x":"\\udc00","x":1,"schema_version":1,"device_id":"d","sensor":"flow",'
                     b'"ts_ms":5,"seq":1,"value":2,"gateway_id":"g"}')
        pair = (b'{"schema_version":1,"device_id":"\\ud83d\\ude00","sensor":"flow","ts_ms":5,'
                b'"seq":1,"value":2,"gateway_id":"g"}')
        self.assertEqual(reasons(run([lone, discarded, pair])),
                         {1: "malformed_json", 2: "malformed_json"})

    def test_nesting_limit(self):
        # The record object is level 1, so 126 nested arrays make 127 levels.
        ok = v1(deep=json.loads("[" * 126 + "]" * 126))
        too_deep = v1(deep=json.loads("[" * 127 + "]" * 127))
        self.assertEqual(reasons(run([ok, too_deep])), {2: "malformed_json"})


class Dedup(OracleTestCase):
    def test_horizon_and_eviction_boundary(self):
        # H = 10, N = 1, B = 0, no windows. Every line is 99 bytes (97 + two more ts digits),
        # so offsets are 0, 100, 200, ...
        lines = [
            v1(ts=100, seq=1),            # 1 accepted; W=100; evict < 90: nothing
            v1(ts=100, seq=1),            # 2 duplicate
            v1(ts=110, seq=2),            # 3 accepted; W=110; evict < 100: 100 is NOT < 100
            v1(ts=100, seq=1, value=9),   # 4 still a duplicate (first copy wins)
            v1(ts=111, seq=3),            # 5 accepted; W=111; evict < 101: seq 1 goes
            v1(ts=100, seq=1),            # 6 accepted again (beyond the horizon)
        ]
        self.assertEqual({len(line) for line in lines}, {99})
        out = run(lines, H=10, windows=[])
        dup = {"device_id": "d", "sensor": "flow", "seq": 1, "event_time_ms": 100}
        self.assertJsonEqual(out["duplicates"], [{"line": 2, "offset": 100, **dup},
                                                 {"line": 4, "offset": 300, **dup}])
        self.assertJsonEqual(out["device_summary"], [{
            "device_id": "d", "accepted": 4, "on_time": 4, "partially_late": 0,
            "fully_late": 0, "late_assignments": 0, "duplicates": 2, "max_lateness_ms": None}])

    def test_eviction_happens_only_when_the_watermark_advances(self):
        # H = 0, N = 1, no windows.
        lines = [
            v1(ts=100, seq=1),            # 1 W = 100
            v1(ts=50, seq=2),             # 2 accepted; candidate 100 is not > W: no advance,
                                          #   so no eviction although 50 < 100 - 0
            v1(ts=50, seq=2),             # 3 duplicate
            v1(ts=101, seq=3),            # 4 W = 101: evicts seq 1 (100) and seq 2 (50)
            v1(ts=50, seq=2),             # 5 accepted again
        ]
        out = run(lines, H=0, windows=[])
        self.assertEqual([r["line"] for r in out["duplicates"]], [3])
        self.assertEqual(out["accounting"]["accepted"], 4)


class WatermarkAndWindows(OracleTestCase):
    def test_watermark_every_n_ignores_duplicates_and_dead_letters(self):
        # N = 2, B = 0, L = 0, tumbling 10. Line lengths 98, 7, 98, 97, 97, 98, 98 give
        # offsets 0, 99, 107, 206, 304, 402, 501.
        lines = [
            v1(ts=50, seq=1, value=1),    # 1 count=1, W stays -inf
            b"garbage",                   # 2 dead letter: no effect
            v1(ts=50, seq=1, value=1),    # 3 duplicate: no effect
            v1(ts=5, seq=2, value=3),     # 4 W=-inf -> [0,10) on time; count=2 -> W=50,
                                          #   [0,10) fires (10 <= 50)
            v1(ts=7, seq=3, value=4),     # 5 50 >= 10 -> late; count=1
            v1(ts=20, seq=4, value=5),    # 6 50 >= 30 -> late; count=2, candidate 50 = W
            v1(ts=55, seq=5, value=6),    # 7 50 < 60 -> on time; fires at end of input
        ]
        out = run(lines, N=2)
        self.assertJsonEqual(by_window(out["windows"]), [
            window("t10", "d", "flow", 0, 10, 1, 3.0, 3.0, 3.0, 3.0, 2, 2, 0, False),
            # sum 0.0+1.0+6.0 = 7.0, mean 3.5, seq_missing (5-1+1)-2 = 3
            window("t10", "d", "flow", 50, 60, 2, 7.0, 1.0, 6.0, 3.5, 1, 5, 3, False),
        ])
        late = {"device_id": "d", "sensor": "flow", "watermark_ms": 50, "fully_late": True}
        self.assertJsonEqual(out["late"], [
            {"line": 5, "offset": 304, "seq": 3, "event_time_ms": 7, **late,
             "late_windows": [{"window": "t10", "start_ms": 0, "end_ms": 10}]},
            {"line": 6, "offset": 402, "seq": 4, "event_time_ms": 20, **late,
             "late_windows": [{"window": "t10", "start_ms": 20, "end_ms": 30}]},
        ])
        self.assertEqual(dead(out), [(2, 99, "malformed_json")])
        self.assertEqual([(r["line"], r["offset"]) for r in out["duplicates"]], [(3, 107)])
        # max_lateness = max(50-7, 50-20) = 43
        self.assertJsonEqual(out["device_summary"], [{
            "device_id": "d", "accepted": 5, "on_time": 3, "partially_late": 0,
            "fully_late": 2, "late_assignments": 2, "duplicates": 1, "max_lateness_ms": 43}])

    def test_watermark_is_max_seen_minus_b_and_never_decreases(self):
        # N = 1, B = 10.
        lines = [
            v1(ts=100, seq=1),            # max_seen 100 -> W = 90
            v1(ts=50, seq=2),             # 90 >= 60 -> late; max_seen 100, candidate 90 = W
            v1(ts=95, seq=3),             # 90 < 100 -> on time in [90,100)
            v1(ts=89, seq=4),             # [80,90): 90 >= 90 -> late; W is still 90
        ]
        out = run(lines, B=10)
        self.assertEqual([(r["line"], r["watermark_ms"]) for r in out["late"]], [(2, 90), (4, 90)])
        # uses W at arrival (90), not max_seen (100): max(90-50, 90-89) = 40
        self.assertEqual(out["device_summary"][0]["max_lateness_ms"], 40)
        self.assertEqual([(r["start_ms"], r["count"]) for r in by_window(out["windows"])],
                         [(90, 1), (100, 1)])

    def test_half_open_window_boundary(self):
        # N = 100: the watermark never advances; everything fires at end of input.
        out = run([v1(ts=9, seq=1, value=1), v1(ts=10, seq=2, value=2),
                   v1(ts=19, seq=3, value=4)], N=100)
        self.assertJsonEqual(by_window(out["windows"]), [
            window("t10", "d", "flow", 0, 10, 1, 1.0, 1.0, 1.0, 1.0, 1, 1, 0, False),
            # ts 10 belongs to [10,20), not [0,10): sum 2+4 = 6, mean 3
            window("t10", "d", "flow", 10, 20, 2, 6.0, 2.0, 4.0, 3.0, 2, 3, 0, False),
        ])
        self.assertEqual(list(wo.window_starts(10, 10, 10)), [10])
        self.assertEqual(list(wo.window_starts(12, 10, 5)), [5, 10])   # [5,15), [10,20)
        self.assertEqual(list(wo.window_starts(2, 10, 5)), [-5, 0])    # -5 is a multiple of 5
        self.assertEqual(list(wo.window_starts(7, 5, 10)), [])         # gap: slide > size

    def test_lateness_boundary(self):
        # L = 5, B = 0, N = 1. Lines 98, 97, 98, 97 bytes -> offsets 0, 99, 197, 296.
        lines = [
            v1(ts=14, seq=1, value=1),    # [10,20) on time; W = 14
            v1(ts=5, seq=2, value=2),     # [0,10): 14 >= 10+5? no (W = end+L-1) -> on time
            v1(ts=15, seq=3, value=3),    # [10,20) on time; W = 15 -> [0,10) fires (15 >= 15)
            v1(ts=6, seq=4, value=4),     # [0,10): 15 >= 15 -> late (W = end+L)
        ]
        out = run(lines, L=5)
        self.assertJsonEqual(by_window(out["windows"]), [
            window("t10", "d", "flow", 0, 10, 1, 2.0, 2.0, 2.0, 2.0, 2, 2, 0, False),
            # seq_missing (3-1+1)-2 = 1: seq 2 went to the other window
            window("t10", "d", "flow", 10, 20, 2, 4.0, 1.0, 3.0, 2.0, 1, 3, 1, False),
        ])
        self.assertJsonEqual(out["late"], [{
            "line": 4, "offset": 296, "device_id": "d", "sensor": "flow", "seq": 4,
            "event_time_ms": 6, "watermark_ms": 15, "fully_late": True,
            "late_windows": [{"window": "t10", "start_ms": 0, "end_ms": 10}]}])
        self.assertEqual(out["device_summary"][0]["max_lateness_ms"], 9)  # 15 - 6

    def test_sliding_partially_and_fully_late(self):
        # Specs in this order: s20 (size 20, slide 10), then t10. L = 0, B = 0, N = 1.
        specs = [{"name": "s20", "kind": "sliding", "size_ms": 20, "slide_ms": 10}] + T10
        lines = [
            v1(ts=35, seq=1, value=1),  # s20 [20,40) [30,50), t10 [30,40): on time; W = 35
            v1(ts=25, seq=2, value=2),  # s20 [10,30) late, [20,40) on time; t10 [20,30) late
            v1(ts=15, seq=3, value=3),  # s20 [0,20) [10,30) late; t10 [10,20) late
        ]
        out = run(lines, windows=specs)
        s = lambda name, start, end: {"window": name, "start_ms": start, "end_ms": end}  # noqa
        base = {"device_id": "d", "sensor": "flow", "watermark_ms": 35}
        self.assertJsonEqual(out["late"], [
            {"line": 2, "offset": 99, "seq": 2, "event_time_ms": 25, **base, "fully_late": False,
             "late_windows": [s("s20", 10, 30), s("t10", 20, 30)]},
            {"line": 3, "offset": 198, "seq": 3, "event_time_ms": 15, **base, "fully_late": True,
             "late_windows": [s("s20", 0, 20), s("s20", 10, 30), s("t10", 10, 20)]},
        ])
        self.assertJsonEqual(by_window(out["windows"]), [
            window("s20", "d", "flow", 20, 40, 2, 3.0, 1.0, 2.0, 1.5, 1, 2, 0, False),
            window("s20", "d", "flow", 30, 50, 1, 1.0, 1.0, 1.0, 1.0, 1, 1, 0, False),
            window("t10", "d", "flow", 30, 40, 1, 1.0, 1.0, 1.0, 1.0, 1, 1, 0, False),
        ])
        acc = out["accounting"]
        # accepted 3 = on_time 2 (line 1, and line 2 which is partially late) + fully_late 1
        self.assertEqual([acc[k] for k in ("accepted", "on_time", "fully_late", "partially_late",
                                           "late_assignments", "windows_emitted")],
                         [3, 2, 1, 1, 5, 3])
        self.assertEqual(out["device_summary"][0]["max_lateness_ms"], 20)  # max(35-25, 35-15)

    def test_aggregates_sum_order_min_max_seq_missing_and_stuck(self):
        # N = 1, B = 0, L = 0, H = 0, stuck_min_samples = 3, sensor vibration (0..50).
        lines = [
            v1(dev="a", sensor="vibration", ts=1, seq=1, value=0.1),
            v1(dev="a", sensor="vibration", ts=2, seq=2, value=0.2),
            v1(dev="a", sensor="vibration", ts=3, seq=3, value=0.3),
            v1(dev="b", sensor="vibration", ts=4, seq=1, value=0.3),
            v1(dev="b", sensor="vibration", ts=5, seq=2, value=0.2),
            v1(dev="b", sensor="vibration", ts=6, seq=3, value=0.1),
            v1(dev="c", sensor="vibration", ts=7, seq=1, value=7),
            v1(dev="c", sensor="vibration", ts=8, seq=2, value=7),
            v1(dev="c", sensor="vibration", ts=9, seq=3, value=7),
            v1(dev="d", sensor="vibration", ts=9, seq=1, value=5),
            v1(dev="d", sensor="vibration", ts=9, seq=2, value=5),
            # W = 10 here: the four [0,10) windows fire. Dedup evicts event_time < 10 - 0.
            v1(dev="e", sensor="vibration", ts=10, seq=1, value=1),
            v1(dev="e", sensor="vibration", ts=11, seq=2, value=2),  # W = 11: evicts e/1@10
            v1(dev="e", sensor="vibration", ts=10, seq=1, value=3),  # accepted again, on time
            v1(dev="f", sensor="vibration", ts=12, seq=1, value=-0.0),
            v1(dev="f", sensor="vibration", ts=13, seq=2, value=0.0),
            v1(dev="g", sensor="vibration", ts=14, seq=1, value=-0.0),
        ]
        out = run(lines, H=0, stuck=3)
        vib = "vibration"
        self.assertJsonEqual(by_window(out["windows"]), [
            # 0.0+0.1 = 0.1; +0.2 = 0.30000000000000004; +0.3 = 0.6000000000000001; /3
            window("t10", "a", vib, 0, 10, 3, 0.6000000000000001, 0.1, 0.3,
                   0.20000000000000004, 1, 3, 0, False),
            # reverse order: 0.3+0.2 = 0.5; +0.1 = 0.6; 0.6/3 = 0.19999999999999998
            window("t10", "b", vib, 0, 10, 3, 0.6, 0.1, 0.3, 0.19999999999999998, 1, 3, 0, False),
            # count 3 >= 3 and min == max -> stuck
            window("t10", "c", vib, 0, 10, 3, 21.0, 7.0, 7.0, 7.0, 1, 3, 0, True),
            # count 2 < 3 -> not stuck
            window("t10", "d", vib, 0, 10, 2, 10.0, 5.0, 5.0, 5.0, 1, 2, 0, False),
            # undetected duplicate: (2-1+1) - 3 = -1; fires at end of input
            window("t10", "e", vib, 10, 20, 3, 6.0, 1.0, 3.0, 2.0, 1, 2, -1, False),
            # -0.0 first sets min and max; 0.0 is not strictly greater -> both stay -0.0.
            # sum 0.0 + -0.0 + 0.0 = 0.0
            window("t10", "f", vib, 10, 20, 2, 0.0, -0.0, -0.0, 0.0, 1, 2, 0, False),
            # the sum starts from 0.0, and 0.0 + -0.0 = 0.0 (not -0.0)
            window("t10", "g", vib, 10, 20, 1, 0.0, -0.0, -0.0, 0.0, 1, 1, 0, False),
        ])
        self.assertEqual(out["accounting"]["accepted"], 17)


class AlertsAndAccounting(OracleTestCase):
    def test_alerts_use_strict_comparison(self):
        rules = [
            {"name": "max_hi", "window": "t10", "sensor": "flow", "metric": "max", "above": 5.0},
            {"name": "min_lo", "window": "t10", "sensor": "flow", "metric": "min", "below": 2},
            {"name": "mean_hi", "window": "t10", "sensor": "flow", "metric": "mean", "above": 5},
            {"name": "min_eq", "window": "t10", "sensor": "flow", "metric": "min", "below": 5.0},
            {"name": "other_sensor", "window": "t10", "sensor": "pressure", "metric": "max",
             "above": 0.0},
            {"name": "other_window", "window": "nope", "sensor": "flow", "metric": "max",
             "above": 0.0},
        ]
        lines = [v1(ts=1, seq=1, value=5), v1(ts=2, seq=2, value=5),
                 v1(ts=11, seq=3, value=6), v1(ts=12, seq=4, value=1)]
        out = run(lines, N=100, alerts=rules)
        # [0,10): max 5 > 5? no. min 5 < 2? no. mean 5 > 5? no. min 5 < 5? no.
        # [10,20): max 6 > 5 yes; min 1 < 2 yes; mean 3.5 > 5 no; min 1 < 5 yes.
        a = {"window": "t10", "device_id": "d", "sensor": "flow", "start_ms": 10, "end_ms": 20}
        self.assertJsonEqual(sorted(out["alerts"], key=lambda r: r["rule"]), [
            {"rule": "max_hi", **a, "metric": "max", "value": 6.0, "threshold": 5.0,
             "direction": "above"},
            {"rule": "min_eq", **a, "metric": "min", "value": 1.0, "threshold": 5.0,
             "direction": "below"},
            {"rule": "min_lo", **a, "metric": "min", "value": 1.0, "threshold": 2.0,
             "direction": "below"},
        ])
        self.assertEqual(out["accounting"]["alerts_emitted"], 3)

    def test_accounting_invariant_and_device_summary(self):
        lines = [
            v1(dev="zeta", ts=30, seq=1),   # 1 accepted; W = 30
            v1(dev="alpha", ts=31, seq=1),  # 2 accepted; W = 31
            v1(dev="zeta", ts=5, seq=2),    # 3 [0,10): 31 >= 10 -> fully late, lateness 26
            v1(dev="alpha", ts=31, seq=1),  # 4 duplicate
            b"{",                           # 5 malformed_json
            b"",                            # 6 empty line -> malformed_json
            v1(dev="ghost", sensor="humidity"),  # 7 unknown_sensor: ghost gets no summary
        ]
        out = run(lines)
        # lines_in 7 = dropped 0 + invalid 3 + duplicates 1 + accepted 3
        # accepted 3 = on_time 2 + fully_late 1
        # accepted 3 x 1 window each = 2 on time (zeta and alpha [30,40)) + 1 late
        by_reason = dict.fromkeys(wo.REASONS, 0)
        by_reason.update(malformed_json=2, unknown_sensor=1)
        self.assertJsonEqual(out["accounting"], {
            "lines_in": 7, "dropped": 0, "invalid": 3, "invalid_by_reason": by_reason,
            "duplicates": 1, "accepted": 3, "on_time": 2, "fully_late": 1,
            "partially_late": 0, "late_assignments": 1, "on_time_assignments": 2,
            "windows_emitted": 2,
            "alerts_emitted": 0, "invariant_holds": True})
        self.assertJsonEqual(out["device_summary"], [  # sorted by device_id
            {"device_id": "alpha", "accepted": 1, "on_time": 1, "partially_late": 0,
             "fully_late": 0, "late_assignments": 0, "duplicates": 1, "max_lateness_ms": None},
            {"device_id": "zeta", "accepted": 2, "on_time": 1, "partially_late": 0,
             "fully_late": 1, "late_assignments": 1, "duplicates": 0, "max_lateness_ms": 26},
        ])


CONFIG_TOML = """\
[pipeline]
max_line_bytes = 1000
[time]
max_out_of_orderness_ms = 0
allowed_lateness_ms = 0
watermark_every_n_records = 1
max_future_skew_ms = 1000
[dedup]
horizon_ms = 1000
[limits]
max_keys = 100
[dq]
stuck_min_samples = 3
[[windows]]
name = "t10"
kind = "tumbling"
size_ms = 10
[[alerts]]
name = "hi"
window = "t10"
sensor = "flow"
metric = "max"
above = 1.5
"""


class CommandLineAndCompare(OracleTestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)

    def run_cli(self, script, *args):
        return subprocess.run([sys.executable, "-I", str(ORACLE_DIR / script), *map(str, args)],
                              capture_output=True, text=True)

    def test_compare_equality_is_type_and_bit_exact(self):
        c = compare.canonical
        self.assertNotEqual(c(1), c(1.0))           # integer vs float
        self.assertNotEqual(c(True), c(1))          # boolean vs integer
        self.assertNotEqual(c(-0.0), c(0.0))        # bit-exact floats
        self.assertNotEqual(c(0.1 + 0.2), c(0.3))
        self.assertEqual(c({"a": [1, None]}), c({"a": [1, None]}))

    def test_cli_output_and_compare_policy(self):
        (self.tmp / "in.jsonl").write_bytes(b"\n".join([
            v1(ts=5, seq=1, value=1), v1(ts=6, seq=2, value=2), b"oops",
            v1(ts=6, seq=2, value=2)]) + b"\n")
        (self.tmp / "cfg.toml").write_text(CONFIG_TOML, encoding="utf-8")
        a, b = self.tmp / "a", self.tmp / "b"
        result = self.run_cli("weir_oracle.py", "--input", self.tmp / "in.jsonl",
                              "--config", self.tmp / "cfg.toml", "--clock-ms", 10_000, "--out", a)
        self.assertEqual(result.returncode, 0, result.stderr)
        names = [*compare.JSONL_FILES, compare.ACCOUNTING_FILE]
        self.assertEqual(sorted(p.name for p in a.iterdir()), sorted(names))
        for name in names:
            self.assertNotIn(b"\r", (a / name).read_bytes())
        # window [0,10): values 1, 2 -> sum 3.0, max 2.0 > 1.5 -> one alert
        windows = (a / "windows.jsonl").read_text(encoding="utf-8")
        self.assertEqual(json.loads(windows)["sum"], 3.0)
        self.assertEqual((a / "alerts.jsonl").read_text(encoding="utf-8").count("\n"), 1)

        shutil.copytree(a, b)
        self.assertTrue(compare.compare_dirs(b, a)[0])
        self.assertEqual(self.run_cli("compare.py", b, a).returncode, 0)

        # `raw` is ignored in dead letters
        dl = json.loads((b / "dead_letters.jsonl").read_text(encoding="utf-8"))
        dl["raw"] = "something else"
        (b / "dead_letters.jsonl").write_text(json.dumps(dl) + "\n", encoding="utf-8")
        self.assertTrue(compare.compare_dirs(b, a)[0])

        # a float that differs in the last bit is a mismatch
        (b / "windows.jsonl").write_text(windows.replace('"sum": 3.0', '"sum": 3.0000000000000004'),
                                         encoding="utf-8")
        ok, report = compare.compare_dirs(b, a)
        self.assertFalse(ok)
        self.assertIn("windows.jsonl", "\n".join(line for line in report if "MISMATCH" in line))
        self.assertEqual(self.run_cli("compare.py", b, a).returncode, 1)

        # 3.0 written as 3 is a different JSON type
        (b / "windows.jsonl").write_text(windows.replace('"sum": 3.0', '"sum": 3'),
                                         encoding="utf-8")
        self.assertFalse(compare.compare_dirs(b, a)[0])
        (b / "windows.jsonl").write_text(windows, encoding="utf-8")
        self.assertTrue(compare.compare_dirs(b, a)[0])

        # missing late.jsonl on one side while the other side's file is empty
        self.assertEqual((a / "late.jsonl").stat().st_size, 0)
        (b / "late.jsonl").unlink()
        ok, report = compare.compare_dirs(b, a)
        self.assertFalse(ok)
        self.assertTrue(any("late.jsonl" in line and "empty" in line for line in report))

    def test_bad_config_is_rejected(self):
        (self.tmp / "in.jsonl").write_bytes(b"")
        (self.tmp / "cfg.toml").write_text(CONFIG_TOML + "below = 0.5\n", encoding="utf-8")
        result = self.run_cli("weir_oracle.py", "--input", self.tmp / "in.jsonl",
                              "--config", self.tmp / "cfg.toml", "--clock-ms", 0,
                              "--out", self.tmp / "out")
        self.assertEqual(result.returncode, 2)
        self.assertIn("exactly one of", result.stderr)


if __name__ == "__main__":
    unittest.main()
