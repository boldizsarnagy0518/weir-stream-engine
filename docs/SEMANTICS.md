# Processing semantics (v0.3)

This is the contract that both the engine and the independent oracle (`oracle/`) implement. For file input, the two must produce the same outputs under the comparison policy in §13. Any difference is a bug in one of them, or a gap in this document.

All times are integers in milliseconds since the Unix epoch (UTC). All counts are non-negative integers.

Version 0.2 settled gaps that the first independent oracle pass reported (§15). Version 0.3 adds a third accounting equation after an independent review (§16).

## 1. Input framing

- The input is a byte stream: a file, or one TCP connection. Lines are separated by LF (`0x0A`).
- A line is the bytes up to, but not including, the LF.
  - If the input does not end with LF, the remaining bytes form the last line, provided there is at least one byte.
  - If the input ends with LF, there is no extra empty line after it. An empty input has zero lines.
- If a line has **more than** `pipeline.max_line_bytes` bytes (counting every byte before the LF, including a trailing CR), the record is classified `line_too_long` (§3). A line of exactly `max_line_bytes` bytes is not too long.
- Otherwise one trailing CR (`0x0D`), if present, is removed. (This is not observable in compared outputs: CR is JSON whitespace anyway.)
- **Every line is one input record**, including empty lines. `lines_in` counts all of them.
- **Position.** For files: `line` is the 1-based line number and `offset` is the byte offset of the line's first byte from the start of the file. For TCP: `conn` is the 1-based connection number in accept order (connections rejected by `tcp.max_connections` get no number), and `line` is the 1-based line number within that connection.

## 2. Ingest clock

Every record gets an ingest time `ingest_ms` from the configured clock:
- `fixed:<ms>`: every record gets the same value. Required for deterministic runs and used by the oracle.
- `wall`: the Unix time in milliseconds when the source read the record. Not deterministic.

The ingest time is used only by the future-timestamp check (§3, rule 11). It appears in no output.

## 3. Decoding and validation

The checks run in this order; the **first** one that fails determines the reason. A record that fails a check becomes a **dead letter** with that reason.

| # | Reason | Condition |
|---|---|---|
| 1 | `line_too_long` | See §1. |
| 2 | `invalid_utf8` | The line is not valid UTF-8. |
| 3 | `malformed_json` | The text is not exactly one JSON value (RFC 8259), or the value is not an object. Surrounding JSON whitespace (space, tab, CR, LF) is allowed. Also malformed: empty and whitespace-only lines; a leading byte-order mark; the tokens `NaN`, `Infinity` and `-Infinity`; any number literal, integer or not, whose value rounds to ±infinity as a 64-bit float (`2e308`, or a 1 followed by 400 zeros; underflow such as `1e-400` is fine); a string escape that encodes an unpaired UTF-16 surrogate (`"\ud800"`; a valid pair such as `"\ud83d\ude00"` is fine); nesting deeper than **127** levels, where the record object itself is level 1 and every array or object inside counts. These checks apply to the whole text, including fields that are otherwise ignored and earlier copies of a repeated key. If an object repeats a key, the **last** occurrence wins; that is not an error. |
| 4 | `unsupported_schema_version` | `schema_version` is missing, is not a JSON integer, or is not `1` or `2`. |
| 5 | `schema_mismatch` | A field required by that version is missing, `null`, of the wrong JSON type, or (for integers) outside its range. See the field table below. |
| 6 | `empty_device_id` | `device_id` is the empty string. No trimming is done. |
| 7 | `unknown_sensor` | `sensor` is not exactly one of `pressure`, `temperature`, `vibration`, `flow`. |
| 8 | `unit_mismatch` | Version 2 only: `unit` is not the sensor's canonical unit (table below). |
| 9 | `out_of_range` | `value` is outside the sensor's inclusive range (table below). |
| 10 | `timestamp_out_of_range` | The event time is `< 0` or `> 4102444800000` (2100-01-01T00:00:00Z). |
| 11 | `future_timestamp` | The event time is `> ingest_ms + time.max_future_skew_ms`. |
| 12 | `key_budget` | The stream key `(device_id, sensor)` has not been admitted before, and the number of admitted keys already equals `limits.max_keys`. Otherwise the key is admitted if it is new. Admitted keys are never released during a run. |

**JSON types.**
- A **JSON integer** is a number literal written without a fraction and without an exponent (`5`, `-3`, `-0`; not `5.0`, `5e0`). Booleans are not integers. `-0` is the integer 0.
- A **JSON number** is any number literal, converted to the nearest 64-bit float (correctly rounded). The literal `-0` converts to −0.0. Range checks (rule 9) apply to the converted value, so `400.00000000000001` is in range for pressure and −0.0 is in range when the minimum is 0.
- A **JSON string** is a string.

**Fields by schema version.** Fields not listed are ignored, including the other version's field names.

| Field | Version 1 | Version 2 | Type and range |
|---|---|---|---|
| `schema_version` | required | required | integer: `1` or `2` |
| `device_id` | required | required | string |
| `sensor` | required | required | string |
| `ts_ms` | required (event time) | ignored | integer, signed 64-bit range |
| `event_time_ms` | ignored | required (event time) | integer, signed 64-bit range |
| `seq` | required | required | integer in `[0, 2^64 − 1]` |
| `value` | required | required | number |
| `unit` | ignored | required | string |
| `quality` | ignored | optional, default `"good"` | string: `"good"`, `"uncertain"` or `"bad"` (case-sensitive). Present but `null` or any other value is a `schema_mismatch`. |
| `gateway_id` | required | required | string |

**Sensors.**

| Sensor | Canonical unit (v2) | Valid range (inclusive) |
|---|---|---|
| `pressure` | `bar` | 0 to 400 |
| `temperature` | `celsius` | −40 to 200 |
| `vibration` | `mm_s` | 0 to 50 |
| `flow` | `l_min` | 0 to 500 |

A record that passes all twelve checks becomes a **reading** with: `device_id`, `sensor`, event time (`ts_ms` in v1, `event_time_ms` in v2), `seq`, `value`, `gateway_id` and `quality` (always `"good"` for v1).

## 4. Deduplication

- The dedup key is `(device_id, sensor, seq)`. Sequence numbers count per stream, where a stream is one `(device_id, sensor)` pair.
- The **dedup set** holds `(key, event_time)` for accepted readings that have not been evicted yet.
- If a reading's key is in the set, the reading is a **duplicate**. It is not accepted, it is written to the duplicates output, and the set does not change. The first copy wins, even if the values differ.
- Otherwise the reading is **accepted** and `(key, event_time)` is inserted.
- **Eviction.** Whenever the watermark advances to `W` (§5), remove every entry with `event_time < W − dedup.horizon_ms`. Eviction happens only at an advance: an entry that is already older than the cutoff stays (and keeps catching duplicates) until the next advance.
- Consequence: a duplicate that arrives after its first copy was evicted is accepted again. It is not detected, and usually turns out late.

## 5. Watermark

Parameters: `B = time.max_out_of_orderness_ms`, `N = time.watermark_every_n_records`.

The watermark `W` means: *all events with `event_time < W` have arrived.* It is a heuristic; events that break it are handled as late (§6).

- **Initial state:** `W = −∞` (represented as the minimum signed 64-bit integer, `-9223372036854775808`), `max_seen` undefined, `count = 0`.
- **After each accepted reading** (and after that reading has been assigned to windows, §6):
  1. `max_seen = max(max_seen, event_time)`; `count = count + 1`.
  2. If `count == N`: set `count = 0` and `candidate = max_seen − B`. If `candidate > W`, then `W = candidate`, and:
     1. fire windows (§7);
     2. evict dedup entries (§4).
- Duplicates and dead letters do not affect the watermark.
- **End of input:** `W = +∞`, and every remaining window fires (§7).
- `W` never decreases.

## 6. Window assignment and lateness

Each window spec has a `name`, a `size` and a `slide`. A tumbling window has `slide = size`.

**Assignment.** An event with time `t` belongs to every window `[s, s + size)` where `s` is a multiple of `slide` and `s ≤ t < s + size`. There are exactly `size / slide` of them (§14 requires `slide` to divide `size`). Windows are half-open: an event at exactly `s + size` belongs to the next window. Window starts can be negative: with size 10 and slide 5, an event at `t = 2` belongs to `[−5, 5)` and `[0, 10)`.

**Lateness.** Let `L = time.allowed_lateness_ms`, and let `W` be the current watermark *before* the reading updates it (§5). For each accepted reading, for each window spec in configuration order, and for each assigned window `w` in ascending order of start:
- if `W ≥ w.end + L`, the assignment is **late**: it is not accumulated;
- otherwise the assignment is **on time**: the reading is added to that window's state for the key `(device_id, sensor)`.

**Classification of an accepted reading:**
- **fully late:** it has at least one assignment, and all of its assignments are late;
- **partially late:** at least one assignment is late and at least one is on time;
- **on time:** everything else, including readings with no assignments at all (when no window specs are configured).

Partially late readings count as on time in the accounting (§12). Every reading with at least one late assignment produces one late record (§10).

## 7. Firing

- A window `(spec, key, w)` that holds state fires when `W ≥ w.end + L`: at the first watermark advance where this holds, or at the end of input.
- It fires once, emits one window record (§10), and its state is dropped.
- A window holds state only after its first on-time assignment, so empty windows are never emitted.

## 8. Window aggregates and data-quality fields

Computed over the window's on-time readings, in arrival order:

| Field | Definition |
|---|---|
| `count` | Number of readings |
| `sum` | 64-bit float sum: start from `0.0`, add each value in arrival order |
| `min`, `max` | The first value initialises both; a later value replaces `min` only if strictly less, and `max` only if strictly greater. So −0.0 and 0.0 keep whichever came first |
| `mean` | `sum / count`, one 64-bit float division |
| `seq_min`, `seq_max` | Smallest and largest `seq` |
| `seq_missing` | `(seq_max − seq_min + 1) − count`, an exact signed integer (it can exceed the 64-bit range when `seq` spans it). Positive: gaps inside the window. Negative: undetected duplicates inside the window |
| `stuck` | `true` if `count ≥ dq.stuck_min_samples` and `min == max` |

## 9. Alerts

- An alert rule has a `name`, a `window` (spec name), a `sensor`, a `metric` (`mean`, `min` or `max`), and exactly one of `above` or `below`.
- For each window record, check every rule in configuration order whose `window` and `sensor` match the record.
- The rule fires if `metric_value > above`, or if `metric_value < below`. Both comparisons are strict. The threshold is converted to a 64-bit float first.
- Each firing emits one alert record.

## 10. Output records

Each output file is JSON Lines: one JSON object per line. Field order within an object is not significant.

**Number types.** `sum`, `min`, `max`, `mean`, alert `value` and `threshold` are written as JSON floats (with a fraction or an exponent, e.g. `3.0`). Counts, times, `seq` and `seq_missing` are written as JSON integers. Records have exactly the fields listed below.

**`windows.jsonl`:** one record per fired window.
`window` (spec name), `device_id`, `sensor`, `start_ms`, `end_ms`, `count`, `sum`, `min`, `max`, `mean`, `seq_min`, `seq_max`, `seq_missing`, `stuck`.

**`late.jsonl`:** one record per accepted reading with at least one late assignment.
`line`, `offset`, `device_id`, `sensor`, `seq`, `event_time_ms`, `watermark_ms` (`W` at arrival), `fully_late` (boolean), `late_windows`: a list of `{window, start_ms, end_ms}`, ordered by spec order and then by start.

**`dead_letters.jsonl`:** one record per dead letter.
`line`, `offset`, `reason`, `raw`. `raw` is a human-readable excerpt of at most the first 256 bytes of the line, decoded lossily; it is not part of the contract.

**`duplicates.jsonl`:** one record per duplicate.
`line`, `offset`, `device_id`, `sensor`, `seq`, `event_time_ms`.

**`alerts.jsonl`:** one record per alert.
`rule`, `window`, `device_id`, `sensor`, `start_ms`, `end_ms`, `metric`, `value`, `threshold`, `direction` (`"above"` or `"below"`).

**`device_summary.jsonl`:** one record per `device_id` that has at least one accepted reading, written at the end of input, sorted by `device_id`.
`device_id`, `accepted`, `on_time`, `partially_late`, `fully_late`, `late_assignments`, `duplicates`, `max_lateness_ms`. As in §12, partially late readings are counted in `on_time` (and also in `partially_late`), so `accepted = on_time + fully_late` per device. `max_lateness_ms` is the largest `W − event_time` over the device's readings that had at least one late assignment, where `W` is the watermark at the reading's arrival (the late record's `watermark_ms`), or `null` if there were none.

**`accounting.json`:** a single JSON object (§12).

For TCP input, `offset` is replaced by `conn` in `late`, `dead_letters` and `duplicates`.

## 11. What is not covered

- The engine also writes `metrics.json` (wall-clock times, throughput, queue statistics). It is not deterministic and not part of the contract.
- With `output.write_accepted = true`, it writes `accepted.jsonl`. That is not part of the oracle comparison.

## 12. Accounting

```
lines_in      = dropped + invalid + duplicates + accepted
accepted      = on_time + fully_late
accepted × A  = on_time_assignments + late_assignments
```

`A` is the number of windows each reading is assigned to: the sum of `size / slide` over all window specs, so 1 for each tumbling spec (§6). Every assignment is either late or on time, and every on-time assignment ends up in exactly one window record, where it adds 1 to `count` (§7, §8).

`accounting.json` fields:
- `lines_in`, `dropped`, `invalid`;
- `invalid_by_reason`: an object with **all twelve** reasons from §3 as keys, including those with a count of 0;
- `duplicates`, `accepted`, `on_time`, `fully_late`, `partially_late`, `late_assignments`;
- `on_time_assignments`: the sum of `count` over all window records;
- `windows_emitted`, `alerts_emitted`;
- `invariant_holds` (boolean): all three equations hold. The engine computes the terms at different stages (`lines_in` and `dropped` at the source, `invalid`, `duplicates` and `accepted` at ingest, the classification and `late_assignments` at the window stage, `on_time_assignments` from the window records the sink wrote) and also checks that every record each stage produced reached the next, so a lost record makes it `false`. The output files checked this way are dead letters, duplicates, windows, alerts, late records (one per reading in `partially_late` or `fully_late`) and, when enabled, accepted readings. Device summaries are not checked.
- The second equation cannot fail on its own, because a reading that is not fully late is counted as on time. The third one is what detects a reading that the window stage counted but added to no window.

`dropped` counts records discarded by the `drop_newest` backpressure policy before validation. It is always 0 for the oracle and under the `block` policy.

## 13. Comparison policy (engine vs oracle)

- Each output file is compared as a **multiset** of records, after sorting both sides by these keys:

  | File | Sort key |
  |---|---|
  | `windows` | `window`, `device_id`, `sensor`, `start_ms` |
  | `late`, `dead_letters`, `duplicates` | `line` |
  | `alerts` | `rule`, `window`, `device_id`, `sensor`, `start_ms` |
  | `device_summary` | `device_id` |

- Values are compared after JSON parsing. Integers, strings, booleans and `null` must be equal, and the JSON type must match (`3` differs from `3.0`). Floats must be **bit-for-bit** equal (so −0.0 differs from 0.0), which holds because both sides sum in the same order. A record with an extra or a missing field differs.
- `dead_letters` compares `line`, `offset` and `reason` only. `raw` is ignored.
- `accounting.json` must be equal field by field.
- `metrics.json` and `accepted.jsonl` are not compared.

## 14. Configuration read by the oracle

The engine's TOML configuration; the oracle reads only these keys:

| Key | Meaning |
|---|---|
| `pipeline.max_line_bytes` | §1 |
| `time.max_out_of_orderness_ms` (B) | §5 |
| `time.allowed_lateness_ms` (L) | §6, §7 |
| `time.watermark_every_n_records` (N) | §5 |
| `time.max_future_skew_ms` | §3 rule 11 |
| `dedup.horizon_ms` | §4 |
| `limits.max_keys` | §3 rule 12 |
| `[[windows]]`: `name`, `kind` (`"tumbling"` or `"sliding"`), `size_ms`, `slide_ms` (sliding only) | §6 |
| `dq.stuck_min_samples` | §8 |
| `[[alerts]]`: `name`, `window`, `sensor`, `metric`, `above` or `below` | §9 |

The ingest clock is not a configuration key: the engine takes `--clock fixed:<ms>` and the oracle `--clock-ms <ms>`, and comparisons must use the same value.

**Valid configurations.** The engine rejects anything else at start-up (exit code 2); the oracle need not check these, because only valid configurations are compared.
- `pipeline.max_line_bytes`, `time.watermark_every_n_records`, `limits.max_keys`, `dq.stuck_min_samples`: at least 1.
- `time.max_out_of_orderness_ms`, `time.allowed_lateness_ms`, `time.max_future_skew_ms`, `dedup.horizon_ms`: from 0 to 3,155,760,000,000 (100 years).
- Windows: unique, non-empty names. `tumbling` takes `size_ms` and no `slide_ms`; `sliding` requires `slide_ms`. `size_ms` from 1 to 3,155,760,000,000, `slide_ms` at least 1 and dividing `size_ms`.
- Alerts: unique, non-empty names; `window` names a defined window; `sensor` is one of the four sensors; `metric` is `mean`, `min` or `max`; exactly one of `above` or `below`, a finite number.
- Unknown keys are errors.

With these limits and event times within rule 10, no time arithmetic comes near the 64-bit bounds. (The engine still uses saturating arithmetic, so an extreme clock value cannot overflow.)

Every other key (batching, channel capacity, backpressure policy, output options) changes performance or I/O, never the results, with one exception: `drop_newest` can drop records under load.

## 15. Changes from v0.1

Prompted by the first independent oracle pass, which reported 30 ambiguities. None changes a result for the generator's data; each one settles an edge case.

- §1: "longer than" means strictly more bytes than `max_line_bytes`.
- §3 rule 3: malformed also covers a byte-order mark, unpaired surrogate escapes, nesting deeper than 127 levels, and overflowing integer literals; the checks apply to discarded duplicate keys too.
- §3 types: `-0` is the integer 0 and converts to −0.0 as a number; range checks apply after conversion; `quality` is case-sensitive.
- §4: eviction happens only when the watermark advances.
- §6: negative window starts exist; `slide` must divide `size`.
- §8–§10: exact `seq_missing`, number types in outputs, `device_summary.on_time` includes partially late readings, `max_lateness_ms` uses the watermark at arrival.
- §12–§14: what `invariant_holds` checks, bit-exact float comparison with JSON types, valid configuration ranges, and the clock flag.

## 16. Changes from v0.2

Prompted by an independent review of the MVP (2026-12-21), which showed that a reading lost inside the window stage left `invariant_holds` true.

- §12: the third equation, `accepted × A = on_time_assignments + late_assignments`, and the `on_time_assignments` field. No other output changes.
