# Golden files

`input.ndjson` is a hand-written 28-line input (it ends without a final LF, and
line 3 ends with CRLF), run with `config.toml` and the clock `fixed:100000`.

| Line | What it exercises |
|---|---|
| 1–3, 6–7 | Accepted readings, v1 and v2, default and explicit `quality`, CRLF |
| 4 | Empty line → `malformed_json` |
| 5 | Exact duplicate of line 1 |
| 8 | Watermark advance to 11000 that fires the first windows |
| 9, 10 | Partially late (late in `[0,10000)` windows, on time in `s20 [0,20000)`) |
| 11 | Watermark to 25000; vibration 45.5 later triggers `vib_high` |
| 12 | Fully late: all three of its windows have closed |
| 13 | `key_budget`: the fourth stream with `max_keys = 3` |
| 14 | Value `-0` → −0.0, which becomes the window minimum |
| 15–25 | One line per remaining dead-letter reason |
| 26 | Repeated key (`"seq":"x","seq":5`): the last one wins; nested unknown field |
| 27 | Copy of line 8 after its dedup entry was evicted: accepted again, late, and visible as `seq_missing = -1` |
| 28 | Last line without LF |

`expected/` was written by the independent oracle:

```sh
python -I oracle/weir_oracle.py --input crates/weir-telemetry/tests/golden/input.ndjson \
  --config crates/weir-telemetry/tests/golden/config.toml --clock-ms 100000 \
  --out crates/weir-telemetry/tests/golden/expected
```

Before the files were committed, these values were checked by hand: the accounting
totals, every late record, the three alerts, both device summaries, and the window
aggregates. `hand_checked_facts` in `../golden.rs` repeats the most important ones, so a
wrong golden file cannot pass unnoticed. If the specification changes, regenerate with
the oracle and check the differences by hand again; never regenerate from the engine.
