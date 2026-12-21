# Weir oracle

An independent reference implementation of Weir's processing semantics, used to check
the engine's results for file input.

**Why it is independent.** It was written from `docs/SEMANTICS.md` (v0.1) alone, without
reading the engine's source code. When the two disagree, either one has a bug or the
specification has a gap. It is a single-pass, plain Python program (standard library
only, Python 3.11+) that favours readability over speed. Comments cite spec sections.

**What changed after the independent pass.** Writing the oracle surfaced 30 places
where v0.1 was ambiguous. They were settled in `docs/SEMANTICS.md` v0.2 (§15). The
oracle was then changed only where v0.2 decided differently from its first reading,
and those changes were made by the engine's author, so they are not independent:

- `-0` is a JSON integer, and as a value it becomes −0.0 (`NegativeZero`);
- nesting deeper than 127 levels and lone surrogate escapes are `malformed_json`, including in a
  key that a later duplicate replaces (`_pairs`, `_nesting_depth`);
- the `ValidationV02` tests cover these rules.

Version 0.3 (§16) added `on_time_assignments` to `accounting.json` and a third
equation to `invariant_holds` (`Oracle.finish`). That change was also made by the
engine's author.

Everything else is as the independent pass wrote it.

## Run it (from the `weir` directory)

```sh
python -I oracle/weir_oracle.py --input data.jsonl --config weir.toml --clock-ms 1700000000000 --out out/oracle
python -I oracle/compare.py out/engine out/oracle   # exit 0 = match, 1 = differences
```

`--clock-ms` is the fixed ingest time (§2), so run the engine with the same
`fixed:<ms>` clock. The oracle writes `windows.jsonl`, `late.jsonl`, `dead_letters.jsonl`,
`duplicates.jsonl`, `alerts.jsonl`, `device_summary.jsonl` and `accounting.json`.
`compare.py` applies §13: files are compared as multisets, values must have the same
JSON type, floats must be bit-for-bit equal, and dead letters are compared on `line`,
`offset` and `reason` only. A missing file is always an error.

## Tests

```sh
python -I -m unittest discover -s oracle/tests -v
```

The expected values in `tests/test_oracle.py` were worked out by hand from the
specification; the comments show the calculations.

## Not covered

- TCP input (`conn` positions) and the `wall` clock: the oracle reads one file with a fixed clock.
- `metrics.json`, `accepted.jsonl` and the `drop_newest` policy (`dropped` is always 0).
- Speed: it is meant for test-sized inputs (about 10 000 lines per second).
