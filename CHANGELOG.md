# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versions follow [semantic versioning](https://semver.org/); while the version is 0.x, a minor release may change behaviour or formats.

## [Unreleased]

## [0.1.0] - 2026-12-22

The first release: the MVP (milestone M0), listed under *Added*, and the changes made after its first independent review (commit `88ebce1`, 2026-12-21), listed first. The review was done by another AI model; its findings are referred to as F1–F12.

### Fixed
- **A failed stage now ends a TCP run at once** (F1). Before, a source with quiet clients noticed a failed stage only when a client sent the next line, which in the review took 300 s. Every stage after the source now cancels the source's token when it fails or panics (`weir_runtime::spawn_stage_cancel_on_failure`). Test: `tcp.rs::a_failed_stage_ends_the_run_while_clients_are_quiet`.
- **A failed run no longer leaves an earlier run's `accounting.json` and `metrics.json`** next to its own truncated outputs (F2). The sink removes them, and an `accepted.jsonl` that is now disabled, when it creates the outputs. Tests: `outputs.rs`.
- **The accounting invariant now detects a reading lost inside the window stage** (F6). `accepted = on_time + fully_late` held by construction, so a reading the window stage counted but added to no window went unnoticed. A third equation compares the window assignments with the `count` of the window records that reached the sink. Test: `pipeline::tests`; the golden files gained `on_time_assignments`.

### Changed
- `docs/SEMANTICS.md` v0.3: the third equation and the `on_time_assignments` field in `accounting.json` (§12, §16). The oracle implements it too.
- `RunOptions::sink_fail_after_records`: a test aid that makes the sink fail, used by the F1 test.
- CI builds and tests with Rust 1.85, the declared minimum, as well as the current stable.
- Documentation corrected where the review showed it claimed too much or too little:
  - GUARANTEES:
    - G1 names the integration tests that do not assert the invariant (F5);
    - G2 states the slow sink's real setup;
    - G3 is limited to `block`;
    - G5 states what the ground-truth test does not exercise (F10);
    - G7 states that unframed TCP bytes are discarded (F7), and that the CLI cannot stop a file run gracefully;
    - new G9 for failed stages;
    - the delivery table now says what a run removes at start.
  - LIMITATIONS, new items:
    - the global watermark across devices (F4);
    - idle TCP connections (F12);
    - unframed bytes on a TCP stop (F7);
    - dedup memory bounded in event time only (F8);
    - no device epoch for dedup (F9);
    - the shutdown deadline covering the final window flush (F3);
    - tests narrower than the guarantees.
  - Amendments to ADR 0003 (F4) and ADR 0005 (F3).
  - README and ARCHITECTURE wording on dedup memory (F8).
- Final check of the documentation (2026-12-22): current CI run and matrix result in GUARANTEES and LIMITATIONS, the boundary the oracle matrix rarely hits (LIMITATIONS 28), and which function joins the stages (ARCHITECTURE).
- BENCHMARKS: a paired regression check of `5d91268` against `88ebce1`. The results of 2026-12-20 are unchanged.

### Not changed (decisions for a later phase)
Per-source or per-device watermarks (F4), a device epoch in the dedup key (F9), a per-connection read timeout (F12), a progress-based shutdown deadline (F3) and framing buffered TCP bytes on a stop (F7). The weaker tests behind F5 and F10 are left as learning exercises for the maintainer.

### Added (the MVP, milestone M0)
- `weir-core`: event time, a bounded-out-of-orderness watermark generator, tumbling and sliding window assignment, keyed window state with lateness and firing, the `Summary` aggregate, and exact dedup with a watermark horizon. Std only; unit and property tests.
- `weir-runtime`: in-band `Message` (data, watermark, end-of-stream); bounded edges with `block` and `drop_newest` policies and metrics; bounded line framing; a file source; a TCP source (Tokio) with a connection limit and cancellation; stage threads with panic and timeout handling; a fixed or wall clock.
- `weir-telemetry`:
  - v1/v2 JSON validation with 12 ordered dead-letter reasons, and a key budget;
  - window aggregates with data-quality fields (`seq_missing`, `stuck`) and threshold alerts;
  - late and duplicate side outputs, per-device summary, an accounting invariant, `metrics.json`;
  - sequential and pipelined modes;
  - `weir` CLI: `run`, `gen`, `send`, `bench-latency`, `check-config`.
- Deterministic data generator with clean, disorder and faulty profiles, and a ground-truth sidecar.
- `docs/SEMANTICS.md` v0.2: the processing contract.
- `oracle/`: an independent Python reference implementation and comparison tool; `tools/oracle_matrix.py` for differential testing.
- Golden files, equivalence, ground-truth, backpressure, TCP and CLI integration tests.
- Benchmark harness (`bench/`) for W1–W4 throughput and peak memory, and open-loop W1 latency.
- ADRs 0001–0011, GUARANTEES, LIMITATIONS, DATA_SOURCES, BENCHMARKS, ARCHITECTURE.
