# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versions follow semantic versioning once there is a release.

## [Unreleased]: MVP (milestone M0)

### Added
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
