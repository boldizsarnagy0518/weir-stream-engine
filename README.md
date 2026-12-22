# Weir

[![CI](https://github.com/boldizsarnagy0518/weir-stream-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/boldizsarnagy0518/weir-stream-engine/actions/workflows/ci.yml)

Weir is a small, single-process stream processor for industrial sensor telemetry, written in Rust. It reads newline-delimited JSON from a file or over TCP, rejects bad records with an exact reason, drops duplicates, groups readings into event-time windows, and writes window statistics, data-quality signals, alerts and every late or rejected record as JSON Lines files. Every input line is accounted for.

It is a learning and portfolio project, built to show stream-processing fundamentals with a precise, tested contract. It is not a replacement for Flink, Kafka Streams or Arroyo.

> **Status:** v0.1.0, the MVP (milestone M0). Single machine, no durability, no exactly-once. See [Guarantees](docs/GUARANTEES.md) and [Limitations](docs/LIMITATIONS.md).

## What it does

- **Validation:** two schema versions; 12 dead-letter reasons, checked in a fixed order (malformed JSON, out of range, future timestamp, too many streams, …).
- **Deduplication** of `(device_id, sensor, seq)`, with memory bounded by a watermark-based horizon (bounded in event time, not in entries).
- **Event time:**
  - bounded out-of-orderness watermarks;
  - tumbling and sliding windows aligned to the epoch;
  - allowed lateness;
  - late readings go to a side output, never silently lost.
- **Per-window statistics:** count, sum, min, max, mean, plus data-quality fields: sequence gaps (`seq_missing`) and stuck sensors (`stuck`).
- **Threshold alerts** on window metrics, and a summary per device.
- **Bounded queues** between four threads, with blocking backpressure or counted load shedding.
- **Deterministic:** with a fixed clock, the same file gives byte-identical output, in threaded or sequential mode.

The contract is written down in [docs/SEMANTICS.md](docs/SEMANTICS.md). It is checked against an independent Python implementation ([oracle/](oracle/)) on 450 generated cases.

## Quick start

Requires Rust 1.85 or newer. That is the declared minimum, matching the dependencies; CI builds and tests with 1.85 and with the current stable. Python 3.11+ is needed only for the oracle and the benchmark scripts.

```sh
cargo build --release

# 1. Generate 100k synthetic readings with disorder, duplicates and invalid lines
./target/release/weir gen --profile faulty --events 100000 --devices 100 --out data/in.ndjson

# 2. Process them (a fixed clock makes the run reproducible)
./target/release/weir run --config config/weir.toml --input data/in.ndjson --out data/out --clock fixed:1798761600000

# 3. Or stream over TCP: start the listener, then send from a second terminal
./target/release/weir run --config config/weir.toml --tcp --exit-after-connections 1 --out data/out-tcp
./target/release/weir send --input data/in.ndjson --addr 127.0.0.1:7878
```

`data/in.truth.json` holds what the generator injected (invalid lines per reason, duplicates, sequence gaps), so you can check the counts in `data/out/accounting.json` against it.

### Outputs

| File | One record per |
|---|---|
| `windows.jsonl` | Closed window per (device, sensor): count, sum, min, max, mean, `seq_missing`, `stuck` |
| `alerts.jsonl` | Window whose metric crossed a configured threshold |
| `late.jsonl` | Reading that arrived after at least one of its windows had closed |
| `dead_letters.jsonl` | Rejected line: position, reason, first 256 bytes |
| `duplicates.jsonl` | Dropped duplicate |
| `device_summary.jsonl` | Device: accepted, late, duplicates, largest lateness |
| `accepted.jsonl` | Accepted reading (only if `output.write_accepted = true`) |
| `accounting.json` | Line counts and whether the accounting invariant holds. Written only when the run completes |
| `metrics.json` | Timing, queue statistics and state sizes (the only non-deterministic output) |

Every run truncates the output files first and removes an earlier run's `accounting.json` and `metrics.json`, so after a failed run those two files are missing.

### Commands and exit codes

| Command | Purpose |
|---|---|
| `weir run` | Process a file (`--input`) or TCP (`--tcp`); `--sequential` runs without threads |
| `weir gen` | Generate synthetic input (`--profile clean\|disorder\|faulty`, `--seed`) with ground truth |
| `weir send` | Send a file to a TCP listener, optionally at `--rate` lines/s |
| `weir bench-latency` | Measure in-process open-loop latency |
| `weir check-config` | Validate a configuration file |

| Exit code | Meaning |
|---|---|
| 0 | Success |
| 1 | Runtime error (I/O, a stage failed) |
| 2 | Invalid configuration or usage |
| 3 | Run finished but the accounting invariant does not hold (a bug) |
| 4 | Stages did not stop within `pipeline.shutdown_timeout_ms`; outputs may be incomplete |

Configuration reference: [config/weir.toml](config/weir.toml) and SEMANTICS §14.

## Performance (one laptop, measured)

On 2026-12-20, on a laptop i5-1335U under Windows 11, with 1M readings from 4,000 streams: about **290k lines/s** pass-through and **274k lines/s** with 5-minute sliding windows (median of 5 runs). Peak working set was 73–82 MiB. In-process latency at 50k records/s had a p99 of about 0.16 ms. The bottleneck is the parsing and validation stage. The code has changed since; a paired check on 2026-12-22 showed no slowdown.

Methodology, every raw run, and what the numbers do *not* show are in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## Repository layout

```
crates/
  weir-core/        event time, watermarks, windows, aggregates, dedup (std only)
  weir-runtime/     messages, bounded edges, line framing, file/TCP sources, stage threads
  weir-telemetry/   schema and validation, window operator, sink, pipeline, generator, `weir` CLI
oracle/             independent Python reference implementation + comparison tool
tools/              oracle_matrix.py: engine vs oracle over many generated cases
bench/              benchmark configs, scripts and raw results
config/             default configuration
docs/               semantics, architecture, ADRs, guarantees, limitations, benchmarks
```

## Documentation

- [SEMANTICS.md](docs/SEMANTICS.md): the processing contract
- [ARCHITECTURE.md](docs/ARCHITECTURE.md): threads, crates, state and lifecycle
- [adr/](docs/adr/README.md): 11 decisions, with the alternatives that were rejected
- [GUARANTEES.md](docs/GUARANTEES.md): what is guaranteed, and how each claim is tested
- [LIMITATIONS.md](docs/LIMITATIONS.md): known limitations and technical debt
- [BENCHMARKS.md](docs/BENCHMARKS.md): method and raw results
- [DATA_SOURCES.md](docs/DATA_SOURCES.md): all data is synthetic
- [AUDIT_HANDOFF.md](AUDIT_HANDOFF.md): material for an independent review

## Build and test

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace                                  # unit, property, golden, equivalence, TCP, CLI tests
python -I -m unittest discover -s oracle/tests          # oracle self-tests
cargo build --release && python -I tools/oracle_matrix.py --seeds 50   # 450 differential cases, 3-8 min
```

## Licence

Licensed under either of [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.

## AI assistance

The following were written by an AI coding assistant (Anthropic's Claude), working under the maintainer's direction and constraints:
- the code in `crates/`;
- the tests;
- the benchmark harness;
- the documentation, including this README and the ADRs.

The Python oracle was written by a separate AI agent from the specification alone, without access to the engine's code. The maintainer set the goals and constraints, reviews the work, and is studying the codebase in order to maintain and extend it. Claims in this repository are backed by tests or raw measurements in the repository. Where they are not, the documents say so.
