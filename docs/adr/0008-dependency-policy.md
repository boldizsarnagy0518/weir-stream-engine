# ADR 0008: Few, mature dependencies; none in the core

- **Status:** accepted
- **Date:** 2026-12-20
- **Decided by:** written during the MVP implementation by the AI assistant; to be reviewed by the maintainer

## Context

Every dependency costs compile time, an audit surface and churn, and it is one more thing for a learner to understand. The brief asks for no experimental dependencies in the core and €0 cost.

## Decision

| Crate | Where | Why it is needed | Alternative rejected |
|---|---|---|---|
| (std only) | `weir-core` | The core is pure algorithms | — |
| `proptest` | `weir-core` dev | Property tests over random inputs | `quickcheck`: less maintained shrinking |
| `tokio` (rt, net, io-util, sync, macros, time, signal) | `weir-runtime` | TCP, bounded mpsc that works sync and async, Ctrl-C | `std::sync::mpsc`: no async side; `crossbeam-channel`: no async side |
| `tokio-util` | `weir-runtime` | `CancellationToken` | A hand-rolled flag plus `Notify`: more code to get right |
| `serde` (derive, rc) | runtime, telemetry | Output records, config | Hand-written JSON: error-prone |
| `serde_json` (arbitrary_precision) | `weir-telemetry` | JSON input and output | `simd-json`: needs `unsafe` (ADR 0011) and mutable input buffers |
| `toml` | `weir-telemetry` | Configuration | — |
| `clap` (derive) | `weir-telemetry` | CLI parsing and usage errors with exit code 2 | Hand parsing: worse error messages |

Not used:
- `anyhow` and `thiserror`: a few explicit error enums are enough.
- `tracing`: the engine writes a summary line and `metrics.json`, and logging can come later.
- `rand`: the generator needs a value stream that never changes between versions, so a ten-line SplitMix64 is used instead (`prng.rs`, checked against the reference sequence).

`serde_json`'s `arbitrary_precision` feature keeps number literals as text, so the validator can apply the JSON-integer rules exactly (for example, `-0` is an integer). It costs an allocation per number. Measure before replacing it.

## Consequences

- `weir-core` builds with no dependencies at all.
- A new dependency needs a row in this table.

## When to revisit

- Parsing dominates the profile of W1. Then consider a faster JSON parser that needs no `unsafe` in our code, or decoding without allocations.
