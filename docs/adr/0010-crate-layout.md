# ADR 0010: Three crates: core, runtime, telemetry

- **Status:** accepted
- **Date:** 2026-12-20
- **Decided by:** written during the MVP implementation by the AI assistant; to be reviewed by the maintainer

## Context

The brief requires a clear separation between the domain-independent engine and industrial telemetry. Crate boundaries are the one separation the compiler enforces.

## Options considered

1. **One crate.** Simplest; but nothing stops domain code leaking into the engine.
2. **Three crates.**
   - `weir-core`: event time, watermarks, windows, aggregates and dedup. Std only, no I/O.
   - `weir-runtime`: messages, edges, backpressure, line framing, sources and stage threads. It knows nothing about sensors.
   - `weir-telemetry`: the wire format, validation, the window aggregate with DQ fields, alerts, the sink, the pipeline wiring, the generator and the CLI.
3. **More crates:** a separate generator, CLI and oracle crate. More boundaries than the code needs today.

## Decision

Option 2. The data generator lives in `weir-telemetry` as the `generator` module, because it produces telemetry. The Python oracle is outside the Cargo workspace on purpose.

## Consequences

- `weir-core` and `weir-runtime` could serve another domain. That claim is not demonstrated: there is no second domain.
- The `weir` binary is in `weir-telemetry`, so the engine crates have no CLI dependencies.

## When to revisit

- A second domain appears. Then check whether anything domain-specific has crept into the engine crates.
