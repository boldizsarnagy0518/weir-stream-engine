# ADR 0011: `unsafe` is forbidden in the workspace

- **Status:** accepted
- **Date:** 2026-12-20
- **Decided by:** written during the MVP implementation by the AI assistant; to be reviewed by the maintainer

## Context

The brief prefers safe Rust and requires a compelling, documented justification for any `unsafe`.

## Decision

`unsafe_code = "forbid"` is set in the workspace lints, so any `unsafe` block is a compile error. Clippy also warns on `unwrap`/`expect` outside tests, and CI turns warnings into errors.

## Consequences

- There are no Windows or POSIX FFI calls from Rust. The peak memory of benchmark runs is measured by the Python harness from outside the process.
- No SIMD JSON parsers that need `unsafe` in our crate. Dependencies may contain `unsafe` internally (tokio, serde_json); that is accepted for mature crates.
- A future exception would need an ADR stating the safety invariants, and tests (and ideally Miri) exercising them.

## When to revisit

- A measured bottleneck that only `unsafe` can remove, with no safe crate that solves it.
