# ADR 0009: Two-step decoding, twelve ordered dead-letter reasons, no panics on data

- **Status:** accepted
- **Date:** 2026-12-20
- **Decided by:** written during the MVP implementation by the AI assistant; to be reviewed by the maintainer

## Context

Industrial gateways send malformed, mixed-version and out-of-range data. A bad record must never stop the pipeline, and the reason it was rejected has to be both deterministic and exact, so that the oracle can check it.

## Options considered

1. **Deserialise straight into a struct with serde.**
   - *Pros:* fast.
   - *Cons:* a repeated key is an error, not "last wins". Integer-vs-float typing follows serde's rules rather than the specification. Every failure collapses into one parser error, so the reason cannot be classified.
2. **Parse into `serde_json::Value`, then check fields in a fixed order.**
   - *Pros:* every rule of SEMANTICS §3 maps to one explicit check.
   - *Cons:* allocates a map per line.
3. **A schema registry with Avro or Protobuf.** Out of scope: the input is JSON from gateways that the project does not control.

## Decision

Option 2.
- The first failing check names the reason, in precedence order.
- Two versions are supported: v1 (`ts_ms`) and v2 (`event_time_ms`, `unit`, optional `quality`). The version is read from `schema_version`, and unknown fields are ignored. Adding a version means adding one branch.
- Bad input becomes a dead-letter record with its position and reason. `panic!` is reserved for bugs.
- Rules 11 (future timestamp) and 12 (key budget) need the ingest time and run state, so they run in the ingest stage after the stateless `decode`.

## Consequences

- Every reason has a unit test. The generator injects every reason except `key_budget`. The ground-truth tests check the counts per reason exactly.
- The decoding path is the main allocation cost of W1. Optimising it is deferred until it has been measured.

## When to revisit

- A third schema version. Then consider a table of version rules instead of branches.
- The profile shows `Value` construction dominating.
