# Architecture Decision Records

One file per significant decision, using `0000-template.md`. Each records the options that were rejected and when to revisit it.

| ADR | Decision |
|---|---|
| [0001](0001-threading-model.md) | One OS thread per stage; async only at the network edge |
| [0002](0002-linear-topology-in-band-control.md) | Linear topology, in-band control messages, dedup next to the watermark |
| [0003](0003-event-time-conventions.md) | Event-time conventions |
| [0004](0004-determinism-and-differential-testing.md) | Deterministic outputs and differential testing against an independent oracle |
| [0005](0005-backpressure-policies.md) | Bounded edges, blocking by default, drop_newest only at the source |
| [0006](0006-exact-dedup-with-watermark-horizon.md) | Exact deduplication, forgotten after a watermark-based horizon |
| [0007](0007-window-state-structure.md) | Window state as BTreeMap<end, BTreeMap<key, aggregate>> |
| [0008](0008-dependency-policy.md) | Few, mature dependencies; none in the core |
| [0009](0009-validation-and-dead-letters.md) | Two-step decoding, twelve ordered dead-letter reasons, no panics on data |
| [0010](0010-crate-layout.md) | Three crates: core, runtime, telemetry |
| [0011](0011-no-unsafe.md) | `unsafe` is forbidden in the workspace |
