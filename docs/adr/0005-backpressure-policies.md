# ADR 0005: Bounded edges, blocking by default, drop_newest only at the source

- **Status:** accepted
- **Date:** 2026-12-20
- **Decided by:** written during the MVP implementation by the AI assistant; to be reviewed by the maintainer

## Context

When the sink is slower than the source, something has to give. The options are:
- memory grows without bound;
- the producer slows down (backpressure);
- data is dropped (load shedding).

The project must show which one it does and account for every record.

## Options considered

1. **Unbounded channels.** *Cons:* memory grows until the process dies, and nobody upstream learns that the system is overloaded.
2. **Bounded channels that block.** The producer waits. On a TCP source, waiting means the connection task stops reading, the kernel receive buffer fills, the TCP window closes and the client's writes block. That is end-to-end backpressure with no extra protocol (the same idea as Flink's credit-based flow control).
3. **Bounded channels that drop.** *Drop oldest:* `tokio::sync::mpsc` cannot remove queued items. *Drop newest:* simple and counted.
4. **Spill to disk.** *Cons:* a durability feature in disguise; out of scope before the ingest log (Phase 5).

## Decision

- Every edge is bounded. Capacity is counted in messages (batches), not records. The default is 16 messages of up to 512 records.
- The default policy everywhere is `block`.
- `drop_newest` can be configured only for the source edge, applies only to `Data` messages (never to `Watermark` or `EndOfStream`), and every dropped record is counted in `accounting.dropped`.
- Each edge records messages and records sent, records dropped, how often it was full, the total time producers were blocked, and the largest queue depth.

## Consequences

- Memory held in queues is bounded by capacity × batch size × record size per edge.
- After the input ends, the stages only have to drain bounded queues, which is why a shutdown deadline (`pipeline.shutdown_timeout_ms`) is reasonable.
  *Amendment (2026-12-21):* this is incomplete. After the queues drain, the window stage fires every open window, which takes time in proportion to the number of open windows, not to the queue capacity. An independent review hit the deadline this way (600,000 open windows, a 300 ms deadline). The deadline is kept; LIMITATIONS records the gap.
- `drop_newest` breaks at-least-once delivery by design. GUARANTEES.md says so.
- Tests use a deliberately slow sink. They check that `block` never drops and produces the same files as a sequential run, and that `drop_newest` drops records while the accounting invariant still holds.

## When to revisit

- Benchmarks (BENCHMARK_PLAN experiment E2) show capacity has no effect on throughput beyond a small value. Then lower the default.
- A use case needs a freshness bound. Then add `drop_oldest` with a different queue type.
