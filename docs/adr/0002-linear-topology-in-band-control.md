# ADR 0002: Linear topology, in-band control messages, dedup next to the watermark

- **Status:** accepted
- **Date:** 2026-12-20
- **Decided by:** written during the MVP implementation by the AI assistant; to be reviewed by the maintainer

## Context

The semantics (docs/SEMANTICS.md §4–§7) depend on order:
- A reading is judged late against the watermark *before* that reading moves it.
- Dedup eviction happens when the watermark advances.
- End-of-input must fire every remaining window.

The architecture plan had a separate dedup step after the watermark assigner.

## Options considered

1. **Out-of-band control channel.** Watermarks travel on a separate channel. *Cons:* the two channels race. A watermark can overtake records sent before it, which is exactly the bug in-band watermarks exist to prevent.
2. **In-band control.** One `Message<T>` type on every edge: `Data(Vec<T>)`, `Watermark(EventTime)` and `EndOfStream`, so order is preserved by the channel itself. This is how Flink and Timely Dataflow carry watermarks and barriers.
3. **Dedup as its own stage between ingest and windows.** *Cons:* eviction needs the watermark, so the stage would have to receive watermarks and re-apply them, with a race about which readings it had already seen.
4. **Dedup in the ingest stage, next to the watermark generator.**

## Decision

Options 2 and 4.
- The ingest stage (T2) validates, admits keys, deduplicates and generates the watermark.
- When reading *n* advances the watermark, T2 flushes its batch (which contains *n*) and then sends `Watermark(W)`. The window stage therefore assigns *n* with the old watermark and fires afterwards, exactly as §5–§6 require.
- Eviction happens in T2 right after the advance, before reading *n + 1* is checked.
- At end of input T2 sends `Watermark(+∞)` and then `EndOfStream`.

## Consequences

- The topology is a straight line. Dead letters and duplicates travel through the window stage to the sink, so the sink stays a single consumer.
- A watermark advance flushes the current batch. With `watermark_every_n_records = 1` and in-order data, batches shrink to one record. That costs throughput. Measured afterwards (BENCHMARKS, experiment E1): N = 1 is 6.8% slower than N = 100 on W2.
- `Barrier` messages for checkpoints (Phase 5) can be added as a fourth variant with the same ordering guarantee.

## When to revisit

- When the pipeline becomes a graph (fan-out to several sinks, joins).
- If measurement shows the flush-per-advance cost dominates. Then carry watermarks inside batches, as a measured optimisation.
