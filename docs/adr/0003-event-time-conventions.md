# ADR 0003: Event-time conventions

- **Status:** accepted
- **Date:** 2026-12-20
- **Decided by:** written during the MVP implementation by the AI assistant; to be reviewed by the maintainer

## Context

Windowing over sensor data needs answers to:
- When is a window complete?
- What happens to data that arrives after that?
- How are window boundaries aligned?

The answers must be reproducible: replaying the same file must give the same output.

## Options considered

1. **Watermark source.** A periodic watermark on a wall-clock timer (Flink's default, 200 ms), or a watermark recomputed every *N* accepted records. A timer makes results depend on processing speed, so two runs of the same file can fire windows at different points. A record count does not.
2. **Watermark formula.** Bounded out-of-orderness, `W = max_seen − B` (Flink's `forBoundedOutOfOrderness`), or per-key watermarks, or punctuation in the data. Per-key watermarks hold back output when one key is idle. Punctuation requires the producers to cooperate.
3. **Window alignment.** Aligned to the Unix epoch, or to the first event. First-event alignment depends on arrival order, so it is not reproducible.
4. **Late data.** Drop silently; route to a side output; or update already-emitted results (retractions). Silent drops hide data loss. Retractions need a changelog-capable sink.

## Decision

- `W = max_seen − B`, recomputed after every `N` accepted readings, never decreasing. `W = −∞` (`i64::MIN`) initially, `+∞` (`i64::MAX`) at end of input.
- Windows are half-open `[start, end)` and aligned to the epoch: starts are multiples of `slide` (using `rem_euclid`, so negative times work).
- A window closes, and an assignment to it is late, when `W ≥ end + L`.
- Late assignments are not accumulated. Every reading with at least one late assignment produces a record in `late.jsonl`.
- Duplicates and dead letters do not move the watermark.

## Consequences

- Results are a pure function of the input order and the configuration (see ADR 0004).
- **One watermark for the whole stream.** With several TCP connections, a slow connection's data is judged against a watermark pushed forward by the fast ones, and turns up as late. Per-source watermarks with a minimum across sources are the standard fix (Flink, Kafka Streams stream time). They are not implemented; see LIMITATIONS.
- An idle stream does not hold the watermark back. Equally, there is no idle-source timeout: if *all* input stops, windows wait for more data or end of input.
- Allowed lateness `L` keeps windows open longer, at the cost of later output. No retractions are emitted.

## Amendment (2026-12-21)

An independent review showed that the consequence above is wider than multi-connection TCP. The watermark is global across *devices*, so with file input too, a device whose clock runs ahead (within `max_future_skew_ms`) makes other devices' in-order readings late. The decision stands; LIMITATIONS and GUARANTEES now describe it this way.

## When to revisit

- Multi-connection TCP ingestion becomes a real use case: add per-connection watermarks.
- Users need corrected results for late data: add retractions or upserts.
