# ADR 0006: Exact deduplication, forgotten after a watermark-based horizon

- **Status:** accepted
- **Date:** 2026-12-20
- **Decided by:** written during the MVP implementation by the AI assistant; to be reviewed by the maintainer

## Context

Gateways retry, so the same reading `(device_id, sensor, seq)` can arrive twice. Remembering every key forever makes memory grow with the length of the run. Dedup state therefore has to be bounded somehow.

## Options considered

1. **Remember forever.** Exact, but memory is unbounded.
2. **Probabilistic filter (Bloom, cuckoo).** Fixed memory, but false positives drop *unique* readings silently. That is the wrong failure mode for a data-quality product.
3. **Time-to-live on wall-clock time.** Bounded, but not deterministic.
4. **Exact set, evicted by event time against the watermark.** An entry is forgotten once `event_time < W − H`. Memory is bounded by the readings inside the horizon.

## Decision

Option 4. `Deduplicator` keeps a `BTreeMap<key, event_time>` for lookups and a `BTreeSet<(event_time, key)>` for eviction in time order. Eviction runs only when the watermark advances.

## Consequences

- A duplicate is always detected if it arrives within `B + H` of its original's event time. The generator's ground truth records the largest such delay, and the tests check that every injected duplicate is caught.
- A duplicate arriving later than that is accepted again. It is not counted as a duplicate. It shows up as `seq_missing < 0` in its window, or as a late record. The golden test contains one such case on purpose.
- Every key is stored twice and its `String` is cloned on insert. That allocates on every accepted reading, and is a candidate for optimisation once measured.

## When to revisit

- Memory measurements on high-cardinality workloads (W5 in BENCHMARK_PLAN) show dedup state dominating.
- A source offers stronger guarantees (offsets, idempotent producers). Then deduplicate by offset instead.
