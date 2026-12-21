# ADR 0007: Window state as BTreeMap<end, BTreeMap<key, aggregate>>

- **Status:** accepted
- **Date:** 2026-12-20
- **Decided by:** written during the MVP implementation by the AI assistant; to be reviewed by the maintainer

## Context

The window stage must:
- add each reading to `size/slide` windows for its key;
- fire every window with `end + L ≤ W` whenever the watermark advances;
- do both in a deterministic order (ADR 0004).

## Options considered

1. **`HashMap<(key, window), aggregate>`.** O(1) updates. Firing needs a scan of all state, or a second index, and the iteration order is random.
2. **Timer service or timer wheel.** Efficient firing, more machinery, and a structure a learner has to understand first.
3. **Per-key list of windows.** Firing still has to visit every key.
4. **`BTreeMap<end, BTreeMap<key, aggregate>>`.** Firing pops the first entries while `end + L ≤ W`, so the cost is proportional to the windows that fire. The order is end, then key, which is deterministic.

## Decision

Option 4 (`weir_core::KeyedWindows`). A key is cloned only when a new window is opened for it.

## Consequences

- An update costs O(log E + log K) for E distinct window ends and K keys per end. A hash map would cost O(1). The difference has not been measured yet.
- Firing order is deterministic without sorting.
- Memory is one map entry per open (key, window) pair. Live and peak counts appear in `metrics.json`.

## When to revisit

- Profiling W2/W3 shows the B-tree updates dominating. The candidate then is a hash map per window end, which keeps the outer B-tree for firing order.
