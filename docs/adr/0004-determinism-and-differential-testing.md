# ADR 0004: Deterministic outputs and differential testing against an independent oracle

- **Status:** accepted
- **Date:** 2026-12-20
- **Decided by:** written during the MVP implementation by the AI assistant; to be reviewed by the maintainer

## Context

The project promises specific processing semantics. Unit tests check the cases their author thought of. The strongest affordable check is a second, independent implementation: same specification, different code and language, outputs compared on many generated inputs.

That only works if both sides are deterministic. Three things threaten that:
- floating-point sums depend on the order of addition;
- hash-map iteration order is random;
- the wall clock.

## Options considered

1. **Tolerance-based float comparison** (`|a − b| < ε`). *Cons:* hides real ordering bugs, and there is no principled ε for sums of arbitrary magnitude.
2. **Compensated summation (Kahan/Neumaier).** More accurate sums, but the oracle would need the identical algorithm, and it does not remove the order dependence.
3. **Fixed order everywhere.** Values are summed in arrival order. State is iterated in `BTreeMap` order. Ingest time comes from a `fixed:<ms>` clock. Floats are compared bit for bit.

## Decision

Option 3. Specifically:
- Values in a window are summed in arrival order, starting at `0.0`.
- `min` and `max` use strict comparisons, so the first of two equal values (including −0.0 against 0.0) wins.
- Firing order is spec order, then window end, then key.
- `--clock fixed:<ms>` makes the only processing-time input constant.
- The engine is checked against a Python oracle (`oracle/`) that was written from `docs/SEMANTICS.md` by a separate agent with no access to the engine's code. The comparison (`oracle/compare.py`) checks records as multisets, JSON types exactly, and floats bit for bit.

## Consequences

- Outputs are byte-identical across runs, batch sizes, channel capacities, and sequential vs pipelined modes. This is tested.
- `metrics.json` is the only non-deterministic output, and is excluded from all comparisons.
- `Summary::merge` (adding up partial aggregates) is exact only when sums are exactly representable. It is unused in the MVP and documented as such.
- The oracle is slow (about 10k lines/s), so differential tests use small inputs (4,000 events per case, 450 cases).
- Writing the oracle surfaced 30 gaps in the specification. They were settled in SEMANTICS v0.2 (§15), and the oracle was changed only for those decisions.

## When to revisit

- Parallel, key-partitioned execution. Output order would then differ between runs, while multisets stay equal. The comparison already uses multisets for that reason.
- A need for numerically better sums. Change both sides and the specification together.
