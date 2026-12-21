# Processing guarantees (MVP, milestone M0)

This page states what Weir guarantees today, and how each claim is tested. Anything not listed here is **not** guaranteed. In particular, Weir does **not** provide exactly-once processing, durability or crash recovery.

## What is guaranteed

| # | Guarantee | Scope | How it is verified |
|---|---|---|---|
| G1 | **Every input line is accounted for.** `lines_in = dropped + invalid + duplicates + accepted` and `accepted = on_time + fully_late`. The terms are counted at different stages, and each stage's output is checked against what the next stage received, so a record lost between stages makes `invariant_holds` false and the exit code 3. The check covers every output file except `device_summary.jsonl`. | All inputs, when the run completes | Every integration test asserts `invariant_holds`. The oracle matrix compares `accounting.json` field by field. |
| G2 | **Nothing is lost under backpressure with `block`** (the default). A slow sink slows the source; `dropped` is 0. | All inputs | `backpressure.rs::block_waits_instead_of_dropping`, with a sink that sleeps 1 ms per record and capacity 1 |
| G3 | **Deterministic results for file input.** The same file, configuration and `--clock fixed:<ms>` give byte-identical output files (all except `metrics.json`), whatever the batch size, channel capacity or mode (sequential or pipelined). | File input with a fixed clock | `equivalence.rs`: 4 batch/capacity combinations, both modes, repeated runs |
| G4 | **The semantics in `docs/SEMANTICS.md` v0.2 are implemented as written**, as far as an independent implementation can tell. | File input | 450 generated cases (3 configurations × 3 data profiles × 50 seeds) compared with the Python oracle, plus golden files produced by the oracle and checked by hand. See *Verification status* below. |
| G5 | **Injected faults are reported exactly.** Every invalid line is counted under the right reason, and every injected duplicate is detected when `B + H` covers its delay. | Generated data | `ground_truth.rs`: 3 profiles × 4 seeds |
| G6 | **Late data is never silently lost.** Late assignments are left out of window aggregates, but every affected reading is written to `late.jsonl` and counted. | All inputs | Golden files; oracle matrix |
| G7 | **A graceful stop processes everything already read.** On cancellation (Ctrl-C for TCP, or `--exit-after-connections`), the source stops reading, sends end-of-stream, and every line already framed is processed and written before the files are closed. | File and TCP input | `backpressure.rs::cancellation_ends_the_stream_cleanly`; `tcp.rs::cancellation_flushes_what_was_already_read` |
| G8 | **Bounded memory for queues and input lines.** Each edge holds at most `channel_capacity` batches. A line longer than `max_line_bytes` is cut off at that length and turned into a `line_too_long` dead letter. TCP connections beyond `max_connections` are closed. | All inputs | `framing.rs` unit tests; `tcp.rs` tests for oversized lines and the connection limit |

## Delivery semantics by input

| Input | Delivery | Why |
|---|---|---|
| File, `block` | Each line processed **once per run**. After a crash, re-run from the start: output files are rewritten from scratch, so the result is the same. This is replay, not exactly-once: there is no checkpoint and no atomic output commit. | Files are replayable; outputs are truncated at the start of a run |
| TCP, `block` | **At most once.** Nothing is acknowledged to the client. Lines in the kernel buffer, or framed but not yet processed when the process crashes, are lost. | No ingest log or acknowledgement protocol yet (planned for Phase 5) |
| Any input, `drop_newest` | **At most once**, by design. Every drop is counted in `dropped`. | Load shedding |

## What is not guaranteed

- **Exactly-once processing.** Not implemented, so not claimed.
- **Durability.** Output files are written through a buffer and never `fsync`ed. After a crash they may be truncated mid-record.
- **Crash recovery.** No checkpoints; state is lost on crash.
- **Ordering across TCP connections.** The interleaving of several connections depends on timing, and so does the output of a multi-connection run.
- **Correct lateness with several TCP connections.** There is one watermark for all connections (ADR 0003), so a slow connection's readings can be classified late.
- **Duplicates arriving more than `B + H` after their original.** These are accepted again (ADR 0006).
- **Latency bounds.** Latency is measured, not guaranteed (BENCHMARKS.md).
- **A complete shutdown deadline.** If the stages do not drain within `shutdown_timeout_ms`, the process exits with code 4 and the output files may be incomplete.

## Verification status

The full checks (the 450-case oracle matrix, the 1M-line runs) were run on one Windows 11 machine. CI then ran on commit `88ebce1` ([run 50719864535](https://github.com/boldizsarnagy0518/weir-stream-engine/actions/runs/50719864535), 2026-12-21), and every job passed:
- fmt, clippy and `cargo test --workspace` on `ubuntu-latest` and `windows-latest`;
- the oracle self-tests and a 27-case oracle matrix (3 seeds) on Ubuntu.

The golden and oracle comparisons on Linux compare records, not raw bytes, so byte-identical output *across* operating systems has not been shown directly. An independent reviewer should re-run everything; see `AUDIT_HANDOFF.md`.
