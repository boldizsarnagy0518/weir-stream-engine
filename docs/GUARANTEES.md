# Processing guarantees (MVP, milestone M0)

This page states what Weir guarantees today, and how each claim is tested. Anything not listed here is **not** guaranteed. In particular, Weir does **not** provide exactly-once processing, durability or crash recovery.

## What is guaranteed

| # | Guarantee | Scope | How it is verified |
|---|---|---|---|
| G1 | **Every input line is accounted for.** `lines_in = dropped + invalid + duplicates + accepted`, `accepted = on_time + fully_late`, and every window assignment of an accepted reading is either late or counted in a window record (`on_time_assignments + late_assignments = accepted × A`, SEMANTICS §12). The terms are counted at different stages, and each stage's output is checked against what the next stage received. So a record lost between stages, or a reading lost inside the window stage, makes `invariant_holds` false and the exit code 3. The check covers every output file except `device_summary.jsonl`. | All inputs, when the run completes. For TCP, the input is the lines framed before a stop (G7). | Most integration tests assert `invariant_holds`. Six runs do not yet: `backpressure.rs::block_waits_instead_of_dropping`, the sequential reference run and `repeated_runs_are_byte_identical` in `equivalence.rs`, `golden.rs::hand_checked_facts`, and two TCP tests (dead letters, connection limit). The oracle matrix compares `accounting.json` field by field. `pipeline::tests` shows that the third equation catches a reading lost inside the window stage, which the first two cannot. No test runs the CLI into exit code 3. |
| G2 | **Nothing is lost under backpressure with `block`** (the default). A slow sink slows the source; `dropped` is 0. | All inputs | `backpressure.rs::block_waits_instead_of_dropping`, with batches of one record, channel capacity 1, and a sink that sleeps 1 ms per batch |
| G3 | **Deterministic results for file input.** The same file, configuration and `--clock fixed:<ms>` give byte-identical output files (all except `metrics.json`), whatever the batch size, channel capacity or mode (sequential or pipelined). | File input with a fixed clock and the `block` policy. With `drop_newest`, what is dropped depends on timing. | `equivalence.rs`: 4 batch/capacity combinations, both modes, repeated runs |
| G4 | **The semantics in `docs/SEMANTICS.md` v0.3 are implemented as written**, as far as an independent implementation can tell. | File input | 450 generated cases (3 configurations × 3 data profiles × 50 seeds) compared with the Python oracle, plus golden files produced by the oracle and checked by hand. See *Verification status* below. |
| G5 | **Injected faults are reported exactly.** Every invalid line is counted under the right reason, and every injected duplicate is detected when `B + H` covers its delay. | Generated data, for the faults the generator injects | `ground_truth.rs`: 3 profiles × 4 seeds. The test is narrower than the claim: the generator injects 11 of the 12 reasons (`key_budget` depends on the configuration; the golden files cover it), its duplicates arrive at most about 4 s after the original, far inside the default `B + H` of 65 s, sequence gaps are not asserted, and stuck sensors are checked only as "at least one stuck window". |
| G6 | **Late data is never silently lost.** Late assignments are left out of window aggregates, but every affected reading is written to `late.jsonl` and counted. | All inputs | Golden files; oracle matrix |
| G7 | **A graceful stop processes every line already framed.** On cancellation (Ctrl-C or `--exit-after-connections` for TCP, or the cancellation token of the library API), the source stops reading, sends end-of-stream, and every line already framed is processed and written before the files are closed. Bytes a TCP connection has received but not yet framed into lines are discarded and not counted (LIMITATIONS). | TCP input; file input through the library API only, since the CLI does not handle Ctrl-C for files | `backpressure.rs::cancellation_ends_the_stream_cleanly`; `tcp.rs::cancellation_flushes_what_was_already_read`, with 50 short lines, so a large unframed buffer is not exercised |
| G8 | **Bounded memory for queues and input lines.** Each edge holds at most `channel_capacity` batches. A line longer than `max_line_bytes` is cut off at that length and turned into a `line_too_long` dead letter. TCP connections beyond `max_connections` are closed. | All inputs | `framing.rs` unit tests; `tcp.rs` tests for oversized lines and the connection limit |
| G9 | **A failed stage ends the run.** If a stage returns an error or panics, the source is stopped at once, also a TCP source whose clients are quiet. The run exits with code 1 and reports the root cause. A failed run leaves no `accounting.json` or `metrics.json` behind, so their presence means the run completed. | Pipelined mode (sequential mode runs on one thread and stops at the first error) | `tcp.rs::a_failed_stage_ends_the_run_while_clients_are_quiet` (a sink failure with an idle client); `stage.rs` unit tests for errors and panics; `outputs.rs` |

## Delivery semantics by input

| Input | Delivery | Why |
|---|---|---|
| File, `block` | Each line processed **once per run**. After a crash, re-run from the start: output files are rewritten from scratch, so the result is the same. This is replay, not exactly-once: there is no checkpoint and no atomic output commit. | Files are replayable. At the start of a run the output files are truncated, and `accounting.json`, `metrics.json` and a disabled `accepted.jsonl` are removed |
| TCP, `block` | **At most once.** Nothing is acknowledged to the client. Lines in the kernel buffer, or framed but not yet processed when the process crashes, are lost. | No ingest log or acknowledgement protocol yet (planned for Phase 5) |
| Any input, `drop_newest` | **At most once**, by design. Every drop is counted in `dropped`. | Load shedding |

## What is not guaranteed

- **Exactly-once processing.** Not implemented, so not claimed.
- **Durability.** Output files are written through a buffer and never `fsync`ed. After a crash they may be truncated mid-record.
- **Crash recovery.** No checkpoints; state is lost on crash.
- **Ordering across TCP connections.** The interleaving of several connections depends on timing, and so does the output of a multi-connection run.
- **Per-device lateness.** There is one watermark for the whole input (SEMANTICS §5, ADR 0003), for files as well as TCP. A device whose clock runs ahead, but still within `max_future_skew_ms`, moves the watermark forward and makes other devices' in-order readings late. With several TCP connections, the fastest connection does the same to the slower ones.
- **Duplicates arriving more than `B + H` after their original.** These are accepted again (ADR 0006).
- **A bound on the number of dedup entries.** Dedup memory is bounded in event time (`H` behind the watermark), not in entries. If event time stops advancing, for example because the clocks are frozen, the table grows with every new `(device_id, sensor, seq)`.
- **Correct handling of device restarts.** Dedup has no device epoch. A device that restarts and counts `seq` from 0 again within `B + H` of its earlier readings has its new readings flagged as duplicates.
- **Latency bounds.** Latency is measured, not guaranteed (BENCHMARKS.md).
- **A complete shutdown deadline.** If the stages do not finish within `shutdown_timeout_ms` after the source has stopped, the process exits with code 4 and the output files may be incomplete. The deadline also covers firing every open window at end of input, which takes time in proportion to the number of open windows, not to the queue capacity. Raise it for inputs with very many keys.

## Verification status

The full checks were run on one Windows 11 machine: the 450-case oracle matrix most recently on 2026-12-22 on commit `5d91268` (450 of 450 cases match), the 1M-line benchmark runs on 2026-12-20 (BENCHMARKS.md). CI ran on `5d91268` as well ([run 50825692242](https://github.com/boldizsarnagy0518/weir-stream-engine/actions/runs/50825692242)), and every job passed:
- fmt, clippy and `cargo test --workspace` on `ubuntu-latest` and `windows-latest`;
- `cargo test --workspace` with Rust 1.85 on Ubuntu;
- the oracle self-tests and a 27-case oracle matrix (3 seeds) on Ubuntu.

The golden and oracle comparisons on Linux compare records, not raw bytes, so byte-identical output *across* operating systems has not been shown directly.

An independent review of `88ebce1` (2026-12-21, by another AI model) re-ran the tests and the 450-case matrix on Windows, built and tested with Rust 1.85.1, ran `cargo audit` (no advisories), and probed the claims with mutants and fault injection. This page was corrected after it; the changes are listed in `CHANGELOG.md`. A further review should start from `AUDIT_HANDOFF.md`.
