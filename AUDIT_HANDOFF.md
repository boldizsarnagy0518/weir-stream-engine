# Audit handoff

This document is for an independent reviewer of the Weir MVP. It collects:
- what the project set out to do;
- what was built;
- the evidence the authors rely on;
- where that evidence is weak.

It is written by the party under review. Treat every statement here as a claim to check, not a finding. Where this document and the code disagree, the code is what runs.

State reviewed: the code as of commit `88ebce1` on `main` (2026-12-21), which holds the whole MVP. CI passed on it: [run 50719864535](https://github.com/boldizsarnagy0518/weir-stream-engine/actions/runs/50719864535).

> **Review status.** A first independent review of `88ebce1` was completed on 2026-12-21. The changes made after it are listed in `CHANGELOG.md`. The rest of this document still describes `88ebce1`: test counts, the minimum Rust version note in §7 and the weak points below were written before that review.

## 1. How the code was produced

- **Code, tests, benchmark harness and documentation:** the code in `crates/`, the tests, the benchmark harness and the documentation were written by an AI coding assistant (Claude) in one extended session. The maintainer, a data engineer learning Rust, set the goals and constraints and approved the direction. The maintainer had not yet reviewed the code line by line when this document was written.
- **The oracle:** `oracle/` was written by a separate AI agent instance. It worked from `docs/SEMANTICS.md` v0.1 only, with no access to the engine's code. The engine's author then made the v0.2 changes to the oracle; `oracle/README.md` lists them. So the oracle is *partly* independent.
- **Specification and tests share an author:** the specification (`docs/SEMANTICS.md`), the generator, the golden fixture and the hand-checked expected values were all written by the engine's author. Tests built from them are not independent of the engine's reading of the specification.

## 2. Original objectives

From the maintainer's brief:
- a portfolio-quality, open-source, real-time stream processing engine in Rust;
- a domain-independent engine kept separate from telemetry-specific logic;
- idiomatic, maintainable Rust, understandable to someone learning the language;
- decisions recorded as ADRs with rejected alternatives;
- measure before optimising;
- document limitations and technical debt;
- verify processing guarantees with reproducible tests;
- avoid unnecessary dependencies and premature abstractions.

Hard constraints from the brief:
- €0 operating cost;
- synthetic or suitably licensed public data only;
- no employer information;
- no paid services;
- no system-level installs or accounts without approval;
- stable Rust, with `unsafe` only when justified;
- no commits or pushes yet (lifted by the maintainer for the first push, 2026-12-21);
- **no exactly-once claim** unless implemented and tested;
- **no fabricated performance numbers**.

The MVP target was Phases 1–4 of the private planning roadmap; Phase 5 and later (persistence, recovery and the rest) are out of scope. The planning documents are not part of this repository. Section 9 lists where the MVP departs from that roadmap.

## 3. Architecture in brief

A single process with four OS threads:
- source (file, or TCP through a one-thread Tokio runtime);
- ingest (decode, validate, key budget, dedup, watermark);
- windows (assignment, lateness, aggregates, data-quality fields, alerts);
- sink (JSON Lines files).

The threads are connected by bounded channels that carry data, watermarks and end-of-stream in one ordered stream. Details: `docs/ARCHITECTURE.md`; contract: `docs/SEMANTICS.md` v0.2.

## 4. Repository structure

| Path | Contents | Size (lines) |
|---|---|---|
| `crates/weir-core/src` | Event time, watermark, window assignment, keyed window state, `Summary`, dedup; std only | 853 |
| `crates/weir-runtime/src` | `Message`, bounded edges, line framing, file and TCP sources, stage threads, clock | 1,159 |
| `crates/weir-telemetry/src` | Schema and validation, config, ingest, window operator, records, sink, pipeline, generator, latency bench, CLI | 3,981 |
| `crates/*/tests` | Property tests (core); golden, equivalence, ground-truth, backpressure, TCP and CLI tests (telemetry) | 906 |
| `oracle/` | Python reference implementation, comparator, self-tests | 1,439 |
| `tools/oracle_matrix.py` | Differential test driver | 109 |
| `bench/` | Benchmark configs, scripts, raw results of 2026-12-20 | 333 + data |
| `docs/` | SEMANTICS, ARCHITECTURE, GUARANTEES, LIMITATIONS, BENCHMARKS, DATA_SOURCES, ADRs 0001–0011 | — |

## 5. Decisions

Each ADR in `docs/adr/` records the options considered and why the others were rejected.

| ADR | Decision | Most contestable aspect |
|---|---|---|
| 0001 | One OS thread per stage; Tokio only for TCP | No data parallelism; scaling path untested |
| 0002 | Linear topology, in-band control messages, dedup in the ingest stage | A batch is flushed at every watermark advance (cost measured: about 7% at N = 1) |
| 0003 | `W = max − B` every N records; epoch-aligned half-open windows; late data to a side output | One watermark shared by all TCP connections |
| 0004 | Deterministic order; floats compared bit for bit; an oracle in another language | The oracle shares the specification's author |
| 0005 | Bounded edges; `block` by default; `drop_newest` only at the source | Capacity is counted in batches, not bytes |
| 0006 | Exact dedup with a watermark-based horizon | Duplicates later than `B + H` pass silently, except through `seq_missing` |
| 0007 | `BTreeMap<end, BTreeMap<key, agg>>` window state | Not compared against alternatives |
| 0008 | Dependency policy; SplitMix64 instead of `rand` | `serde_json` with `arbitrary_precision` costs allocations |
| 0009 | Parse to `Value`, then ordered checks; 12 reasons | Allocation per line; a hand-written number-literal scanner |
| 0010 | Three crates: core, runtime, telemetry | The domain independence of core and runtime has not been shown with a second domain |
| 0011 | `unsafe` forbidden | — |

## 6. Guarantees and their limits

Full table with evidence: `docs/GUARANTEES.md`. In short:

- **Claimed:**
  - every line is accounted for (an invariant checked at runtime; exit code 3 if it fails);
  - no loss with `block`;
  - byte-identical output for file input with a fixed clock, across modes and channel settings;
  - agreement with the oracle on the generated matrix;
  - late data is reported, not lost;
  - a graceful stop processes what was already read;
  - queue and line memory are bounded.
- **Not claimed:**
  - exactly-once, durability or crash recovery;
  - ordering across TCP connections;
  - correct lateness with several TCP connections;
  - latency bounds;
  - completeness of outputs after a shutdown timeout (exit code 4).
- **Delivery:**
  - file input: replay from the start;
  - TCP: at most once;
  - `drop_newest`: at most once by design, and counted.

## 7. Reproducing the build and tests

Run in the `weir` directory with Rust 1.100.1. 1.85 is the declared minimum but has never been built. Python 3.11+ is needed for the oracle and benchmark scripts.

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
python -I -m unittest discover -s oracle/tests
cargo build --release
python -I tools/oracle_matrix.py --seeds 50
```

The authors' results on Windows 11 (i5-1335U), and CI's on GitHub-hosted runners:

| Command | Result |
|---|---|
| fmt, clippy | Clean |
| `cargo test --workspace` | 81 tests pass. weir-core: 21 unit, 5 property. weir-runtime: 11 unit. weir-telemetry: 28 unit; integration: 3 backpressure, 4 CLI, 2 equivalence, 2 golden, 1 ground truth, 4 TCP. |
| Oracle self-tests | 25 pass |
| CI on `88ebce1` ([run](https://github.com/boldizsarnagy0518/weir-stream-engine/actions/runs/50719864535)) | All jobs passed: fmt, clippy and tests on `ubuntu-latest` and `windows-latest`; oracle self-tests and a 27-case matrix (3 seeds) on Ubuntu |
| Oracle matrix | 450/450 cases match in 500 s. 3 configurations × 3 data profiles × 50 seeds, 4,000 events each; 1,808,841 lines in total, including 49,609 fully late, 3,016 partially late, 3,323 duplicate and 183,502 invalid. |

`tools/oracle_matrix.py` keeps the folder of any failing case under `data/oracle_matrix/`. `oracle/compare.py` prints the differing records.

## 8. Benchmarks

The method, environment, every raw run and the interpretation are in `docs/BENCHMARKS.md`. The raw files and manifests (machine, toolchain, binary and input hashes) are in `bench/results/*-2026-12-20/`.

Headline numbers, medians of 5 runs on one laptop, 1M lines:

| Workload | Lines/s |
|---|---|
| W1 pass-through | 289k |
| W2 tumbling | 284k |
| W3 sliding + alerts | 274k |
| W4 faulty data | 256k |

- **Memory:** peak working set 73–82 MiB.
- **Latency:** in-process W1 p99 was 0.11–0.16 ms at 10k–50k records/s. At 100k/s it was unstable (0.37–6.3 ms across runs). At 200k/s one run in three could not keep up.

Caveats a reviewer should weigh:
- one machine;
- uncontrolled background load and frequency scaling;
- a hybrid CPU;
- no profile was taken, so the claim that ingest is the bottleneck rests on queue metrics alone;
- the benchmarked build predates one small change to the accounting check;
- nothing is compared with other systems.

## 9. Departures from the plan and known weaknesses

**Compared with the roadmap for Phases 1–4:**
- **Not implemented:**
  - the unit-normalisation transform and the filter operator;
  - a generic operator trait (the operators are concrete structs);
  - a separate generator crate;
  - gateway outage bursts in the generator;
  - an "expected vs received" completeness metric (only `seq_missing`);
  - a counter for duplicates beyond the dedup horizon (they cannot be detected without the state the horizon discards);
  - HdrHistogram (exact sorted percentiles are used instead);
  - a `v0.1.0` tag.
- **Changed:**
  - `std::sync::mpsc` was replaced by `tokio::sync::mpsc` (ADR 0001);
  - dedup is keyed by `(device_id, sensor, seq)` rather than `(device, seq)`.
- **Acceptance criteria not tested:**
  - "RSS stays flat under a slow sink";
  - "dedup and window state plateau on a long run";
  - "proptest runs with a fixed seed" (proptest picks random seeds; failures are persisted).

**Weaknesses in the evidence:**
1. Engine, specification, generator, golden values and the v0.2 oracle changes come from one author. The oracle's first pass was independent. A misreading shared by the specification and both implementations would pass every test.
2. The sequential and pipelined modes use the same operator code, so the equivalence test shows the *runtime* adds no effect. It says nothing about operator correctness.
3. The ground-truth tests check the engine against counts produced by the generator, which was written by the same author.
4. The golden expected files were produced by the oracle and then checked by hand by the engine's author.
5. Apart from CI, all results come from one Windows machine. On Linux, CI shows that the tests and a 27-case oracle matrix pass. Byte-identical output across operating systems has not been shown: the Linux comparisons are record-level.
6. No fuzzing of the decoder or line framing. The number-literal scanner in `schema.rs` (`number_literals_are_finite`) is custom code that runs on untrusted input.
7. The TCP source's cancellation safety rests on an argument in comments (`tcp.rs`: `fill_buf` inside `select!`, sending outside it), checked only by the tests in `tests/tcp.rs`.
8. The shutdown deadline (`join_until`) polls for thread completion. A stage that never finishes leaves a thread running until the process exits. The timeout itself is unit-tested in `stage.rs`, but the pipeline-level path that ends in exit code 4 has no test.

Technical debt: `docs/LIMITATIONS.md` (22 items).

## 10. Unresolved questions

- Should TCP input become at-least-once (an ingest log with acknowledgements), and what would `fsync` cost per batch?
- Per-connection or per-gateway watermarks?
- Exact dedup at a million keys, or a different strategy?
- Should late readings update emitted windows (retractions)?
- Is the SEMANTICS choice that partially late readings count toward `on_time` in the device summary the right product definition?
- What dominates the cost of the ingest stage? No profile has been taken.
- What causes the latency variance at 100k records/s?

## 11. Areas needing independent verification

In suggested priority order:

1. **Read `docs/SEMANTICS.md` against your own understanding of stream-processing semantics.** Disagreement there is the failure the differential tests cannot catch. Look closely at §4 (watermark), §5–§6 (window assignment and lateness, especially partially late readings), §7 (dedup horizon) and §8 (`seq_missing`, `stuck`).
2. **Hand-derive a few outputs** from `crates/weir-telemetry/tests/golden/input.ndjson` (28 lines) and compare them with `golden/expected/`. `golden/README.md` describes the intent of each line.
3. **Run the full 450-case matrix on Linux** (CI runs 27 cases), and compare output files byte for byte with a Windows run of the same seed and configuration.
4. **Try to break the decoder:** fuzz `weir_telemetry::schema::decode` and `weir_runtime::LineAssembler`. Also send hostile TCP input: very long lines, slow clients, many connections, abrupt disconnects.
5. **Check the accounting invariant's power.** Introduce a deliberate loss, such as dropping one record in `window_loop`, and confirm that `invariant_holds` becomes false and the exit code is 3.
6. **Review the concurrency code** in `weir-runtime/src/edge.rs`, `stage.rs` and `tcp.rs`, and the stage loops and shutdown in `weir-telemetry/src/pipeline.rs`:
   - Can any combination of a stage error and a full channel deadlock?
   - Is the root-cause selection in `collect()` correct?
7. **Re-measure the benchmarks on a quieter machine** with `bench/run_throughput.py` and `bench/run_latency.py`, and profile the ingest stage before accepting any explanation in BENCHMARKS.md.
8. **Check `docs/GUARANTEES.md` row by row** against the cited tests: does each test actually exercise the stated scope?
9. **Check the dependency choices and versions** (`Cargo.lock`) for advisories, for example with `cargo audit`. This was not run.

## 12. What the repository cannot show you

- The conversation in which the requirements were set, and the private planning documents (roadmap, research, benchmark plan).
- Any history of how the code evolved. The whole MVP is a single commit.
- How well the maintainer understands the code. A separate learning plan exists outside this repository.
