# Known limitations and technical debt

The list is kept honest on purpose. Each item says why it exists and what would fix it.

## Functional limitations

1. **No durability or recovery.** No ingest log, no checkpoints, no atomic output. *Planned:* Phase 5 (ingest log, aligned checkpoints, recovery tests).
2. **One watermark for all TCP connections.** With several connections, the fastest one pushes the watermark forward, and the readings of slower ones turn up as late. *Fix:* per-connection watermarks with a minimum across them (ADR 0003).
3. **No idle-source handling.** If all input stops, open windows wait until more data or end of input arrives. *Fix:* an idle timeout on processing time. It would be non-deterministic, so it would have to be opt-in.
4. **No retractions.** A late reading never corrects a window that has already been emitted.
5. **TCP has no TLS, authentication, rate limiting or acknowledgements.** It listens on 127.0.0.1 by default. Do not expose it to untrusted networks.
6. **Ctrl-C is handled for TCP input only.** For file input the default OS behaviour applies: the process is killed, and outputs may be incomplete.
7. **Output is JSON Lines files only.** No Kafka, database or HTTP sinks.
8. **`accepted.jsonl` has no lateness classification**, and it is not compared with the oracle.

## Performance-related debt (measure before fixing)

9. **A watermark advance flushes the current batch.** At the default N = 100, the effective batch is about 100 records, not 512. Measured (BENCHMARKS, experiment E1): N = 1 is 6.8% slower than N = 100, and N = 1000 is 3.9% faster. *Candidate:* carry watermarks inside batches, if the gain justifies the complexity.
10. **The ingest stage is the measured bottleneck** (BENCHMARKS, observation 1), but it has not been profiled. **Allocations per record:**
    - JSON is parsed into a `serde_json::Value` map;
    - `arbitrary_precision` stores every number as a string;
    - the dedup key (`String`) is cloned twice per accepted reading;
    - the `device_id` is cloned into late and window records.

    No profile has been taken yet.
11. **B-tree window state** (ADR 0007): O(log n) per update. Not compared with a hash map.
12. **All windows fire at once at end of input.** Their records are collected in one vector before being sent in chunks, so memory spikes in proportion to the number of open windows.
13. **No parallelism beyond the four stages.** There is no key partitioning.

## Measurement limitations

14. **Latency is measured in-process, for W1 only**, up to the sink's buffered write (not to disk). Window-result latency (the maximum over a window's inputs) and completeness delay are not measured.
15. **The generator lacks some planned workloads:** gateway bursts and Zipf-distributed keys (W4/W5 in the benchmark plan).
16. **Benchmarks ran on one laptop-class Windows machine** with background processes. No CPU pinning, no frequency control.
17. **Peak memory is the process's peak working set**, as seen by the Python harness. It is not heap usage.

## Verification limitations

18. **Limited Linux coverage.**
    - On Linux, only CI has run anything: unit and integration tests, and a 27-case oracle matrix ([run 50719864535](https://github.com/boldizsarnagy0518/weir-stream-engine/actions/runs/50719864535), passed).
    - The full 450-case matrix, the benchmarks, and a byte-for-byte comparison of Windows and Linux output have not been run on Linux.
    - CI uses the current stable Rust; the declared minimum version (1.85) has never been built.
19. **The oracle covers file input only.** TCP correctness rests on the file-vs-TCP equivalence test and the TCP unit tests.
20. **Both the engine and the oracle were written by AI agents** (the oracle by a separate agent, from the specification alone). A shared misreading of the specification would pass every differential test. The 30 ambiguities the oracle reported reduce this risk, but do not remove it.
21. **`Summary::merge` is exact only when the sums are exactly representable.** It is unused in the MVP; its property test uses integer values.
22. **No fuzzing.** The decoder has unit tests for every reason and edge case, but no coverage-guided fuzzing. *Candidate:* `cargo fuzz` on `schema::decode` and `LineAssembler`. That needs nightly Rust, so it would be a separate, optional job.

## Unresolved engineering questions

- Should TCP input become at-least-once through an ingest log with acknowledgements, and what is the cost of `fsync` per batch?
- Per-connection or per-gateway watermarks? The gateway is the natural unit of disorder in the data.
- Is exact dedup with a horizon still the right trade-off at a million keys (W5)?
- Should late readings update windows (retractions), or is the side output enough for data-quality use?
- Is carrying watermarks inside batches worth the extra complexity? This needs the E1/E8 experiments.
