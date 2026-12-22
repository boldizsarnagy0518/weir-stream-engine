# Known limitations and technical debt

The list is kept honest on purpose. Each item says why it exists and what would fix it.

## Functional limitations

1. **No durability or recovery.** No ingest log, no checkpoints, no atomic output. *Planned:* Phase 5 (ingest log, aligned checkpoints, recovery tests).
2. **One watermark for the whole input** (SEMANTICS §5, ADR 0003). A device whose clock runs ahead, but still within `max_future_skew_ms`, moves the watermark forward and makes the in-order readings of every other device late. This happens with file input too. With several TCP connections, the fastest one does the same to the slower ones. *Fix:* per-source watermarks (connection, gateway or device) with a minimum across them; per-device watermarks would also need an idle policy.
3. **No idle-source handling.** If all input stops, open windows wait until more data or end of input arrives. *Fix:* an idle timeout on processing time. It would be non-deterministic, so it would have to be opt-in.
4. **No retractions.** A late reading never corrects a window that has already been emitted.
5. **TCP has no TLS, authentication, rate limiting or acknowledgements.** It listens on 127.0.0.1 by default. Do not expose it to untrusted networks.
6. **Ctrl-C is handled for TCP input only.** For file input the default OS behaviour applies: the process is killed, and outputs may be incomplete.
7. **Output is JSON Lines files only.** No Kafka, database or HTTP sinks.
8. **`accepted.jsonl` has no lateness classification**, and it is not compared with the oracle.
9. **Idle TCP connections are never timed out.** A connection holds one of the `max_connections` slots until the client closes it, so that many idle clients lock everyone else out. *Fix:* a per-connection read timeout.
10. **A TCP stop discards unframed bytes.** On a stop, each connection stops reading at once. Bytes it has received but not yet split into lines (up to its 64 KiB read buffer) are discarded and not counted, so they appear in no output and not in `lines_in`. This is within at-most-once delivery for TCP, but it can be most of what a fast client sent just before the stop. *Fix:* frame what is already buffered before closing; a partial last line would become a dead letter.
11. **Dedup memory is bounded in event time, not in entries.** An entry is evicted once its event time is `H` behind the watermark. If event time stops advancing (frozen device clocks), nothing is evicted and the table grows with every new `(device_id, sensor, seq)`. *Fix:* a cap on entries, with a counted overflow policy.
12. **Dedup has no device epoch.** A device that restarts and counts `seq` from 0 again within `B + H` of its earlier readings has its new, genuine readings flagged as duplicates. *Fix:* a boot or epoch field in the schema, part of the dedup key.
13. **The shutdown deadline also covers the end-of-input flush.** `shutdown_timeout_ms` (default 10 s) starts when the source finishes. In that time the window stage fires every window still open, which takes time in proportion to the number of open windows, not to the queue capacity. With a very large number of keys the deadline can expire (exit code 4, incomplete outputs) although nothing is wrong. *Fix:* a deadline on lack of progress instead of total time.

## Performance-related debt (measure before fixing)

14. **A watermark advance flushes the current batch.** At the default N = 100, the effective batch is about 100 records, not 512. Measured (BENCHMARKS, experiment E1): N = 1 is 6.8% slower than N = 100, and N = 1000 is 3.9% faster. *Candidate:* carry watermarks inside batches, if the gain justifies the complexity.
15. **The ingest stage is the measured bottleneck** (BENCHMARKS, observation 1), but it has not been profiled. **Allocations per record:**
    - JSON is parsed into a `serde_json::Value` map;
    - `arbitrary_precision` stores every number as a string;
    - the dedup key (`String`) is cloned twice per accepted reading;
    - the `device_id` is cloned into late and window records.

    No profile has been taken yet.
16. **B-tree window state** (ADR 0007): O(log n) per update. Not compared with a hash map.
17. **All windows fire at once at end of input.** Their records are collected in one vector before being sent in chunks, so memory spikes in proportion to the number of open windows.
18. **No parallelism beyond the four stages.** There is no key partitioning.

## Measurement limitations

19. **Latency is measured in-process, for W1 only**, up to the sink's buffered write (not to disk). Window-result latency (the maximum over a window's inputs) and completeness delay are not measured.
20. **The generator lacks some planned workloads:** gateway bursts and Zipf-distributed keys (W4/W5 in the benchmark plan).
21. **Benchmarks ran on one laptop-class Windows machine** with background processes. No CPU pinning, no frequency control.
22. **Peak memory is the process's peak working set**, as seen by the Python harness. It is not heap usage.

## Verification limitations

23. **Limited Linux coverage.**
    - On Linux, only CI has run anything: unit and integration tests, and a 27-case oracle matrix ([run 50825692242](https://github.com/boldizsarnagy0518/weir-stream-engine/actions/runs/50825692242) on commit `5d91268`, passed).
    - The full 450-case matrix, the benchmarks, and a byte-for-byte comparison of Windows and Linux output have not been run on Linux.
    - The declared minimum Rust version (1.85) is built and tested in CI on Ubuntu. Rust 1.85.1 also passed every test on Windows during the independent review. Clippy and rustfmt run only with the current stable.
24. **The oracle covers file input only.** TCP correctness rests on the file-vs-TCP equivalence test and the TCP unit tests.
25. **Both the engine and the oracle were written by AI agents** (the oracle by a separate agent, from the specification alone). A shared misreading of the specification would pass every differential test. The 30 ambiguities the oracle reported reduce this risk, but do not remove it. The independent review of the MVP was also done by an AI model.
26. **`Summary::merge` is exact only when the sums are exactly representable.** It is unused in the MVP; its property test uses integer values.
27. **No fuzzing.** The decoder has unit tests for every reason and edge case, but no coverage-guided fuzzing. *Candidate:* `cargo fuzz` on `schema::decode` and `LineAssembler`. That needs nightly Rust, so it would be a separate, optional job.

28. **Some tests are narrower than the guarantees they support.** Six integration-test runs do not assert the accounting invariant, no test runs the CLI into exit code 3, and the ground-truth test does not exercise `key_budget`, duplicates near the dedup horizon, or sequence gaps. GUARANTEES (G1, G5) names them. The oracle matrix also rarely hits the exact closing boundary `W = end + L`: with `is_closed` changed from `>=` to `>`, the first case to fail is at seed 7, so CI's 3 seeds miss it. The unit test `window::tests::lateness_boundary` catches it.

## Unresolved engineering questions

- Should TCP input become at-least-once through an ingest log with acknowledgements, and what is the cost of `fsync` per batch?
- Per-connection or per-gateway watermarks? The gateway is the natural unit of disorder in the data.
- Is exact dedup with a horizon still the right trade-off at a million keys (W5)?
- Should late readings update windows (retractions), or is the side output enough for data-quality use?
- Is carrying watermarks inside batches worth the extra complexity? The cost of the current design is measured (item 14); the gain from the alternative is not.
