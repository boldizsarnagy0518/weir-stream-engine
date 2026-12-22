# Architecture

Weir is a single-process stream processor for sensor telemetry. It reads newline-delimited JSON (from a file or over TCP), validates it, deduplicates it, assigns event-time windows, computes aggregates with data-quality fields and alerts, and writes the results as JSON Lines files.

## Pipeline

```mermaid
flowchart LR
    subgraph T1["T1 source (thread)"]
        F["file reader"]
        N["TCP listener<br/>(Tokio, one thread)"]
    end
    subgraph T2["T2 ingest (thread)"]
        V["decode + validate<br/>(12 reasons)"] --> K["key budget"] --> D["dedup"] --> WM["watermark<br/>W = max − B"]
    end
    subgraph T3["T3 windows (thread)"]
        A["assign + lateness"] --> AG["aggregate + DQ"] --> AL["alerts"]
        DS["device summary"]
    end
    subgraph T4["T4 sink (thread)"]
        S["JSONL files"]
    end
    F -- "Data(RawLine)" --> V
    N -- "Data(RawLine)" --> V
    WM -- "Data / Watermark / EndOfStream" --> A
    AL -- "Data(SinkItem)" --> S
```

- Every arrow is a **bounded edge** (`weir-runtime::edge`): a `tokio::sync::mpsc` channel holding at most `channel_capacity` batches. A producer that finds the edge full either waits (`block`) or, on the source edge only, drops the batch (`drop_newest`). See ADR 0005.
- **Control messages travel in-band:** `Watermark(W)` and `EndOfStream` share the edge with data, so they never overtake the records sent before them. See ADR 0002.
- **T2 sends a watermark right after the reading that caused it.** T3 therefore judges every reading against the watermark from *before* that reading, as SEMANTICS §6 requires.
- Dead letters and duplicates pass through T3 to the sink, which keeps the topology a straight line.

## Crates

```mermaid
flowchart TB
    core["weir-core<br/>std only<br/>EventTime, watermark, WindowSpec,<br/>KeyedWindows, Summary, Deduplicator"]
    runtime["weir-runtime<br/>tokio, tokio-util, serde<br/>Message, edge, LineAssembler,<br/>file and TCP sources, spawn_stage, Clock"]
    telemetry["weir-telemetry<br/>serde_json, toml, clap<br/>schema, config, Ingest, WindowOperator,<br/>Sink, pipeline, generator, CLI"]
    oracle["oracle/ (Python, not a crate)<br/>independent reference implementation"]
    runtime --> core
    telemetry --> core
    telemetry --> runtime
    oracle -. "same spec, no shared code" .- telemetry
```

| Crate | Knows about | Does not know about |
|---|---|---|
| `weir-core` | Event time, windows, watermarks, aggregates, dedup | Threads, I/O, JSON, sensors |
| `weir-runtime` | Threads, channels, backpressure, byte streams, TCP | Records' content, sensors |
| `weir-telemetry` | Sensors, wire format, validation, outputs | — |

## Where state lives

| State | Owner | Bounded by |
|---|---|---|
| Admitted stream keys | `Ingest` (T2) | `limits.max_keys` |
| Dedup entries | `Deduplicator` in T2 | Readings within `dedup.horizon_ms` behind the watermark. A bound in event time, not in entries: if the watermark stops, the table keeps growing |
| Watermark generator | T2 | Constant |
| Open windows | `KeyedWindows` per spec in T3 | Keys × windows that are not yet closed (`B`, `L`, window size) |
| Device statistics | T3 | Number of devices (at most `max_keys`) |
| Queued batches | Each edge | `channel_capacity` × `batch_max_records` |

No state is shared between threads; each stage owns its own. The only shared objects are the edges and their atomic counters.

## Lifecycle

1. `main` loads and validates the configuration (exit code 2 on error).
2. `pipeline::run` creates the edges and starts the stages from the sink backwards, so every consumer exists before its producer.
3. The source reads until the input ends, the run is cancelled, or the configured number of TCP connections has closed. It then sends `EndOfStream`.
4. T2 sends `Watermark(+∞)` and `EndOfStream`. T3 fires every window, emits device summaries, and forwards `EndOfStream`. T4 flushes its files.
5. `pipeline::run` joins the stages, the non-source stages with a deadline. That deadline also covers step 4, whose window flush grows with the number of open windows. It writes `accounting.json` and `metrics.json`, and `main` exits with code 0, or 3 if the accounting invariant fails.

If a stage fails, its channels close. Neighbouring stages see a closed channel and stop. The failing stage also cancels the token the source watches (`spawn_stage_cancel_on_failure`), because a source that is waiting for input, such as a TCP listener with quiet clients, would otherwise only notice at its next send. The run reports the root cause (exit code 1), not the knock-on errors. It writes no `accounting.json` or `metrics.json`: the sink removes an earlier run's copies when it truncates the outputs, so these files exist only after a completed run.

## Sequential mode

`weir run --sequential` runs the same three operators (`Ingest`, `WindowOperator`, `Sink`) in one loop, without threads or channels. The tests require it to produce byte-identical files. That is what shows the concurrent runtime does not change results.
