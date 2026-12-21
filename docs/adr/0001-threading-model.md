# ADR 0001: One OS thread per stage; async only at the network edge

- **Status:** accepted
- **Date:** 2026-12-20
- **Decided by:** written during the MVP implementation by the AI assistant; to be reviewed by the maintainer

## Context

The MVP pipeline has four stages: source, ingest, windows and sink. Each stage is CPU-bound except the source (file or network I/O) and the sink (file writes). The project must stay understandable to an engineer learning Rust, and its tests must be deterministic.

## Options considered

1. **Everything on Tokio.** Every stage is an async task on a multi-threaded runtime. *Pros:* one model; cheap tasks; the obvious choice for network services. *Cons:* CPU-bound loops block the executor unless they are moved to `spawn_blocking` or yield regularly. Scheduling across workers is non-deterministic, which makes performance harder to reason about. Every operator becomes `async`, and that costs a learner a lot for no gain on CPU-bound work.
2. **One OS thread per stage, connected by bounded channels.** *Pros:* the stage loops are plain synchronous Rust that can be tested without a runtime. Each stage owns its state, so no locks are needed. The thread model matches how Flink's task slots and Kafka Streams' stream threads work. *Cons:* a thread costs more than a task; scaling is by stage count, not data parallelism.
3. **A data-parallel library (Rayon).** *Cons:* built for batch fork-join, not long-running streams with ordering guarantees.
4. **Single-threaded event loop.** *Pros:* simplest. *Cons:* no pipeline parallelism, and there would be no backpressure path to demonstrate.

## Decision

Option 2. Stages are OS threads running synchronous loops (`weir-runtime::spawn_stage`). Tokio is used only inside the TCP source, as a single-threaded runtime on the source's own thread, because that is where many sockets need to be multiplexed. Edges use `tokio::sync::mpsc`, which works from both sides of the async/sync boundary (`send().await` in the TCP task, `blocking_send`/`blocking_recv` on threads).

## Consequences

- The operators (`Ingest`, `WindowOperator`, `Sink`) are plain structs. The sequential mode runs them without threads, which is how the tests prove the runtime does not change results.
- At most four busy threads. Parallelism beyond that needs key partitioning (deferred; see LIMITATIONS).
- A stage cannot be killed. Shutdown relies on end-of-stream propagation, plus a deadline after which the process exits with code 4.

## When to revisit

- Profiling shows one stage saturating a core while others idle. Then partition by key across several window-stage threads.
- The engine needs thousands of concurrent network connections with per-connection state. Then more of the source moves into async code.
