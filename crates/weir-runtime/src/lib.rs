//! Domain-independent runtime for Weir.
//!
//! The core (`weir-core`) is a set of deterministic state machines. This crate is the
//! thin shell that runs them: it moves data between threads, applies backpressure,
//! reads input, and shuts down in order. It knows nothing about sensors either.
//!
//! - [`Message`]: what travels on an edge — data batches and in-band control;
//! - [`edge`]: a bounded channel with a backpressure policy and metrics;
//! - [`LineAssembler`] and [`LineReader`]: bounded line framing with positions;
//! - [`run_file_source`] and [`run_tcp_source`]: the two input sources;
//! - [`spawn_stage`]: a named stage thread with panic and timeout handling, and
//!   [`spawn_stage_cancel_on_failure`], which also stops the source when the stage fails;
//! - [`Clock`]: where ingest times come from.
//!
//! Threading model (ADR 0001): every operator stage is a dedicated OS thread running a
//! synchronous loop. Tokio is used only at the network edge.

mod clock;
mod edge;
mod framing;
mod message;
mod source;
mod stage;
mod tcp;

pub use clock::{Clock, ClockParseError};
pub use edge::{
    Backpressure, Delivery, Disconnected, EdgeMetrics, EdgeReceiver, EdgeSender, EdgeStats, edge,
};
pub use framing::{Line, LineAssembler, LineReader};
pub use message::Message;
pub use source::{
    FileSourceOptions, Position, RawLine, SourceError, SourceReport, run_file_source,
};
pub use stage::{JoinError, StageHandle, spawn_stage, spawn_stage_cancel_on_failure};
pub use tcp::{TcpSourceOptions, run_tcp_source};

/// Re-exported so callers can create and cancel the shutdown token without depending
/// on `tokio-util` themselves.
pub use tokio_util::sync::CancellationToken;
