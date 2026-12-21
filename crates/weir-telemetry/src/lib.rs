//! Industrial telemetry on top of the Weir engine.
//!
//! Everything sensor-specific lives here: the wire format and its validation, the
//! window aggregate with data-quality fields, alert rules, the output files, the data
//! generator and the CLI. The engine crates (`weir-core`, `weir-runtime`) do not know
//! that sensors exist.
//!
//! The processing contract is `docs/SEMANTICS.md`; read it before this code.

pub mod config;
pub mod generator;
pub mod ingest;
pub mod latency;
pub mod pipeline;
pub mod prng;
pub mod records;
pub mod schema;
pub mod send;
pub mod sink;
pub mod windowing;
