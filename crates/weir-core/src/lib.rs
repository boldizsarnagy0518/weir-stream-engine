//! Domain-independent event-time processing for Weir.
//!
//! This crate knows nothing about sensors, files, sockets or threads. It holds the
//! deterministic building blocks that every pipeline needs, each one a plain state
//! machine whose output depends only on its input sequence and parameters:
//!
//! - [`EventTime`]: milliseconds since the Unix epoch, with −∞ and +∞ sentinels;
//! - [`BoundedOutOfOrderness`]: the watermark generator (`W = max_seen − B`, every N records);
//! - [`WindowSpec`] and [`KeyedWindows`]: window assignment, lateness and firing;
//! - [`Aggregate`] and [`Summary`]: mergeable aggregation;
//! - [`Deduplicator`]: duplicate detection within a watermark horizon.
//!
//! The exact semantics are specified in `docs/SEMANTICS.md`.

mod aggregate;
mod dedup;
mod error;
mod time;
mod watermark;
mod window;

pub use aggregate::{Aggregate, Summary, SummaryStats};
pub use dedup::{DedupOutcome, Deduplicator};
pub use error::ParamError;
pub use time::EventTime;
pub use watermark::BoundedOutOfOrderness;
pub use window::{AddOutcome, Assignments, KeyedWindows, Window, WindowSpec};
