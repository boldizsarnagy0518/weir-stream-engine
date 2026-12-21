//! Output records (`docs/SEMANTICS.md` §10) and the items that flow into the sink.

use std::sync::Arc;
use std::time::Instant;

use serde::Serialize;
use weir_runtime::Position;

use crate::schema::{Quality, Reason, Sensor};

/// Where an input line came from, as written to output records: `line` plus either
/// `offset` (file input) or `conn` (TCP input).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Origin {
    pub line: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conn: Option<u64>,
}

impl From<Position> for Origin {
    fn from(position: Position) -> Self {
        match position {
            Position::File { line, offset } => Origin {
                line,
                offset: Some(offset),
                conn: None,
            },
            Position::Tcp { conn, line } => Origin {
                line,
                offset: None,
                conn: Some(conn),
            },
        }
    }
}

/// `windows.jsonl`
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct WindowRecord {
    pub window: Arc<str>,
    pub device_id: String,
    pub sensor: Sensor,
    pub start_ms: i64,
    pub end_ms: i64,
    pub count: u64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    pub mean: f64,
    pub seq_min: u64,
    pub seq_max: u64,
    /// Signed and wider than 64 bits: `seq_max − seq_min + 1` can be 2^64.
    pub seq_missing: i128,
    pub stuck: bool,
}

/// One late assignment inside a [`LateRecord`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LateWindow {
    pub window: Arc<str>,
    pub start_ms: i64,
    pub end_ms: i64,
}

/// `late.jsonl`
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct LateRecord {
    #[serde(flatten)]
    pub origin: Origin,
    pub device_id: String,
    pub sensor: Sensor,
    pub seq: u64,
    pub event_time_ms: i64,
    pub watermark_ms: i64,
    pub fully_late: bool,
    pub late_windows: Vec<LateWindow>,
}

/// `dead_letters.jsonl`
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DeadLetterRecord {
    #[serde(flatten)]
    pub origin: Origin,
    pub reason: Reason,
    /// At most the first 256 bytes of the line, decoded lossily. Not part of the
    /// contract: it is there for a human reading the file.
    pub raw: String,
}

/// `duplicates.jsonl`
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DuplicateRecord {
    #[serde(flatten)]
    pub origin: Origin,
    pub device_id: String,
    pub sensor: Sensor,
    pub seq: u64,
    pub event_time_ms: i64,
}

/// `alerts.jsonl`
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AlertRecord {
    pub rule: Arc<str>,
    pub window: Arc<str>,
    pub device_id: String,
    pub sensor: Sensor,
    pub start_ms: i64,
    pub end_ms: i64,
    pub metric: &'static str,
    pub value: f64,
    pub threshold: f64,
    pub direction: &'static str,
}

/// `device_summary.jsonl`
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DeviceSummaryRecord {
    pub device_id: String,
    pub accepted: u64,
    pub on_time: u64,
    pub partially_late: u64,
    pub fully_late: u64,
    pub late_assignments: u64,
    pub duplicates: u64,
    pub max_lateness_ms: Option<i64>,
}

/// `accepted.jsonl` (optional, not part of the contract)
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AcceptedRecord {
    #[serde(flatten)]
    pub origin: Origin,
    pub device_id: String,
    pub sensor: Sensor,
    pub seq: u64,
    pub event_time_ms: i64,
    pub value: f64,
    pub quality: Quality,
    pub gateway_id: String,
    /// When the source produced the line; used for latency measurement only.
    #[serde(skip)]
    pub created: Option<Instant>,
}

/// Everything the sink can write.
#[derive(Debug, Clone, PartialEq)]
pub enum SinkItem {
    Window(WindowRecord),
    Late(LateRecord),
    DeadLetter(DeadLetterRecord),
    Duplicate(DuplicateRecord),
    Alert(AlertRecord),
    DeviceSummary(DeviceSummaryRecord),
    Accepted(AcceptedRecord),
}
