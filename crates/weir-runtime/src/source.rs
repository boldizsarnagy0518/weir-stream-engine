//! Input records and the file source.

use std::fmt;
use std::fs::File;
use std::io::{self, BufReader};
use std::path::PathBuf;
use std::time::Instant;

use serde::Serialize;
use tokio_util::sync::CancellationToken;

use crate::{Clock, EdgeSender, Line, LineReader, Message};

/// Where a record came from, so that dead letters and late events can point back to
/// the exact input line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Position {
    /// 1-based line number and byte offset of the line start.
    File { line: u64, offset: u64 },
    /// 1-based connection number (in accept order) and line number within it.
    Tcp { conn: u64, line: u64 },
}

/// One input line as read by a source, before any decoding.
#[derive(Debug, Clone)]
pub struct RawLine {
    pub position: Position,
    /// Ingest time from the source's [`Clock`].
    pub ingest_ms: i64,
    /// When the source produced the line. Used only for latency measurement; never
    /// part of any deterministic output.
    pub created: Instant,
    pub bytes: Vec<u8>,
    /// The line exceeded the maximum length; `bytes` holds only a prefix.
    pub too_long: bool,
}

impl RawLine {
    /// Builds a record from a framed line, stamping it with the clock and `Instant::now()`.
    pub fn from_line(position: Position, line: Line, clock: Clock) -> Self {
        Self {
            position,
            ingest_ms: clock.now_ms(),
            created: Instant::now(),
            bytes: line.bytes,
            too_long: line.too_long,
        }
    }
}

/// What a source did.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct SourceReport {
    /// Lines framed, whether delivered or dropped.
    pub lines: u64,
    /// Lines discarded by the `DropNewest` policy before reaching the pipeline.
    pub records_dropped: u64,
    pub connections_accepted: u64,
    pub connections_rejected: u64,
}

/// Why a source stopped early.
#[derive(Debug)]
pub enum SourceError {
    Io {
        context: String,
        source: io::Error,
    },
    /// The downstream stage stopped, so there was nowhere to send data.
    Disconnected,
}

impl SourceError {
    pub(crate) fn io(context: impl Into<String>, source: io::Error) -> Self {
        Self::Io {
            context: context.into(),
            source,
        }
    }
}

impl fmt::Display for SourceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SourceError::Io { context, source } => write!(f, "{context}: {source}"),
            SourceError::Disconnected => f.write_str("the pipeline stopped accepting input"),
        }
    }
}

impl std::error::Error for SourceError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            SourceError::Io { source, .. } => Some(source),
            SourceError::Disconnected => None,
        }
    }
}

/// Settings for [`run_file_source`].
#[derive(Debug, Clone)]
pub struct FileSourceOptions {
    pub path: PathBuf,
    pub max_line_bytes: usize,
    pub batch_max_records: usize,
    pub clock: Clock,
}

/// Reads a file line by line and sends batches of [`RawLine`]s, then `EndOfStream`.
///
/// Runs on the calling thread. Checks `cancel` between batches; when it is cancelled,
/// the lines read so far are flushed and the stream is ended normally.
pub fn run_file_source(
    options: &FileSourceOptions,
    out: &EdgeSender<RawLine>,
    cancel: &CancellationToken,
) -> Result<SourceReport, SourceError> {
    let path = &options.path;
    let file = File::open(path)
        .map_err(|e| SourceError::io(format!("cannot open {}", path.display()), e))?;
    let reader = BufReader::with_capacity(64 * 1024, file);
    let mut lines = LineReader::new(reader, options.max_line_bytes);
    let batch_size = options.batch_max_records.max(1);
    let mut batch = Vec::with_capacity(batch_size);
    let mut report = SourceReport::default();

    while let Some(line) = lines
        .next_line()
        .map_err(|e| SourceError::io(format!("cannot read {}", path.display()), e))?
    {
        report.lines += 1;
        let position = Position::File {
            line: line.number,
            offset: line.offset,
        };
        batch.push(RawLine::from_line(position, line, options.clock));
        if batch.len() >= batch_size {
            let full = std::mem::replace(&mut batch, Vec::with_capacity(batch_size));
            out.send_blocking(Message::Data(full))
                .map_err(|_| SourceError::Disconnected)?;
            if cancel.is_cancelled() {
                break;
            }
        }
    }
    if !batch.is_empty() {
        out.send_blocking(Message::Data(batch))
            .map_err(|_| SourceError::Disconnected)?;
    }
    out.send_blocking(Message::EndOfStream)
        .map_err(|_| SourceError::Disconnected)?;
    report.records_dropped = out.metrics().records_dropped();
    Ok(report)
}
