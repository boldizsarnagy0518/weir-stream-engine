//! Stage T4: writes the output files.

use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use serde::Serialize;

use crate::records::SinkItem;

/// Records written per output file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct SinkCounts {
    pub windows: u64,
    pub late: u64,
    pub dead_letters: u64,
    pub duplicates: u64,
    pub alerts: u64,
    pub device_summary: u64,
    pub accepted: u64,
}

/// The output files of one run.
#[derive(Debug)]
pub struct Sink {
    windows: Output,
    late: Output,
    dead_letters: Output,
    duplicates: Output,
    alerts: Output,
    device_summary: Output,
    accepted: Option<Output>,
    counts: SinkCounts,
    /// Latency samples (nanoseconds from `created` to write), for `bench-latency`.
    latencies_ns: Option<Vec<u64>>,
}

#[derive(Debug)]
struct Output {
    path: PathBuf,
    writer: BufWriter<File>,
}

impl Output {
    fn create(dir: &Path, name: &str) -> io::Result<Output> {
        let path = dir.join(name);
        let file = File::create(&path).map_err(|e| {
            io::Error::new(e.kind(), format!("cannot create {}: {e}", path.display()))
        })?;
        Ok(Output {
            path,
            writer: BufWriter::with_capacity(256 * 1024, file),
        })
    }

    fn write(&mut self, record: &impl Serialize) -> io::Result<()> {
        serde_json::to_writer(&mut self.writer, record).map_err(io::Error::other)?;
        self.writer.write_all(b"\n")
    }

    fn finish(mut self) -> io::Result<()> {
        self.writer.flush().map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("cannot write {}: {e}", self.path.display()),
            )
        })
    }
}

impl Sink {
    /// Creates (or truncates) the output files in `dir`.
    pub fn create(dir: &Path, write_accepted: bool, record_latency: bool) -> io::Result<Sink> {
        fs::create_dir_all(dir)?;
        Ok(Sink {
            windows: Output::create(dir, "windows.jsonl")?,
            late: Output::create(dir, "late.jsonl")?,
            dead_letters: Output::create(dir, "dead_letters.jsonl")?,
            duplicates: Output::create(dir, "duplicates.jsonl")?,
            alerts: Output::create(dir, "alerts.jsonl")?,
            device_summary: Output::create(dir, "device_summary.jsonl")?,
            accepted: if write_accepted {
                Some(Output::create(dir, "accepted.jsonl")?)
            } else {
                None
            },
            counts: SinkCounts::default(),
            latencies_ns: record_latency.then(Vec::new),
        })
    }

    pub fn write(&mut self, item: &SinkItem) -> io::Result<()> {
        match item {
            SinkItem::Window(r) => {
                self.counts.windows += 1;
                self.windows.write(r)
            }
            SinkItem::Late(r) => {
                self.counts.late += 1;
                self.late.write(r)
            }
            SinkItem::DeadLetter(r) => {
                self.counts.dead_letters += 1;
                self.dead_letters.write(r)
            }
            SinkItem::Duplicate(r) => {
                self.counts.duplicates += 1;
                self.duplicates.write(r)
            }
            SinkItem::Alert(r) => {
                self.counts.alerts += 1;
                self.alerts.write(r)
            }
            SinkItem::DeviceSummary(r) => {
                self.counts.device_summary += 1;
                self.device_summary.write(r)
            }
            SinkItem::Accepted(r) => {
                self.counts.accepted += 1;
                if let Some(output) = &mut self.accepted {
                    output.write(r)?;
                }
                if let (Some(samples), Some(created)) = (&mut self.latencies_ns, r.created) {
                    let now = Instant::now();
                    let ns = now.saturating_duration_since(created).as_nanos();
                    samples.push(u64::try_from(ns).unwrap_or(u64::MAX));
                }
                Ok(())
            }
        }
    }

    /// Flushes every file. Returns the counts and any latency samples.
    pub fn finish(self) -> io::Result<(SinkCounts, Vec<u64>)> {
        let outputs = [
            self.windows,
            self.late,
            self.dead_letters,
            self.duplicates,
            self.alerts,
            self.device_summary,
        ];
        for output in outputs.into_iter().chain(self.accepted) {
            output.finish()?;
        }
        Ok((self.counts, self.latencies_ns.unwrap_or_default()))
    }
}
