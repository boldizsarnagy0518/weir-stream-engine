//! `weir bench-latency`: open-loop, in-process latency measurement.
//!
//! A closed-loop driver ("send the next record when the last one is done") slows down
//! exactly when the system does, so it never sees the queueing it causes. That is
//! coordinated omission. Here, record *i* has an intended send time
//! `start + i / rate`, fixed in advance. The source sends every record that is due,
//! and the record carries its *intended* time as `created`. Latency is measured at the
//! sink as `now − created`. If the source itself falls behind, that delay is counted
//! as latency and reported separately as generator lag.
//!
//! Measured: from the intended send time to the moment the sink hands the record to
//! its buffered writer (not to disk). Same process, monotonic clock.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde::Serialize;
use weir_runtime::{Clock, Message, Position, RawLine, SourceError, SourceReport};

use crate::config::Config;
use crate::generator::{GenOptions, Profile, generate};
use crate::pipeline::{Input, RunError, RunOptions, run};

#[derive(Debug, Clone)]
pub struct LatencyOptions {
    pub rate_per_s: u64,
    pub duration: Duration,
    /// Samples from the first `warmup` of intended time are discarded.
    pub warmup: Duration,
    pub devices: u32,
    pub seed: u64,
    pub out_dir: PathBuf,
}

#[derive(Debug, Clone, Serialize)]
pub struct LatencyReport {
    pub rate_per_s: u64,
    pub duration_s: f64,
    pub warmup_s: f64,
    pub lines_sent: u64,
    pub samples: usize,
    pub p50_us: f64,
    pub p90_us: f64,
    pub p99_us: f64,
    pub p999_us: f64,
    pub max_us: f64,
    pub mean_us: f64,
    /// Largest delay between a batch's due time and its actual send.
    pub generator_lag_max_ms: f64,
    /// Whether the generator kept up. If not, the run is overloaded and the
    /// percentiles describe a growing backlog, not a steady state.
    pub generator_kept_up: bool,
    pub batch_max_records: usize,
    pub channel_capacity: usize,
}

/// Nearest-rank percentile of sorted samples.
fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = (p * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

/// Generator lag above this means the source could not keep its schedule.
const LAG_TOLERANCE: Duration = Duration::from_millis(5);

pub fn run_latency(config: &Config, options: &LatencyOptions) -> Result<LatencyReport, RunError> {
    let mut config = config.clone();
    config.output.write_accepted = true;

    let total = options
        .rate_per_s
        .saturating_mul(options.duration.as_secs().max(1));
    let gen_options = GenOptions {
        profile: Profile::Clean,
        seed: options.seed,
        events: total,
        devices: options.devices,
        max_line_bytes: config.pipeline.max_line_bytes,
        ..GenOptions::default()
    };
    let mut bytes = Vec::new();
    generate(&gen_options, &mut bytes).map_err(|e| RunError::Io(e.to_string()))?;
    let lines: Vec<Vec<u8>> = bytes
        .split(|&b| b == b'\n')
        .filter(|l| !l.is_empty())
        .map(<[u8]>::to_vec)
        .collect();
    drop(bytes);

    let lag_max_ns = Arc::new(AtomicU64::new(0));
    let lag = Arc::clone(&lag_max_ns);
    let rate = options.rate_per_s.max(1);
    let batch_max = config.pipeline.batch_max_records;
    let max_line_bytes = config.pipeline.max_line_bytes;
    // Far in the future, so no generated reading is rejected as future_timestamp.
    let clock = Clock::Fixed(4_000_000_000_000);
    let source = Box::new(
        move |out: &weir_runtime::EdgeSender<RawLine>,
              _cancel: &weir_runtime::CancellationToken|
              -> Result<SourceReport, SourceError> {
            let start = Instant::now() + Duration::from_millis(20);
            let due = |i: u64| start + Duration::from_nanos(i.saturating_mul(1_000_000_000) / rate);
            let mut sent = 0u64;
            let mut lines = lines.into_iter().enumerate().peekable();
            while lines.peek().is_some() {
                let next_due = due(sent);
                let now = Instant::now();
                if next_due > now {
                    let wait = next_due - now;
                    if wait > Duration::from_millis(2) {
                        std::thread::sleep(wait - Duration::from_millis(1));
                    } else {
                        std::thread::yield_now();
                    }
                    continue;
                }
                let lag_ns = u64::try_from((now - next_due).as_nanos()).unwrap_or(u64::MAX);
                lag.fetch_max(lag_ns, Ordering::Relaxed);
                let mut batch = Vec::with_capacity(batch_max);
                while batch.len() < batch_max {
                    let Some((i, _)) = lines.peek() else { break };
                    let intended = due(*i as u64);
                    if intended > now {
                        break;
                    }
                    let Some((i, bytes)) = lines.next() else {
                        break;
                    };
                    batch.push(RawLine {
                        position: Position::File {
                            line: i as u64 + 1,
                            offset: 0,
                        },
                        ingest_ms: clock.now_ms(),
                        created: intended,
                        too_long: bytes.len() > max_line_bytes,
                        bytes,
                    });
                }
                sent += batch.len() as u64;
                out.send_blocking(Message::Data(batch))
                    .map_err(|_| SourceError::Disconnected)?;
            }
            out.send_blocking(Message::EndOfStream)
                .map_err(|_| SourceError::Disconnected)?;
            Ok(SourceReport {
                lines: sent,
                records_dropped: out.metrics().records_dropped(),
                ..SourceReport::default()
            })
        },
    );

    let mut run_options = RunOptions::new(
        Input::Custom {
            description: format!("open-loop generator at {rate}/s"),
            source,
        },
        options.out_dir.clone(),
        clock,
    );
    run_options.record_latency = true;
    let outcome = run(&config, run_options)?;

    let warmup_samples = (options.warmup.as_secs_f64() * rate as f64) as usize;
    let mut samples: Vec<u64> = outcome
        .latencies_ns
        .into_iter()
        .skip(warmup_samples)
        .collect();
    samples.sort_unstable();
    let us = |ns: u64| ns as f64 / 1000.0;
    let mean_us = if samples.is_empty() {
        0.0
    } else {
        samples.iter().map(|&s| s as f64).sum::<f64>() / samples.len() as f64 / 1000.0
    };
    let lag_max = Duration::from_nanos(lag_max_ns.load(Ordering::Relaxed));
    Ok(LatencyReport {
        rate_per_s: rate,
        duration_s: options.duration.as_secs_f64(),
        warmup_s: options.warmup.as_secs_f64(),
        lines_sent: outcome.accounting.lines_in,
        samples: samples.len(),
        p50_us: us(percentile(&samples, 0.50)),
        p90_us: us(percentile(&samples, 0.90)),
        p99_us: us(percentile(&samples, 0.99)),
        p999_us: us(percentile(&samples, 0.999)),
        max_us: us(samples.last().copied().unwrap_or(0)),
        mean_us,
        generator_lag_max_ms: lag_max.as_secs_f64() * 1000.0,
        generator_kept_up: lag_max <= LAG_TOLERANCE,
        batch_max_records: config.pipeline.batch_max_records,
        channel_capacity: config.pipeline.channel_capacity,
    })
}

#[cfg(test)]
mod tests {
    use super::percentile;

    #[test]
    fn nearest_rank() {
        let v: Vec<u64> = (1..=100).collect();
        assert_eq!(percentile(&v, 0.5), 50);
        assert_eq!(percentile(&v, 0.99), 99);
        assert_eq!(percentile(&v, 1.0), 100);
        assert_eq!(percentile(&[7], 0.999), 7);
        assert_eq!(percentile(&[], 0.5), 0);
    }
}
