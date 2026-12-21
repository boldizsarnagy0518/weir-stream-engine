//! Wires the four stages together and runs them.
//!
//! ```text
//! T1 source ──RawLine──▶ T2 ingest ──IngestItem──▶ T3 windows ──SinkItem──▶ T4 sink
//!  (file or TCP)        decode, validate,         windows, lateness,       JSONL files
//!                       key budget, dedup,        DQ, alerts, device
//!                       watermarks                summary
//! ```
//!
//! Each stage is one OS thread; each arrow is a bounded edge. Watermarks and
//! end-of-stream travel in-band on the same edges as the data (ADR 0002).
//!
//! [`Mode::Sequential`] runs the same operators in a single loop, without threads or
//! channels. The two modes must produce byte-identical files: that is how the tests
//! show the runtime does not change results.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::mpsc as std_mpsc;
use std::time::{Duration, Instant};

use serde::Serialize;
use weir_core::EventTime;
use weir_runtime::{
    Backpressure, CancellationToken, Clock, EdgeReceiver, EdgeSender, EdgeStats, FileSourceOptions,
    JoinError, LineReader, Message, Position, RawLine, SourceError, SourceReport, TcpSourceOptions,
    edge, run_file_source, run_tcp_source, spawn_stage, spawn_stage_cancel_on_failure,
};

use crate::config::{BackpressureConfig, Config, ConfigError};
use crate::ingest::{Ingest, IngestCounts, IngestItem};
use crate::records::SinkItem;
use crate::schema::Reason;
use crate::sink::{Sink, SinkCounts};
use crate::windowing::{WindowCounts, WindowOperator};

/// A source supplied by the caller, for example the open-loop latency generator.
pub type CustomSource = Box<
    dyn FnOnce(&EdgeSender<RawLine>, &CancellationToken) -> Result<SourceReport, SourceError>
        + Send,
>;

/// Where the input comes from.
pub enum Input {
    File(PathBuf),
    Tcp {
        /// Overrides `tcp.listen` from the configuration when set.
        listen: Option<String>,
        exit_after_connections: Option<u64>,
        handle_ctrl_c: bool,
        /// Receives the bound address once the listener is up.
        bound: Option<std_mpsc::Sender<SocketAddr>>,
    },
    Custom {
        description: String,
        source: CustomSource,
    },
}

impl Input {
    fn describe(&self) -> String {
        match self {
            Input::File(path) => format!("file:{}", path.display()),
            Input::Tcp { listen, .. } => format!("tcp:{}", listen.as_deref().unwrap_or("config")),
            Input::Custom { description, .. } => description.clone(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Four stage threads connected by bounded edges.
    Pipelined,
    /// The same operators in one loop on the calling thread. File input only.
    Sequential,
}

pub struct RunOptions {
    pub input: Input,
    pub out_dir: PathBuf,
    pub clock: Clock,
    pub mode: Mode,
    /// Test aid: the sink sleeps this long after every batch, to simulate a slow
    /// consumer and exercise backpressure.
    pub sink_delay_per_batch: Duration,
    /// Test aid: the sink fails, as a failed write would, when it is about to write
    /// record number `n + 1`. Pipelined mode only. Exercises the handling of a failed
    /// stage.
    pub sink_fail_after_records: Option<u64>,
    /// Record per-record latency at the sink (needs `output.write_accepted`).
    pub record_latency: bool,
    pub cancel: CancellationToken,
}

impl RunOptions {
    pub fn new(input: Input, out_dir: impl Into<PathBuf>, clock: Clock) -> Self {
        Self {
            input,
            out_dir: out_dir.into(),
            clock,
            mode: Mode::Pipelined,
            sink_delay_per_batch: Duration::ZERO,
            sink_fail_after_records: None,
            record_latency: false,
            cancel: CancellationToken::new(),
        }
    }
}

/// `accounting.json` (`docs/SEMANTICS.md` §12).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Accounting {
    pub lines_in: u64,
    pub dropped: u64,
    pub invalid: u64,
    pub invalid_by_reason: ReasonCounts,
    pub duplicates: u64,
    pub accepted: u64,
    pub on_time: u64,
    pub fully_late: u64,
    pub partially_late: u64,
    pub late_assignments: u64,
    pub on_time_assignments: u64,
    pub windows_emitted: u64,
    pub alerts_emitted: u64,
    pub invariant_holds: bool,
}

/// Counts per dead-letter reason, serialised as an object with all twelve keys in
/// precedence order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReasonCounts(pub [u64; 12]);

impl Serialize for ReasonCounts {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(12))?;
        for reason in Reason::ALL {
            map.serialize_entry(reason.as_str(), &self.0[reason.index()])?;
        }
        map.end()
    }
}

/// `metrics.json`: how the run went. Not deterministic, not part of the contract.
#[derive(Debug, Clone, Serialize)]
pub struct Metrics {
    pub mode: &'static str,
    pub input: String,
    pub clock: String,
    pub wall_time_ms: f64,
    pub lines_per_second: f64,
    pub settings: Settings,
    pub source: SourceReport,
    pub ingest: IngestCounts,
    pub windowing: WindowCounts,
    pub sink: SinkCounts,
    pub edges: Vec<EdgeStats>,
    pub state: StateStats,
}

#[derive(Debug, Clone, Serialize)]
pub struct Settings {
    pub batch_max_records: usize,
    pub channel_capacity: usize,
    pub source_backpressure: &'static str,
    pub watermark_every_n_records: u64,
    pub sink_delay_per_batch_ms: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct StateStats {
    pub keys_admitted: usize,
    pub dedup_peak_entries: usize,
    pub peak_live_windows: BTreeMap<String, usize>,
}

/// The result of a successful run.
#[derive(Debug)]
pub struct RunOutcome {
    pub accounting: Accounting,
    pub metrics: Metrics,
    /// Per-record latencies in nanoseconds, if requested.
    pub latencies_ns: Vec<u64>,
}

#[derive(Debug)]
pub enum RunError {
    Config(ConfigError),
    Io(String),
    /// A stage failed; `message` is the root cause.
    Stage {
        stage: String,
        message: String,
    },
    /// A stage did not drain before `pipeline.shutdown_timeout_ms`. Outputs may be
    /// incomplete.
    ShutdownTimeout {
        stage: String,
    },
}

impl RunError {
    /// The process exit code for this error (see the README).
    pub fn exit_code(&self) -> i32 {
        match self {
            RunError::Config(_) => 2,
            RunError::Io(_) | RunError::Stage { .. } => 1,
            RunError::ShutdownTimeout { .. } => 4,
        }
    }
}

impl std::fmt::Display for RunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RunError::Config(e) => write!(f, "configuration error: {e}"),
            RunError::Io(message) => f.write_str(message),
            RunError::Stage { stage, message } => write!(f, "stage `{stage}` failed: {message}"),
            RunError::ShutdownTimeout { stage } => write!(
                f,
                "stage `{stage}` did not drain before pipeline.shutdown_timeout_ms; outputs may be incomplete"
            ),
        }
    }
}

impl std::error::Error for RunError {}

impl From<ConfigError> for RunError {
    fn from(e: ConfigError) -> Self {
        RunError::Config(e)
    }
}

fn io_error(context: &str) -> impl FnOnce(io::Error) -> RunError + '_ {
    move |e| RunError::Io(format!("{context}: {e}"))
}

/// Runs the pipeline and writes every output file, including `accounting.json` and
/// `metrics.json`. A violated accounting invariant is *not* an error here: it is
/// reported in [`Accounting::invariant_holds`], and the CLI turns it into exit code 3.
pub fn run(config: &Config, options: RunOptions) -> Result<RunOutcome, RunError> {
    let started = Instant::now();
    let out_dir = options.out_dir.clone();
    let mut outcome = match options.mode {
        Mode::Pipelined => run_pipelined(config, options)?,
        Mode::Sequential => run_sequential(config, options)?,
    };
    let elapsed = started.elapsed().as_secs_f64();
    outcome.metrics.wall_time_ms = elapsed * 1000.0;
    outcome.metrics.lines_per_second = if elapsed > 0.0 {
        outcome.accounting.lines_in as f64 / elapsed
    } else {
        0.0
    };
    write_json(&out_dir.join("accounting.json"), &outcome.accounting)?;
    write_json(&out_dir.join("metrics.json"), &outcome.metrics)?;
    Ok(outcome)
}

fn write_json(path: &Path, value: &impl Serialize) -> Result<(), RunError> {
    let mut text = serde_json::to_string_pretty(value)
        .map_err(|e| RunError::Io(format!("cannot serialise {}: {e}", path.display())))?;
    text.push('\n');
    std::fs::write(path, text)
        .map_err(|e| RunError::Io(format!("cannot write {}: {e}", path.display())))
}

// ---------------------------------------------------------------------------------
// Pipelined mode
// ---------------------------------------------------------------------------------

/// Why a stage loop stopped early.
#[derive(Debug)]
enum StageError {
    /// The upstream stage stopped without sending `EndOfStream`: a consequence, not a
    /// cause.
    UpstreamLost,
    /// The downstream stage stopped: also a consequence.
    DownstreamLost,
    Failed(String),
}

impl StageError {
    fn is_consequence(&self) -> bool {
        matches!(self, StageError::UpstreamLost | StageError::DownstreamLost)
    }

    fn message(&self) -> String {
        match self {
            StageError::UpstreamLost => "upstream stage stopped unexpectedly".to_string(),
            StageError::DownstreamLost => "downstream stage stopped unexpectedly".to_string(),
            StageError::Failed(message) => message.clone(),
        }
    }
}

fn send<T>(output: &EdgeSender<T>, message: Message<T>) -> Result<(), StageError> {
    output
        .send_blocking(message)
        .map(|_| ())
        .map_err(|_| StageError::DownstreamLost)
}

/// Sends the buffered items as messages of at most `batch_max` records.
fn flush<T>(
    output: &EdgeSender<T>,
    buffer: &mut Vec<T>,
    batch_max: usize,
) -> Result<(), StageError> {
    if buffer.len() <= batch_max {
        if !buffer.is_empty() {
            let full = std::mem::replace(buffer, Vec::with_capacity(batch_max));
            send(output, Message::Data(full))?;
        }
        return Ok(());
    }
    let mut items = buffer.drain(..);
    loop {
        let chunk: Vec<T> = items.by_ref().take(batch_max).collect();
        if chunk.is_empty() {
            return Ok(());
        }
        send(output, Message::Data(chunk))?;
    }
}

/// T2. Each watermark advance is sent right after the item that caused it, so T3
/// judges that item against the *previous* watermark, as §6 requires.
fn ingest_loop(
    mut ingest: Ingest,
    mut input: EdgeReceiver<RawLine>,
    output: EdgeSender<IngestItem>,
    batch_max: usize,
) -> Result<Ingest, StageError> {
    let mut batch = Vec::with_capacity(batch_max);
    loop {
        match input.recv_blocking() {
            None => return Err(StageError::UpstreamLost),
            Some(Message::Data(lines)) => {
                for line in lines {
                    let (item, advanced) = ingest.process(line);
                    batch.push(item);
                    if let Some(watermark) = advanced {
                        flush(&output, &mut batch, batch_max)?;
                        send(&output, Message::Watermark(watermark))?;
                    } else if batch.len() >= batch_max {
                        flush(&output, &mut batch, batch_max)?;
                    }
                }
                // Do not hold records back waiting for a full batch.
                flush(&output, &mut batch, batch_max)?;
            }
            // Sources do not produce watermarks: event time is only known after decoding.
            Some(Message::Watermark(_)) => {}
            Some(Message::EndOfStream) => {
                flush(&output, &mut batch, batch_max)?;
                send(&output, Message::Watermark(ingest.end_of_stream()))?;
                send(&output, Message::EndOfStream)?;
                return Ok(ingest);
            }
        }
    }
}

/// T3.
fn window_loop(
    mut operator: WindowOperator,
    mut input: EdgeReceiver<IngestItem>,
    output: EdgeSender<SinkItem>,
    batch_max: usize,
) -> Result<WindowOperator, StageError> {
    let mut out = Vec::with_capacity(batch_max);
    loop {
        match input.recv_blocking() {
            None => return Err(StageError::UpstreamLost),
            Some(Message::Data(items)) => {
                for item in items {
                    operator.on_item(item, &mut out);
                    if out.len() >= batch_max {
                        flush(&output, &mut out, batch_max)?;
                    }
                }
                flush(&output, &mut out, batch_max)?;
            }
            Some(Message::Watermark(watermark)) => {
                operator.on_watermark(watermark, &mut out);
                flush(&output, &mut out, batch_max)?;
            }
            Some(Message::EndOfStream) => {
                // T2 always sends the +∞ watermark first; this is a safety net.
                operator.on_watermark(EventTime::MAX, &mut out);
                operator.on_end(&mut out);
                flush(&output, &mut out, batch_max)?;
                send(&output, Message::EndOfStream)?;
                return Ok(operator);
            }
        }
    }
}

/// T4.
fn sink_loop(
    mut sink: Sink,
    mut input: EdgeReceiver<SinkItem>,
    delay_per_batch: Duration,
    fail_after_records: Option<u64>,
) -> Result<(SinkCounts, Vec<u64>), StageError> {
    let mut written = 0u64;
    loop {
        match input.recv_blocking() {
            None => return Err(StageError::UpstreamLost),
            Some(Message::Data(items)) => {
                for item in &items {
                    if fail_after_records == Some(written) {
                        return Err(StageError::Failed(
                            "simulated write failure (test aid)".to_string(),
                        ));
                    }
                    sink.write(item)
                        .map_err(|e| StageError::Failed(e.to_string()))?;
                    written += 1;
                }
                if !delay_per_batch.is_zero() {
                    std::thread::sleep(delay_per_batch);
                }
            }
            Some(Message::Watermark(_)) => {}
            Some(Message::EndOfStream) => {
                return sink.finish().map_err(|e| StageError::Failed(e.to_string()));
            }
        }
    }
}

fn spawn_error(e: io::Error) -> RunError {
    RunError::Io(format!("cannot start a stage thread: {e}"))
}

fn run_pipelined(config: &Config, options: RunOptions) -> Result<RunOutcome, RunError> {
    let p = &config.pipeline;
    let batch_max = p.batch_max_records;
    let input_description = options.input.describe();

    let ingest = Ingest::new(config).map_err(|e| RunError::Config(ConfigError(e.to_string())))?;
    let windows = WindowOperator::new(config)?;
    let sink = Sink::create(
        &options.out_dir,
        config.output.write_accepted,
        options.record_latency,
    )
    .map_err(io_error("cannot create the output files"))?;

    let source_policy: Backpressure = p.source_backpressure.into();
    let (source_tx, source_rx) =
        edge::<RawLine>("source->ingest", p.channel_capacity, source_policy);
    let (ingest_tx, ingest_rx) =
        edge::<IngestItem>("ingest->windows", p.channel_capacity, Backpressure::Block);
    let (window_tx, window_rx) =
        edge::<SinkItem>("windows->sink", p.channel_capacity, Backpressure::Block);
    let edge_metrics = [
        source_tx.metrics(),
        ingest_tx.metrics(),
        window_tx.metrics(),
    ];

    // The source stops when the caller cancels, or when a later stage fails. Without the
    // second, a TCP source whose clients are quiet would not notice the failure.
    // A child token, so a failure does not cancel the caller's token.
    let stop = options.cancel.child_token();

    // Start from the end of the pipeline, so every consumer exists before its producer.
    let delay = options.sink_delay_per_batch;
    let fail_after = options.sink_fail_after_records;
    let sink_stage = spawn_stage_cancel_on_failure("sink", stop.clone(), move || {
        sink_loop(sink, window_rx, delay, fail_after)
    })
    .map_err(spawn_error)?;
    let window_stage = spawn_stage_cancel_on_failure("windows", stop.clone(), move || {
        window_loop(windows, ingest_rx, window_tx, batch_max)
    })
    .map_err(spawn_error)?;
    let ingest_stage = spawn_stage_cancel_on_failure("ingest", stop.clone(), move || {
        ingest_loop(ingest, source_rx, ingest_tx, batch_max)
    })
    .map_err(spawn_error)?;

    let cancel = stop;
    let clock = options.clock;
    let max_line_bytes = p.max_line_bytes;
    let tcp = config.tcp.clone();
    let input = options.input;
    let source_stage = spawn_stage("source", move || match input {
        Input::File(path) => run_file_source(
            &FileSourceOptions {
                path,
                max_line_bytes,
                batch_max_records: batch_max,
                clock,
            },
            &source_tx,
            &cancel,
        ),
        Input::Tcp {
            listen,
            exit_after_connections,
            handle_ctrl_c,
            bound,
        } => run_tcp_source(
            &TcpSourceOptions {
                listen: listen.unwrap_or(tcp.listen),
                max_connections: tcp.max_connections,
                max_line_bytes,
                batch_max_records: batch_max,
                clock,
                exit_after_connections,
                handle_ctrl_c,
            },
            &source_tx,
            &cancel,
            move |addr| {
                if let Some(bound) = bound {
                    // The receiver may have gone away; that is fine.
                    let _ = bound.send(addr);
                }
            },
        ),
        Input::Custom { source, .. } => source(&source_tx, &cancel),
    })
    .map_err(spawn_error)?;

    // The source runs as long as there is input. Once it has finished, the remaining
    // stages drain the bounded queues and then fire every window still open, so they
    // get a deadline. That last flush grows with the number of open windows, not with
    // the queue capacity: `shutdown_timeout_ms` must allow for it (LIMITATIONS.md).
    let source_result = source_stage.join();
    let deadline = Instant::now() + Duration::from_millis(p.shutdown_timeout_ms);
    let ingest_result = ingest_stage.join_until(deadline);
    let window_result = window_stage.join_until(deadline);
    let sink_result = sink_stage.join_until(deadline);

    let Finished {
        source: source_report,
        ingest,
        windows,
        sink: (sink_counts, latencies_ns),
    } = collect(source_result, ingest_result, window_result, sink_result)?;

    let accounting = accounting(
        &source_report,
        ingest.counts(),
        windows.counts(),
        &sink_counts,
        windows.assignments_per_reading(),
        windows.writes_accepted(),
    );
    let metrics = Metrics {
        mode: "pipelined",
        input: input_description,
        clock: clock.to_string(),
        wall_time_ms: 0.0,
        lines_per_second: 0.0,
        settings: settings(config, delay),
        source: source_report,
        ingest: ingest.counts().clone(),
        windowing: windows.counts().clone(),
        sink: sink_counts,
        edges: edge_metrics.iter().map(|m| m.snapshot()).collect(),
        state: state_stats(&ingest, &windows),
    };
    Ok(RunOutcome {
        accounting,
        metrics,
        latencies_ns,
    })
}

type Joined<T> = Result<Result<T, StageError>, JoinError>;

/// What the four stages hand back when they all finish normally.
struct Finished {
    source: SourceReport,
    ingest: Ingest,
    windows: WindowOperator,
    sink: (SinkCounts, Vec<u64>),
}

/// Turns the four join results into either the stage reports or the root-cause error.
fn collect(
    source: Result<Result<SourceReport, SourceError>, JoinError>,
    ingest: Joined<Ingest>,
    windows: Joined<WindowOperator>,
    sink: Joined<(SinkCounts, Vec<u64>)>,
) -> Result<Finished, RunError> {
    // A timeout or a panic is reported first: both are definite failures.
    let joins: [(&str, Option<&JoinError>); 4] = [
        ("source", source.as_ref().err()),
        ("ingest", ingest.as_ref().err()),
        ("windows", windows.as_ref().err()),
        ("sink", sink.as_ref().err()),
    ];
    for (stage, error) in joins {
        match error {
            Some(JoinError::TimedOut { .. }) => {
                return Err(RunError::ShutdownTimeout {
                    stage: stage.to_string(),
                });
            }
            Some(JoinError::Panicked { message, .. }) => {
                return Err(RunError::Stage {
                    stage: stage.to_string(),
                    message: format!("panicked: {message}"),
                });
            }
            None => {}
        }
    }
    fn flatten<T>(r: Joined<T>) -> Result<T, StageError> {
        r.unwrap_or_else(|e| Err(StageError::Failed(e.to_string())))
    }
    let source = source
        .unwrap_or_else(|e| {
            Err(SourceError::Io {
                context: e.to_string(),
                source: io::Error::other("join failed"),
            })
        })
        .map_err(|e| match e {
            SourceError::Disconnected => StageError::DownstreamLost,
            other => StageError::Failed(other.to_string()),
        });
    let ingest = flatten(ingest);
    let windows = flatten(windows);
    let sink = flatten(sink);

    // Report the root cause: the first failure that is not a consequence of another.
    let errors = [
        ("source", source.as_ref().err()),
        ("ingest", ingest.as_ref().err()),
        ("windows", windows.as_ref().err()),
        ("sink", sink.as_ref().err()),
    ];
    let root = errors
        .iter()
        .find(|(_, e)| e.is_some_and(|e| !e.is_consequence()))
        .or_else(|| errors.iter().find(|(_, e)| e.is_some()));
    if let Some((stage, Some(error))) = root {
        return Err(RunError::Stage {
            stage: (*stage).to_string(),
            message: error.message(),
        });
    }
    match (source, ingest, windows, sink) {
        (Ok(source), Ok(ingest), Ok(windows), Ok(sink)) => Ok(Finished {
            source,
            ingest,
            windows,
            sink,
        }),
        _ => Err(RunError::Stage {
            stage: "pipeline".to_string(),
            message: "a stage failed without a reported cause".to_string(),
        }),
    }
}

// ---------------------------------------------------------------------------------
// Sequential mode
// ---------------------------------------------------------------------------------

fn run_sequential(config: &Config, options: RunOptions) -> Result<RunOutcome, RunError> {
    let Input::File(path) = &options.input else {
        return Err(RunError::Config(ConfigError(
            "sequential mode reads files only".to_string(),
        )));
    };
    let input_description = options.input.describe();
    let mut ingest =
        Ingest::new(config).map_err(|e| RunError::Config(ConfigError(e.to_string())))?;
    let mut windows = WindowOperator::new(config)?;
    let mut sink = Sink::create(
        &options.out_dir,
        config.output.write_accepted,
        options.record_latency,
    )
    .map_err(io_error("cannot create the output files"))?;

    let file = File::open(path)
        .map_err(|e| RunError::Io(format!("cannot open {}: {e}", path.display())))?;
    let mut lines = LineReader::new(
        BufReader::with_capacity(64 * 1024, file),
        config.pipeline.max_line_bytes,
    );
    let mut out = Vec::new();
    let mut source_report = SourceReport::default();
    let write_all = |sink: &mut Sink, out: &mut Vec<SinkItem>| -> Result<(), RunError> {
        for item in out.drain(..) {
            sink.write(&item).map_err(io_error("cannot write output"))?;
        }
        Ok(())
    };

    while let Some(line) = lines
        .next_line()
        .map_err(|e| RunError::Io(format!("cannot read {}: {e}", path.display())))?
    {
        source_report.lines += 1;
        let position = Position::File {
            line: line.number,
            offset: line.offset,
        };
        let (item, advanced) = ingest.process(RawLine::from_line(position, line, options.clock));
        windows.on_item(item, &mut out);
        if let Some(watermark) = advanced {
            windows.on_watermark(watermark, &mut out);
        }
        write_all(&mut sink, &mut out)?;
    }
    windows.on_watermark(ingest.end_of_stream(), &mut out);
    windows.on_end(&mut out);
    write_all(&mut sink, &mut out)?;
    let (sink_counts, latencies_ns) = sink.finish().map_err(io_error("cannot write output"))?;

    let accounting = accounting(
        &source_report,
        ingest.counts(),
        windows.counts(),
        &sink_counts,
        windows.assignments_per_reading(),
        windows.writes_accepted(),
    );
    let metrics = Metrics {
        mode: "sequential",
        input: input_description,
        clock: options.clock.to_string(),
        wall_time_ms: 0.0,
        lines_per_second: 0.0,
        settings: settings(config, options.sink_delay_per_batch),
        source: source_report,
        ingest: ingest.counts().clone(),
        windowing: windows.counts().clone(),
        sink: sink_counts,
        edges: Vec::new(),
        state: state_stats(&ingest, &windows),
    };
    Ok(RunOutcome {
        accounting,
        metrics,
        latencies_ns,
    })
}

// ---------------------------------------------------------------------------------
// Reports
// ---------------------------------------------------------------------------------

/// Builds `accounting.json` from counts taken at *different* stages, so the invariant
/// checks that nothing was lost or invented between them. `per_reading` is the number
/// of window assignments per accepted reading, and `writes_accepted` says whether
/// `accepted.jsonl` is on.
fn accounting(
    source: &SourceReport,
    i: &IngestCounts,
    w: &WindowCounts,
    sink: &SinkCounts,
    per_reading: u64,
    writes_accepted: bool,
) -> Accounting {
    let invalid = i.invalid();
    let conservation = source.lines == source.records_dropped + invalid + i.duplicates + i.accepted;
    let classification = i.accepted == w.on_time + w.fully_late;
    // Every accepted reading is assigned to the same number of windows, and every
    // assignment is either late (counted by T3) or one unit of `count` in a window
    // record that reached the sink. This catches a reading lost inside T3, which the
    // classification cannot: T3 counts a reading as on time without adding it anywhere.
    let assignments = u128::from(i.accepted) * u128::from(per_reading)
        == u128::from(sink.on_time_assignments) + u128::from(w.late_assignments);
    // Everything T2 produced reached T3, and everything T3 produced reached the sink.
    let delivery = w.accepted == i.accepted
        && w.duplicates == i.duplicates
        && w.dead_letters == invalid
        && sink.dead_letters == invalid
        && sink.duplicates == i.duplicates
        && sink.windows == w.windows_emitted
        && sink.alerts == w.alerts_emitted
        // One late record per reading with at least one late window (SEMANTICS §6).
        && sink.late == w.partially_late + w.fully_late
        && sink.accepted == if writes_accepted { w.accepted } else { 0 };
    Accounting {
        lines_in: source.lines,
        dropped: source.records_dropped,
        invalid,
        invalid_by_reason: ReasonCounts(i.invalid_by_reason),
        duplicates: i.duplicates,
        accepted: i.accepted,
        on_time: w.on_time,
        fully_late: w.fully_late,
        partially_late: w.partially_late,
        late_assignments: w.late_assignments,
        on_time_assignments: sink.on_time_assignments,
        windows_emitted: w.windows_emitted,
        alerts_emitted: w.alerts_emitted,
        invariant_holds: conservation && classification && assignments && delivery,
    }
}

fn settings(config: &Config, sink_delay: Duration) -> Settings {
    Settings {
        batch_max_records: config.pipeline.batch_max_records,
        channel_capacity: config.pipeline.channel_capacity,
        source_backpressure: match config.pipeline.source_backpressure {
            BackpressureConfig::Block => "block",
            BackpressureConfig::DropNewest => "drop_newest",
        },
        watermark_every_n_records: config.time.watermark_every_n_records,
        sink_delay_per_batch_ms: sink_delay.as_secs_f64() * 1000.0,
    }
}

fn state_stats(ingest: &Ingest, windows: &WindowOperator) -> StateStats {
    StateStats {
        keys_admitted: ingest.keys_admitted(),
        dedup_peak_entries: ingest.dedup_peak_entries(),
        peak_live_windows: windows
            .peak_live_windows()
            .into_iter()
            .map(|(name, peak)| (name.to_string(), peak))
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The counters of the golden run, as `accounting` receives them, and the number
    /// of window assignments per reading.
    fn golden() -> (Metrics, u64) {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden");
        let config = Config::load(&dir.join("config.toml")).expect("golden config");
        let out = std::env::temp_dir().join(format!("weir-unit-accounting-{}", std::process::id()));
        let mut options = RunOptions::new(
            Input::File(dir.join("input.ndjson")),
            out,
            Clock::Fixed(100_000),
        );
        options.mode = Mode::Sequential;
        let outcome = run(&config, options).expect("golden run");
        let per_reading = WindowOperator::new(&config)
            .expect("operator")
            .assignments_per_reading();
        (outcome.metrics, per_reading)
    }

    fn holds(m: &Metrics, per_reading: u64) -> bool {
        accounting(
            &m.source,
            &m.ingest,
            &m.windowing,
            &m.sink,
            per_reading,
            false,
        )
        .invariant_holds
    }

    #[test]
    fn a_reading_lost_inside_the_window_stage_breaks_the_invariant() {
        let (metrics, per_reading) = golden();
        assert_eq!(per_reading, 3); // t10 contributes 1 window, s20 contributes 2
        assert!(holds(&metrics, per_reading));

        // T3 counted a reading as on time, but added it to no window: its three
        // assignments are missing from the window records. Conservation and
        // classification both still hold; only the assignment balance notices.
        let mut lost = metrics.clone();
        lost.sink.on_time_assignments -= 3;
        assert!(!holds(&lost, per_reading));

        // The same if T3 dropped one late assignment instead of counting it.
        let mut uncounted = metrics;
        uncounted.windowing.late_assignments -= 1;
        assert!(!holds(&uncounted, per_reading));
    }
}
