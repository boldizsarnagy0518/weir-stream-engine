//! The `weir` command-line tool.
//!
//! Exit codes: 0 success; 1 runtime error; 2 configuration or usage error;
//! 3 accounting invariant violated; 4 shutdown timeout (outputs may be incomplete).

use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand};
use weir_runtime::Clock;
use weir_telemetry::config::Config;
use weir_telemetry::generator::{GenOptions, Profile, generate};
use weir_telemetry::latency::{LatencyOptions, run_latency};
use weir_telemetry::pipeline::{Input, Mode, RunError, RunOptions, run};
use weir_telemetry::send::send_file;

#[derive(Parser)]
#[command(
    name = "weir",
    version,
    about = "Event-time stream processing for sensor telemetry"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Process a file or a TCP stream and write the output files.
    Run {
        #[arg(long)]
        config: PathBuf,
        /// Newline-delimited JSON input file.
        #[arg(long, conflicts_with = "tcp")]
        input: Option<PathBuf>,
        /// Listen for newline-delimited JSON over TCP instead of reading a file.
        #[arg(long)]
        tcp: bool,
        /// Address to listen on (overrides `tcp.listen`).
        #[arg(long, requires = "tcp")]
        listen: Option<String>,
        /// Stop after this many TCP connections have closed.
        #[arg(long, requires = "tcp")]
        exit_after_connections: Option<u64>,
        /// Output directory.
        #[arg(long)]
        out: PathBuf,
        /// `wall`, or `fixed:<ms since epoch>` for reproducible runs.
        #[arg(long, default_value = "wall")]
        clock: Clock,
        /// Run the operators in one thread, without channels (file input only).
        #[arg(long)]
        sequential: bool,
        /// Test aid: the sink sleeps this many milliseconds after each batch.
        #[arg(long, default_value_t = 0, hide = true)]
        debug_sink_delay_ms: u64,
    },
    /// Generate synthetic input plus a ground-truth file (`<out>.truth.json`).
    Gen {
        #[arg(long, default_value = "clean")]
        profile: Profile,
        #[arg(long, default_value_t = 100_000)]
        events: u64,
        #[arg(long, default_value_t = 100)]
        devices: u32,
        #[arg(long, default_value_t = 1)]
        seed: u64,
        #[arg(long, default_value_t = weir_telemetry::generator::DEFAULT_START_MS)]
        start_ms: i64,
        #[arg(long, default_value_t = 1000)]
        period_ms: i64,
        #[arg(long, default_value_t = 4096)]
        max_line_bytes: usize,
        #[arg(long)]
        out: PathBuf,
    },
    /// Send a file's lines to a TCP listener.
    Send {
        #[arg(long)]
        input: PathBuf,
        #[arg(long, default_value = "127.0.0.1:7878")]
        addr: String,
        /// Lines per second; unpaced if omitted.
        #[arg(long)]
        rate: Option<u64>,
    },
    /// Measure open-loop latency in-process (pass-through workload).
    BenchLatency {
        #[arg(long)]
        config: PathBuf,
        /// Records per second.
        #[arg(long)]
        rate: u64,
        #[arg(long, default_value_t = 10)]
        duration_s: u64,
        #[arg(long, default_value_t = 2)]
        warmup_s: u64,
        #[arg(long, default_value_t = 1000)]
        devices: u32,
        #[arg(long, default_value_t = 1)]
        seed: u64,
        /// Directory for the run's output files.
        #[arg(long)]
        out: PathBuf,
    },
    /// Validate a configuration file and print it back.
    CheckConfig {
        #[arg(long)]
        config: PathBuf,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match execute(cli.command) {
        Ok(code) => ExitCode::from(code),
        Err(e) => {
            eprintln!("weir: {e}");
            let code = e.exit_code();
            if matches!(e, RunError::ShutdownTimeout { .. }) {
                // Stage threads may still be running; ending the process stops them.
                std::process::exit(code);
            }
            ExitCode::from(u8::try_from(code).unwrap_or(1))
        }
    }
}

fn load(path: &Path) -> Result<Config, RunError> {
    Config::load(path).map_err(RunError::Config)
}

fn execute(command: Command) -> Result<u8, RunError> {
    match command {
        Command::Run {
            config,
            input,
            tcp,
            listen,
            exit_after_connections,
            out,
            clock,
            sequential,
            debug_sink_delay_ms,
        } => {
            let config = load(&config)?;
            let input = match (input, tcp) {
                (Some(path), false) => Input::File(path),
                (None, true) => {
                    // Report the address actually bound (port 0 picks a free one).
                    let (bound, address) = std::sync::mpsc::channel();
                    std::thread::spawn(move || {
                        if let Ok(addr) = address.recv() {
                            eprintln!("weir: listening on {addr} (Ctrl-C to stop)");
                        }
                    });
                    Input::Tcp {
                        listen,
                        exit_after_connections,
                        handle_ctrl_c: true,
                        bound: Some(bound),
                    }
                }
                _ => {
                    return Err(RunError::Config(weir_telemetry::config::ConfigError(
                        "give either --input <file> or --tcp".to_string(),
                    )));
                }
            };
            let mut options = RunOptions::new(input, out, clock);
            options.mode = if sequential {
                Mode::Sequential
            } else {
                Mode::Pipelined
            };
            options.sink_delay_per_batch = Duration::from_millis(debug_sink_delay_ms);
            let outcome = run(&config, options)?;
            let a = &outcome.accounting;
            eprintln!(
                "weir: {} lines in {:.0} ms: {} accepted ({} fully late, {} partially late), {} invalid, {} duplicates, {} dropped; {} windows, {} alerts",
                a.lines_in,
                outcome.metrics.wall_time_ms,
                a.accepted,
                a.fully_late,
                a.partially_late,
                a.invalid,
                a.duplicates,
                a.dropped,
                a.windows_emitted,
                a.alerts_emitted
            );
            if a.invariant_holds {
                Ok(0)
            } else {
                eprintln!("weir: accounting invariant violated; see accounting.json");
                Ok(3)
            }
        }
        Command::Gen {
            profile,
            events,
            devices,
            seed,
            start_ms,
            period_ms,
            max_line_bytes,
            out,
        } => {
            let options = GenOptions {
                profile,
                seed,
                events,
                devices,
                start_ms,
                period_ms,
                max_line_bytes,
            };
            if let Some(parent) = out.parent().filter(|p| !p.as_os_str().is_empty()) {
                std::fs::create_dir_all(parent).map_err(|e| {
                    RunError::Io(format!("cannot create {}: {e}", parent.display()))
                })?;
            }
            let file = File::create(&out)
                .map_err(|e| RunError::Io(format!("cannot create {}: {e}", out.display())))?;
            let mut writer = BufWriter::with_capacity(1 << 20, file);
            let truth = generate(&options, &mut writer)
                .and_then(|t| writer.flush().map(|()| t))
                .map_err(|e| RunError::Io(format!("cannot write {}: {e}", out.display())))?;
            let truth_path = out.with_extension("truth.json");
            let text =
                serde_json::to_string_pretty(&truth).map_err(|e| RunError::Io(e.to_string()))?;
            std::fs::write(&truth_path, text + "\n")
                .map_err(|e| RunError::Io(format!("cannot write {}: {e}", truth_path.display())))?;
            eprintln!(
                "weir: wrote {} lines to {} and the ground truth to {}",
                truth.lines,
                out.display(),
                truth_path.display()
            );
            Ok(0)
        }
        Command::Send { input, addr, rate } => {
            let sent = send_file(&input, &addr, rate).map_err(|e| RunError::Io(e.to_string()))?;
            eprintln!("weir: sent {sent} lines to {addr}");
            Ok(0)
        }
        Command::BenchLatency {
            config,
            rate,
            duration_s,
            warmup_s,
            devices,
            seed,
            out,
        } => {
            let config = load(&config)?;
            let options = LatencyOptions {
                rate_per_s: rate,
                duration: Duration::from_secs(duration_s),
                warmup: Duration::from_secs(warmup_s),
                devices,
                seed,
                out_dir: out.clone(),
            };
            let report = run_latency(&config, &options)?;
            let text =
                serde_json::to_string_pretty(&report).map_err(|e| RunError::Io(e.to_string()))?;
            let path = out.join("latency.json");
            std::fs::write(&path, format!("{text}\n"))
                .map_err(|e| RunError::Io(format!("cannot write {}: {e}", path.display())))?;
            println!("{text}");
            Ok(0)
        }
        Command::CheckConfig { config } => {
            let parsed = load(&config)?;
            println!("{parsed:#?}");
            eprintln!("weir: {} is valid", config.display());
            Ok(0)
        }
    }
}
