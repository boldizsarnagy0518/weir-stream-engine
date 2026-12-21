//! Helpers shared by the integration tests.
#![allow(dead_code)]
// each test binary uses a different subset
// Test code: helpers outside #[test] functions may panic on failure too.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use weir_runtime::Clock;
use weir_telemetry::config::Config;
use weir_telemetry::generator::{GenOptions, GroundTruth, Profile, generate};
use weir_telemetry::pipeline::{Input, Mode, RunOptions, RunOutcome, run};

/// Later than all generated data, earlier than the injected future timestamps.
pub const CLOCK: Clock = Clock::Fixed(1_798_761_600_000);

/// The deterministic output files (everything except metrics.json).
pub const OUTPUTS: [&str; 7] = [
    "windows.jsonl",
    "late.jsonl",
    "dead_letters.jsonl",
    "duplicates.jsonl",
    "alerts.jsonl",
    "device_summary.jsonl",
    "accounting.json",
];

/// A fresh, empty directory under the system temp dir. Not deleted automatically, so
/// a failing test leaves its files for inspection; the OS cleans the temp dir.
pub fn temp_dir(name: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("weir-test-{}-{name}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

pub fn generate_file(
    dir: &Path,
    profile: Profile,
    seed: u64,
    events: u64,
) -> (PathBuf, GroundTruth) {
    let options = GenOptions {
        profile,
        seed,
        events,
        devices: 20,
        ..GenOptions::default()
    };
    let mut bytes = Vec::new();
    let truth = generate(&options, &mut bytes).expect("generate");
    let path = dir.join(format!("{profile}-{seed}.ndjson"));
    fs::write(&path, bytes).expect("write input");
    (path, truth)
}

/// The repository's default configuration with some keys overridden.
pub fn config(overrides: &str) -> Config {
    let base = include_str!("../../../../config/weir.toml");
    // TOML forbids repeating a table, so overrides replace whole `[section]` blocks.
    let mut text = String::new();
    let override_sections: Vec<&str> = overrides
        .lines()
        .filter(|l| l.starts_with('[') && !l.starts_with("[["))
        .collect();
    let mut skipping = false;
    for line in base.lines() {
        if line.starts_with('[') {
            skipping = override_sections.contains(&line.trim());
        }
        if !skipping {
            text.push_str(line);
            text.push('\n');
        }
    }
    text.push_str(overrides);
    Config::parse(&text).expect("valid test config")
}

pub fn run_file(config: &Config, input: &Path, out: &Path, mode: Mode) -> RunOutcome {
    let mut options = RunOptions::new(Input::File(input.to_path_buf()), out, CLOCK);
    options.mode = mode;
    run(config, options).expect("run succeeds")
}

pub fn read(dir: &Path, name: &str) -> Vec<u8> {
    fs::read(dir.join(name)).unwrap_or_else(|e| panic!("read {name}: {e}"))
}

pub fn assert_same_outputs(a: &Path, b: &Path) {
    for name in OUTPUTS {
        assert!(
            read(a, name) == read(b, name),
            "{name} differs between {} and {}",
            a.display(),
            b.display()
        );
    }
}

pub fn lines(dir: &Path, name: &str) -> Vec<serde_json::Value> {
    String::from_utf8(read(dir, name))
        .expect("utf-8 output")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid JSON line"))
        .collect()
}
