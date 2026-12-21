//! Golden files: a hand-written 28-line input that exercises every rule of
//! `docs/SEMANTICS.md`, and the expected outputs.
//!
//! The expected files were produced by the independent oracle (`oracle/`), not by
//! the engine, and the key values were checked by hand (see `golden/README.md`).
//! They are compared as the oracle's `compare.py` does (§13): multisets of records,
//! JSON types must match, floats bit for bit, dead letters without `raw`.
// Test code: helpers outside #[test] functions may panic on failure too.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::path::Path;

use common::*;
use weir_runtime::Clock;
use weir_telemetry::config::Config;
use weir_telemetry::pipeline::{Input, Mode, RunOptions, run};

fn golden(name: &str) -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(name)
}

/// A canonical text form of a JSON value: object keys sorted, integers and floats
/// told apart by their literal, floats compared by bit pattern.
fn canonical(value: &serde_json::Value) -> String {
    use serde_json::Value;
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::String(s) => format!("{s:?}"),
        Value::Number(n) => {
            let text = n.to_string();
            if text.contains(['.', 'e', 'E']) {
                let bits = n.as_f64().map(f64::to_bits).unwrap_or_default();
                format!("f:{bits:016x}")
            } else {
                format!("i:{text}")
            }
        }
        Value::Array(items) => {
            let inner: Vec<String> = items.iter().map(canonical).collect();
            format!("[{}]", inner.join(","))
        }
        Value::Object(fields) => {
            let mut entries: Vec<String> = fields
                .iter()
                .map(|(k, v)| format!("{k:?}:{}", canonical(v)))
                .collect();
            entries.sort();
            format!("{{{}}}", entries.join(","))
        }
    }
}

fn records(path: &Path, drop_raw: bool) -> Vec<String> {
    let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let mut out: Vec<String> = if path.extension().is_some_and(|e| e == "json") {
        vec![text]
    } else {
        text.lines().map(str::to_string).collect()
    }
    .iter()
    .map(|line| {
        let mut value: serde_json::Value = serde_json::from_str(line).expect("valid JSON");
        if drop_raw {
            if let Some(object) = value.as_object_mut() {
                object.remove("raw");
            }
        }
        canonical(&value)
    })
    .collect();
    out.sort();
    out
}

fn check(out: &Path) {
    for name in OUTPUTS {
        let expected = records(&golden("expected").join(name), name == "dead_letters.jsonl");
        let actual = records(&out.join(name), name == "dead_letters.jsonl");
        assert_eq!(actual, expected, "{name}");
    }
}

#[test]
fn engine_matches_the_golden_files_in_both_modes() {
    let config = Config::load(&golden("config.toml")).expect("golden config");
    let dir = temp_dir("golden");
    for mode in [Mode::Sequential, Mode::Pipelined] {
        let out = dir.join(format!("{mode:?}"));
        let mut options = RunOptions::new(
            Input::File(golden("input.ndjson")),
            &out,
            Clock::Fixed(100_000),
        );
        options.mode = mode;
        let outcome = run(&config, options).expect("run");
        assert!(outcome.accounting.invariant_holds);
        check(&out);
    }
}

#[test]
fn hand_checked_facts() {
    // A few values worked out by hand, so a wrong golden file cannot go unnoticed.
    let config = Config::load(&golden("config.toml")).expect("golden config");
    let out = temp_dir("golden-facts");
    let outcome = run(
        &config,
        RunOptions::new(
            Input::File(golden("input.ndjson")),
            &out,
            Clock::Fixed(100_000),
        ),
    )
    .expect("run");
    let a = &outcome.accounting;
    // 28 lines = 13 invalid (one per reason, two malformed) + 1 duplicate + 14 accepted.
    assert_eq!(
        (a.lines_in, a.invalid, a.duplicates, a.accepted),
        (28, 13, 1, 14)
    );
    // Lines 9, 10 and 27 are partially late, line 12 fully late: 2 + 2 + 2 + 3 late windows.
    assert_eq!(
        (a.partially_late, a.fully_late, a.late_assignments),
        (3, 1, 9)
    );
    // Each reading has 1 (t10) + 2 (s20) window assignments: 14 × 3 = 42 = 33 + 9.
    // Per spec: t10 has 14 − 4 late = 10 on time, s20 has 28 − 5 late = 23 on time.
    assert_eq!(a.on_time_assignments, 33);

    let windows = lines(&out, "windows.jsonl");
    let find = |name: &str, device: &str, sensor: &str, start: i64| {
        windows
            .iter()
            .find(|w| {
                w["window"] == name
                    && w["device_id"] == device
                    && w["sensor"] == sensor
                    && w["start_ms"] == start
            })
            .unwrap_or_else(|| panic!("window {name} {device} {sensor} {start}"))
            .clone()
    };
    // Line 27 re-sends line 8 after its dedup entry was evicted (W 27000 − H 10000 >
    // 11000): it is accepted again and shows up as a hidden duplicate.
    let hidden = find("s20", "pump-1", "pressure", 10_000);
    assert_eq!(
        (hidden["count"].as_u64(), hidden["seq_missing"].as_i64()),
        (Some(3), Some(-1))
    );
    // Two equal vibration values with stuck_min_samples = 2.
    assert_eq!(find("t10", "fan-2", "vibration", 0)["stuck"], true);
    // 45.5 then -0: the strictly smaller -0.0 replaces the minimum, and keeps its sign.
    let signed = find("t10", "fan-2", "vibration", 20_000);
    assert_eq!(
        signed["min"].as_f64().map(f64::to_bits),
        Some((-0.0f64).to_bits())
    );
}
