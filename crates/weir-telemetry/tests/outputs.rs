//! The output directory: what a run leaves behind when it fails, or when settings change.
// Test code: helpers outside #[test] functions may panic on failure too.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use common::*;
use weir_telemetry::generator::Profile;
use weir_telemetry::pipeline::{Input, Mode, RunOptions, run};

const REPORTS: [&str; 3] = ["accounting.json", "metrics.json", "accepted.jsonl"];

#[test]
fn a_failed_run_leaves_no_report_of_an_earlier_run() {
    // `accounting.json` is written only when a run succeeds. If an earlier run's copy
    // survived a failed run, it would vouch for outputs it does not describe (audit F2).
    let dir = temp_dir("stale-reports");
    let (input, _) = generate_file(&dir, Profile::Faulty, 3, 500);
    for mode in [Mode::Pipelined, Mode::Sequential] {
        let out = dir.join(format!("{mode:?}"));
        let with_accepted = config("[output]\nwrite_accepted = true\n");
        let outcome = run_file(&with_accepted, &input, &out, mode);
        assert!(outcome.accounting.invariant_holds);
        for name in REPORTS {
            assert!(out.join(name).exists(), "{name} after the first run");
        }

        let mut options = RunOptions::new(Input::File(dir.join("missing.ndjson")), &out, CLOCK);
        options.mode = mode;
        let error = run(&with_accepted, options).expect_err("the input does not exist");
        assert_eq!(error.exit_code(), 1);
        for name in ["accounting.json", "metrics.json"] {
            assert!(
                !out.join(name).exists(),
                "{name} survived a failed {mode:?} run"
            );
        }
        // Still enabled, so truncated like every other output file.
        assert!(read(&out, "accepted.jsonl").is_empty());
    }
}

#[test]
fn turning_off_accepted_output_removes_the_old_file() {
    let dir = temp_dir("stale-accepted");
    let (input, _) = generate_file(&dir, Profile::Clean, 4, 300);
    let out = dir.join("out");
    run_file(
        &config("[output]\nwrite_accepted = true\n"),
        &input,
        &out,
        Mode::Pipelined,
    );
    assert!(out.join("accepted.jsonl").exists());

    let outcome = run_file(&config(""), &input, &out, Mode::Pipelined);
    assert!(outcome.accounting.invariant_holds);
    assert!(!out.join("accepted.jsonl").exists());
    assert!(out.join("accounting.json").exists());
}
