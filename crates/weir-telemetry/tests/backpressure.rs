//! Backpressure policies and cancellation, with a deliberately slow sink.
// Test code: helpers outside #[test] functions may panic on failure too.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::time::Duration;

use common::*;
use weir_telemetry::generator::Profile;
use weir_telemetry::pipeline::{Input, Mode, RunOptions, run};

const SLOW: &str = "[pipeline]\nbatch_max_records = 1\nchannel_capacity = 1\n";

fn slow_run(
    overrides: &str,
    input: &std::path::Path,
    out: &std::path::Path,
) -> weir_telemetry::pipeline::RunOutcome {
    let mut options = RunOptions::new(Input::File(input.to_path_buf()), out, CLOCK);
    options.sink_delay_per_batch = Duration::from_millis(1);
    run(&config(overrides), options).expect("run succeeds")
}

#[test]
fn drop_newest_loses_records_but_accounts_for_every_one() {
    let dir = temp_dir("drop-newest");
    let (input, truth) = generate_file(&dir, Profile::Clean, 3, 2_000);
    let outcome = slow_run(
        &format!("{SLOW}source_backpressure = \"drop_newest\"\n"),
        &input,
        &dir.join("out"),
    );
    let a = &outcome.accounting;
    assert!(a.dropped > 0, "a 1 ms-per-record sink must cause drops");
    assert!(a.invariant_holds);
    assert_eq!(a.lines_in, truth.lines);
    assert_eq!(
        a.lines_in,
        a.dropped + a.invalid + a.duplicates + a.accepted
    );
    assert_eq!(outcome.metrics.edges[0].records_dropped, a.dropped);
}

#[test]
fn block_waits_instead_of_dropping() {
    let dir = temp_dir("block");
    let (input, _) = generate_file(&dir, Profile::Disorder, 4, 1_000);
    let outcome = slow_run(SLOW, &input, &dir.join("slow"));
    assert_eq!(outcome.accounting.dropped, 0);
    let source_edge = &outcome.metrics.edges[0];
    assert!(source_edge.full_events > 0 && source_edge.blocked_ms > 0.0);
    // Waiting changed nothing: same files as an unhurried sequential run.
    run_file(
        &config(SLOW),
        &input,
        &dir.join("reference"),
        Mode::Sequential,
    );
    assert_same_outputs(&dir.join("slow"), &dir.join("reference"));
}

#[test]
fn cancellation_ends_the_stream_cleanly() {
    let dir = temp_dir("cancel");
    let (input, truth) = generate_file(&dir, Profile::Clean, 5, 20_000);
    let mut options = RunOptions::new(Input::File(input), dir.join("out"), CLOCK);
    options.sink_delay_per_batch = Duration::from_millis(1);
    let cancel = options.cancel.clone();
    let canceller = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        cancel.cancel();
    });
    let outcome = run(&config(SLOW), options).expect("a cancelled run still completes");
    canceller.join().expect("canceller thread");
    let a = &outcome.accounting;
    assert!(
        a.lines_in < truth.lines,
        "cancellation stopped the source early"
    );
    assert!(
        a.invariant_holds,
        "everything read before the stop was processed"
    );
    assert_eq!(a.accepted, a.lines_in);
}
