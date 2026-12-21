//! The runtime must not change results: sequential vs pipelined, batch sizes, channel
//! capacities and repeated runs all produce byte-identical files.
// Test code: helpers outside #[test] functions may panic on failure too.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use common::*;
use weir_telemetry::generator::Profile;
use weir_telemetry::pipeline::Mode;

#[test]
fn pipelined_matches_sequential_for_any_batch_and_capacity() {
    let dir = temp_dir("equivalence");
    let (input, _) = generate_file(&dir, Profile::Faulty, 21, 6_000);
    let reference = dir.join("sequential");
    let outcome = run_file(&config(""), &input, &reference, Mode::Sequential);
    assert!(outcome.accounting.invariant_holds);
    assert!(outcome.accounting.windows_emitted > 0 && outcome.accounting.partially_late > 0);

    for (batch, capacity, every_n) in [(1, 1, 1), (3, 2, 100), (512, 16, 100), (4096, 1, 7)] {
        let cfg = config(&format!(
            "[pipeline]\nbatch_max_records = {batch}\nchannel_capacity = {capacity}\n\
             [time]\nwatermark_every_n_records = {every_n}\nmax_out_of_orderness_ms = 5000\n"
        ));
        let sequential = dir.join(format!("seq-{batch}-{capacity}-{every_n}"));
        let pipelined = dir.join(format!("pipe-{batch}-{capacity}-{every_n}"));
        run_file(&cfg, &input, &sequential, Mode::Sequential);
        let outcome = run_file(&cfg, &input, &pipelined, Mode::Pipelined);
        assert!(outcome.accounting.invariant_holds);
        assert_same_outputs(&sequential, &pipelined);
        if every_n == 100 {
            // Batching and capacity are performance settings: same results as the default.
            assert_same_outputs(&reference, &pipelined);
        }
    }
}

#[test]
fn repeated_runs_are_byte_identical() {
    let dir = temp_dir("determinism");
    let (input, _) = generate_file(&dir, Profile::Disorder, 5, 5_000);
    let cfg = config("");
    run_file(&cfg, &input, &dir.join("a"), Mode::Pipelined);
    run_file(&cfg, &input, &dir.join("b"), Mode::Pipelined);
    assert_same_outputs(&dir.join("a"), &dir.join("b"));
}
