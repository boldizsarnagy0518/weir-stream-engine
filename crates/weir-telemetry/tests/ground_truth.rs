//! Checks against facts the generator injected, independent of the engine's own logic.
// Test code: helpers outside #[test] functions may panic on failure too.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use common::*;
use weir_telemetry::generator::Profile;
use weir_telemetry::pipeline::Mode;
use weir_telemetry::schema::Reason;

#[test]
fn counts_match_the_ground_truth() {
    let dir = temp_dir("ground-truth");
    let cfg = config("");
    for profile in [Profile::Clean, Profile::Disorder, Profile::Faulty] {
        for seed in 1..=4 {
            let (input, truth) = generate_file(&dir, profile, seed, 4_000);
            let out = dir.join(format!("{profile}-{seed}-out"));
            let a = run_file(&cfg, &input, &out, Mode::Pipelined).accounting;
            let case = format!("{profile} seed {seed}");

            assert!(a.invariant_holds, "{case}");
            assert_eq!(a.lines_in, truth.lines, "{case}");
            assert_eq!(a.dropped, 0, "{case}");
            // The truth's assumptions hold for this config: B + H = 65 s covers every
            // duplicate, max_keys > streams, and the clock lies between the data and
            // the injected future timestamps.
            assert!(
                cfg.time.max_out_of_orderness_ms + cfg.dedup.horizon_ms
                    >= truth.duplicate_max_total_delay_ms
            );
            for reason in Reason::ALL {
                assert_eq!(
                    a.invalid_by_reason.0[reason.index()],
                    truth.invalid_by_reason[reason.as_str()],
                    "{case}: {reason}"
                );
            }
            assert_eq!(a.duplicates, truth.duplicates_injected, "{case}");
            assert_eq!(a.accepted, truth.valid_unique, "{case}");
            if profile == Profile::Clean {
                assert_eq!(
                    a.fully_late + a.partially_late,
                    0,
                    "{case}: in-order data is never late"
                );
            }

            // Stuck streams show up as stuck windows; sequence gaps as positive seq_missing.
            let windows = lines(&out, "windows.jsonl");
            let stuck = windows.iter().filter(|w| w["stuck"] == true).count();
            assert!(truth.stuck_streams == 0 || stuck > 0, "{case}");
            let gaps: i64 = windows
                .iter()
                .filter(|w| w["window"] == "1m")
                .map(|w| w["seq_missing"].as_i64().unwrap_or(0).max(0))
                .sum();
            if profile != Profile::Faulty {
                assert_eq!(gaps, 0, "{case}");
            }
        }
    }
}
