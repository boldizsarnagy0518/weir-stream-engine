//! Property tests for the core building blocks.
//!
//! Each property is checked on many generated inputs; proptest shrinks any failure to
//! a minimal example. Case counts are kept moderate so the suite stays fast in CI.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use proptest::prelude::*;
use weir_core::{
    Aggregate, BoundedOutOfOrderness, DedupOutcome, Deduplicator, EventTime, KeyedWindows, Summary,
    WindowSpec,
};

/// A sliding spec: slide in 1..=50, size = slide × 1..=8.
fn spec_strategy() -> impl Strategy<Value = WindowSpec> {
    (1i64..=50, 1i64..=8).prop_map(|(slide, k)| match WindowSpec::sliding(slide * k, slide) {
        Ok(spec) => spec,
        Err(e) => panic!("strategy produced an invalid spec: {e}"),
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// Every event lands in exactly size/slide consecutive, aligned windows that contain it.
    #[test]
    fn window_assignment_covers_the_event(spec in spec_strategy(), t in -10_000i64..10_000) {
        let windows: Vec<_> = spec.assign(EventTime(t)).collect();
        prop_assert_eq!(windows.len() as i64, spec.windows_per_event());
        for (i, w) in windows.iter().enumerate() {
            prop_assert!(w.start.0 <= t && t < w.end.0, "{t} not in {w:?}");
            prop_assert_eq!(w.end.0 - w.start.0, spec.size_ms());
            prop_assert_eq!(w.start.0.rem_euclid(spec.slide_ms()), 0);
            if i > 0 {
                prop_assert_eq!(w.start.0 - windows[i - 1].start.0, spec.slide_ms());
            }
        }
    }

    /// Aggregating a concatenation equals merging the two aggregates. Small integers keep
    /// every float sum exact, so equality is exact.
    #[test]
    fn summary_merge_is_consistent(
        left in prop::collection::vec(-1000i32..1000, 0..50),
        right in prop::collection::vec(-1000i32..1000, 0..50),
    ) {
        let fold = |values: &[i32]| {
            let mut s = Summary::default();
            for v in values {
                s.add(&f64::from(*v));
            }
            s
        };
        let mut merged = fold(&left);
        merged.merge(&fold(&right));
        let all: Vec<i32> = left.iter().chain(&right).copied().collect();
        prop_assert_eq!(merged.finish(), fold(&all).finish());
    }

    /// The watermark never decreases, and every reported advance is strictly larger.
    #[test]
    fn watermark_is_monotonic(
        times in prop::collection::vec(0i64..100_000, 1..300),
        bound in 0i64..5_000,
        every_n in 1u64..20,
    ) {
        let mut wm = match BoundedOutOfOrderness::new(bound, every_n) {
            Ok(wm) => wm,
            Err(e) => panic!("{e}"),
        };
        let mut previous = wm.current();
        for t in times {
            let reported = wm.observe(EventTime(t));
            prop_assert!(wm.current() >= previous);
            if let Some(advanced) = reported {
                prop_assert!(advanced > previous);
                prop_assert_eq!(advanced, wm.current());
            }
            previous = wm.current();
        }
    }

    /// The deduplicator agrees with a naive model: a list of remembered (key, time)
    /// pairs that is filtered on every eviction.
    #[test]
    fn dedup_matches_naive_model(
        ops in prop::collection::vec((0u8..20, 0i64..1_000, any::<bool>()), 1..200),
        horizon in 0i64..300,
    ) {
        let mut dedup = match Deduplicator::new(horizon) {
            Ok(d) => d,
            Err(e) => panic!("{e}"),
        };
        let mut model: BTreeMap<u8, i64> = BTreeMap::new();
        let mut watermark = i64::MIN;
        for (key, t, is_evict) in ops {
            if is_evict {
                // Watermarks only move forward; use t as a candidate.
                watermark = watermark.max(t);
                dedup.evict(EventTime(watermark));
                let cutoff = watermark.saturating_sub(horizon);
                model.retain(|_, time| *time >= cutoff);
            } else {
                let expected = match model.entry(key) {
                    Entry::Occupied(_) => DedupOutcome::Duplicate,
                    Entry::Vacant(slot) => {
                        slot.insert(t);
                        DedupOutcome::New
                    }
                };
                prop_assert_eq!(dedup.check_and_insert(key, EventTime(t)), expected);
            }
            prop_assert_eq!(dedup.len(), model.len());
        }
    }

    /// Conservation: with no lateness possible, each event is counted once per window it
    /// belongs to, and nothing is left behind after the final watermark.
    #[test]
    fn windows_conserve_events(
        spec in spec_strategy(),
        events in prop::collection::vec((0u8..5, 0i64..5_000), 0..200),
    ) {
        let mut windows: KeyedWindows<u8, Summary> = match KeyedWindows::new(spec, 0) {
            Ok(w) => w,
            Err(e) => panic!("{e}"),
        };
        let mut late = Vec::new();
        for (key, t) in &events {
            windows.add(key, EventTime(*t), &1.0, EventTime::MIN, &mut late);
        }
        prop_assert!(late.is_empty());
        let mut total = 0u64;
        windows.fire(EventTime::MAX, |_, _, acc| total += acc.count());
        prop_assert_eq!(total, events.len() as u64 * spec.windows_per_event() as u64);
        prop_assert_eq!(windows.live_windows(), 0);
    }
}
