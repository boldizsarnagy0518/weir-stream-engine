use std::collections::BTreeMap;

use crate::{Aggregate, EventTime, ParamError};

/// A half-open event-time interval `[start, end)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Window {
    pub start: EventTime,
    pub end: EventTime,
}

/// The shape of a window: tumbling (`slide == size`) or sliding (`slide < size`).
///
/// Windows are aligned to the epoch: every window starts at a multiple of `slide`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowSpec {
    size_ms: i64,
    slide_ms: i64,
}

impl WindowSpec {
    /// Non-overlapping windows of `size_ms`.
    pub fn tumbling(size_ms: i64) -> Result<Self, ParamError> {
        Self::sliding(size_ms, size_ms)
    }

    /// Windows of `size_ms` starting every `slide_ms`. `slide_ms` must divide `size_ms`,
    /// so every event belongs to exactly `size_ms / slide_ms` windows.
    pub fn sliding(size_ms: i64, slide_ms: i64) -> Result<Self, ParamError> {
        if size_ms <= 0 {
            return Err(ParamError::new("size_ms", "must be > 0"));
        }
        if slide_ms <= 0 {
            return Err(ParamError::new("slide_ms", "must be > 0"));
        }
        if size_ms % slide_ms != 0 {
            return Err(ParamError::new(
                "slide_ms",
                format!("must divide size_ms ({size_ms}), got {slide_ms}"),
            ));
        }
        Ok(Self { size_ms, slide_ms })
    }

    pub fn size_ms(&self) -> i64 {
        self.size_ms
    }

    pub fn slide_ms(&self) -> i64 {
        self.slide_ms
    }

    /// How many windows each event belongs to.
    pub fn windows_per_event(&self) -> i64 {
        self.size_ms / self.slide_ms
    }

    /// The windows that contain `t`, in ascending order of start.
    pub fn assign(&self, t: EventTime) -> Assignments {
        // The latest window containing t starts at t rounded down to a multiple of the
        // slide. `rem_euclid` rounds towards −∞, so negative times work too.
        let last_start = t.0.saturating_sub(t.0.rem_euclid(self.slide_ms));
        let first_start = last_start.saturating_sub(self.size_ms - self.slide_ms);
        Assignments {
            next_start: first_start,
            remaining: self.windows_per_event(),
            size_ms: self.size_ms,
            slide_ms: self.slide_ms,
        }
    }
}

/// Iterator over the windows of one event; see [`WindowSpec::assign`].
#[derive(Debug, Clone)]
pub struct Assignments {
    next_start: i64,
    remaining: i64,
    size_ms: i64,
    slide_ms: i64,
}

impl Iterator for Assignments {
    type Item = Window;

    fn next(&mut self) -> Option<Window> {
        if self.remaining <= 0 {
            return None;
        }
        let start = self.next_start;
        self.next_start = start.saturating_add(self.slide_ms);
        self.remaining -= 1;
        Some(Window {
            start: EventTime(start),
            end: EventTime(start.saturating_add(self.size_ms)),
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = usize::try_from(self.remaining).unwrap_or(0);
        (n, Some(n))
    }
}

impl ExactSizeIterator for Assignments {}

/// What happened when one event was assigned to its windows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AddOutcome {
    pub on_time: u32,
    pub late: u32,
}

/// Keyed window state for one [`WindowSpec`]: assignment, lateness and firing.
///
/// State is ordered by window end, then key. Firing "every window with
/// `end + L ≤ W`" is then a scan from the front of the map, and the output order is
/// deterministic (ADR 0007).
#[derive(Debug, Clone)]
pub struct KeyedWindows<K, A> {
    spec: WindowSpec,
    allowed_lateness_ms: i64,
    by_end: BTreeMap<EventTime, BTreeMap<K, A>>,
    live: usize,
    peak_live: usize,
}

impl<K: Ord + Clone, A: Aggregate> KeyedWindows<K, A> {
    /// `allowed_lateness_ms` (`L`) must be ≥ 0.
    pub fn new(spec: WindowSpec, allowed_lateness_ms: i64) -> Result<Self, ParamError> {
        if allowed_lateness_ms < 0 {
            return Err(ParamError::new("allowed_lateness_ms", "must be >= 0"));
        }
        Ok(Self {
            spec,
            allowed_lateness_ms,
            by_end: BTreeMap::new(),
            live: 0,
            peak_live: 0,
        })
    }

    pub fn spec(&self) -> WindowSpec {
        self.spec
    }

    /// A window is closed once `W ≥ end + L`: it has fired (or would have), so any
    /// further event for it is late.
    pub fn is_closed(&self, window: Window, watermark: EventTime) -> bool {
        watermark >= window.end.saturating_add(self.allowed_lateness_ms)
    }

    /// Assigns one event at `event_time` with the current `watermark`.
    ///
    /// On-time assignments are accumulated; late windows are appended to `late`, in
    /// ascending order of start, and not accumulated.
    pub fn add(
        &mut self,
        key: &K,
        event_time: EventTime,
        input: &A::Input,
        watermark: EventTime,
        late: &mut Vec<Window>,
    ) -> AddOutcome {
        let mut outcome = AddOutcome::default();
        for window in self.spec.assign(event_time) {
            if self.is_closed(window, watermark) {
                late.push(window);
                outcome.late += 1;
                continue;
            }
            outcome.on_time += 1;
            let per_end = self.by_end.entry(window.end).or_default();
            match per_end.get_mut(key) {
                Some(acc) => acc.add(input),
                None => {
                    // Clone the key only when a new window is opened.
                    let mut acc = A::default();
                    acc.add(input);
                    per_end.insert(key.clone(), acc);
                    self.live += 1;
                    self.peak_live = self.peak_live.max(self.live);
                }
            }
        }
        outcome
    }

    /// Fires every window that is closed at `watermark`, in order of end and then key.
    /// Each fired window is passed to `emit` once and its state is dropped.
    pub fn fire(&mut self, watermark: EventTime, mut emit: impl FnMut(K, Window, A)) {
        while let Some(entry) = self.by_end.first_entry() {
            let end = *entry.key();
            if watermark < end.saturating_add(self.allowed_lateness_ms) {
                break;
            }
            let start = end.saturating_sub(self.spec.size_ms);
            for (key, acc) in entry.remove() {
                self.live -= 1;
                emit(key, Window { start, end }, acc);
            }
        }
    }

    /// Windows currently holding state.
    pub fn live_windows(&self) -> usize {
        self.live
    }

    /// The largest number of windows held at any time.
    pub fn peak_live_windows(&self) -> usize {
        self.peak_live
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Summary;

    fn spec(size: i64, slide: i64) -> WindowSpec {
        match WindowSpec::sliding(size, slide) {
            Ok(s) => s,
            Err(e) => panic!("{e}"),
        }
    }

    fn windows(size: i64, slide: i64, lateness: i64) -> KeyedWindows<&'static str, Summary> {
        match KeyedWindows::new(spec(size, slide), lateness) {
            Ok(w) => w,
            Err(e) => panic!("{e}"),
        }
    }

    fn starts(spec: WindowSpec, t: i64) -> Vec<i64> {
        spec.assign(EventTime(t)).map(|w| w.start.0).collect()
    }

    #[test]
    fn validates_shapes() {
        assert!(WindowSpec::tumbling(0).is_err());
        assert!(WindowSpec::sliding(10, 0).is_err());
        assert!(WindowSpec::sliding(10, 3).is_err());
        assert!(WindowSpec::sliding(10, 5).is_ok());
    }

    #[test]
    fn tumbling_boundaries_are_half_open() {
        let s = spec(60, 60);
        assert_eq!(starts(s, 0), vec![0]);
        assert_eq!(starts(s, 59), vec![0]);
        assert_eq!(starts(s, 60), vec![60]); // the end belongs to the next window
    }

    #[test]
    fn sliding_assigns_size_over_slide_windows() {
        let s = spec(300, 60);
        // Windows [s, s + 300) with s a multiple of 60 and s <= 125 < s + 300.
        assert_eq!(starts(s, 125), vec![-120, -60, 0, 60, 120]);
        assert_eq!(s.assign(EventTime(125)).len(), 5);
    }

    #[test]
    fn negative_times_round_towards_minus_infinity() {
        assert_eq!(starts(spec(60, 60), -1), vec![-60]);
    }

    #[test]
    fn lateness_boundary() {
        let mut w = windows(10, 10, 5);
        let mut late = Vec::new();
        // Window [0, 10) closes at W >= 10 + 5 = 15.
        let on_time = w.add(&"k", EventTime(3), &1.0, EventTime(14), &mut late);
        assert_eq!(
            on_time,
            AddOutcome {
                on_time: 1,
                late: 0
            }
        );
        let too_late = w.add(&"k", EventTime(3), &1.0, EventTime(15), &mut late);
        assert_eq!(
            too_late,
            AddOutcome {
                on_time: 0,
                late: 1
            }
        );
        assert_eq!(
            late,
            vec![Window {
                start: EventTime(0),
                end: EventTime(10)
            }]
        );
    }

    #[test]
    fn fires_in_end_then_key_order_and_drops_state() {
        let mut w = windows(10, 10, 0);
        let mut late = Vec::new();
        w.add(&"b", EventTime(1), &1.0, EventTime::MIN, &mut late);
        w.add(&"a", EventTime(2), &2.0, EventTime::MIN, &mut late);
        w.add(&"a", EventTime(15), &3.0, EventTime::MIN, &mut late);
        assert_eq!(w.live_windows(), 3);

        let mut fired = Vec::new();
        w.fire(EventTime(10), |k, win, acc| {
            fired.push((k, win.start.0, acc.count()))
        });
        assert_eq!(fired, vec![("a", 0, 1), ("b", 0, 1)]);
        assert_eq!(w.live_windows(), 1);

        w.fire(EventTime::MAX, |k, win, _| fired.push((k, win.start.0, 0)));
        assert_eq!(fired.last(), Some(&("a", 10, 0)));
        assert_eq!(w.live_windows(), 0);
        assert_eq!(w.peak_live_windows(), 3);
    }
}
