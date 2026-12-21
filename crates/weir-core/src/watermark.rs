use crate::{EventTime, ParamError};

/// A watermark generator with bounded out-of-orderness.
///
/// A watermark `W` is a claim: *all events with `event_time < W` have arrived.* This
/// generator makes the claim `W = max_event_time_seen − B`, where `B` is the largest
/// disorder we are willing to wait for. It is a heuristic: an event more than `B`
/// behind the newest one breaks the claim and is handled as late downstream.
///
/// Two deliberate choices (see ADR 0003):
/// - `W` is recomputed after every `N` observed events, **never on a timer**. Reading
///   the wall clock would make replays of the same input produce different results.
/// - `W` never decreases.
#[derive(Debug, Clone)]
pub struct BoundedOutOfOrderness {
    max_out_of_orderness_ms: i64,
    every_n: u64,
    since_update: u64,
    max_seen: Option<EventTime>,
    current: EventTime,
}

impl BoundedOutOfOrderness {
    /// `max_out_of_orderness_ms` is `B` (≥ 0); `every_n` is `N` (≥ 1).
    pub fn new(max_out_of_orderness_ms: i64, every_n: u64) -> Result<Self, ParamError> {
        if max_out_of_orderness_ms < 0 {
            return Err(ParamError::new("max_out_of_orderness_ms", "must be >= 0"));
        }
        if every_n == 0 {
            return Err(ParamError::new("watermark_every_n_records", "must be >= 1"));
        }
        Ok(Self {
            max_out_of_orderness_ms,
            every_n,
            since_update: 0,
            max_seen: None,
            current: EventTime::MIN,
        })
    }

    /// The current watermark. [`EventTime::MIN`] until the first advance.
    pub fn current(&self) -> EventTime {
        self.current
    }

    /// Observes one event time. Returns the new watermark if this observation advanced it.
    pub fn observe(&mut self, event_time: EventTime) -> Option<EventTime> {
        self.max_seen = Some(match self.max_seen {
            Some(seen) => seen.max(event_time),
            None => event_time,
        });
        self.since_update += 1;
        if self.since_update < self.every_n {
            return None;
        }
        self.since_update = 0;
        let candidate = self
            .max_seen
            .map(|seen| seen.saturating_sub(self.max_out_of_orderness_ms))?;
        if candidate > self.current {
            self.current = candidate;
            Some(candidate)
        } else {
            None
        }
    }

    /// Ends the stream: the watermark becomes +∞, which closes every window.
    pub fn end_of_stream(&mut self) -> EventTime {
        self.current = EventTime::MAX;
        self.current
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn generator(b: i64, n: u64) -> BoundedOutOfOrderness {
        match BoundedOutOfOrderness::new(b, n) {
            Ok(g) => g,
            Err(e) => panic!("{e}"),
        }
    }

    #[test]
    fn rejects_invalid_parameters() {
        assert!(BoundedOutOfOrderness::new(-1, 1).is_err());
        assert!(BoundedOutOfOrderness::new(0, 0).is_err());
    }

    #[test]
    fn advances_only_every_n_observations() {
        let mut g = generator(5, 3);
        assert_eq!(g.observe(EventTime(100)), None);
        assert_eq!(g.observe(EventTime(110)), None);
        assert_eq!(g.observe(EventTime(105)), Some(EventTime(105))); // max 110 − 5
        assert_eq!(g.current(), EventTime(105));
    }

    #[test]
    fn never_moves_backwards() {
        let mut g = generator(0, 1);
        assert_eq!(g.observe(EventTime(50)), Some(EventTime(50)));
        assert_eq!(g.observe(EventTime(10)), None); // max_seen is still 50
        assert_eq!(g.current(), EventTime(50));
    }

    #[test]
    fn end_of_stream_is_plus_infinity() {
        let mut g = generator(5, 1);
        g.observe(EventTime(1));
        assert_eq!(g.end_of_stream(), EventTime::MAX);
    }
}
