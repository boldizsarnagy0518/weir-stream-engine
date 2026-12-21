use std::fmt;

/// A point in event time: milliseconds since the Unix epoch (UTC).
///
/// Event times come from the data, never from a clock: that is what makes processing
/// deterministic. Durations are plain `i64` milliseconds; their names end in `_ms`.
///
/// Arithmetic saturates at the `i64` bounds instead of overflowing, so the sentinels
/// [`EventTime::MIN`] (−∞) and [`EventTime::MAX`] (+∞) behave sensibly in comparisons.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventTime(pub i64);

impl EventTime {
    /// Smaller than every real event time. The watermark before any data has arrived (−∞).
    pub const MIN: EventTime = EventTime(i64::MIN);

    /// Larger than every real event time. The watermark at the end of the input (+∞).
    pub const MAX: EventTime = EventTime(i64::MAX);

    /// The raw number of milliseconds.
    pub const fn millis(self) -> i64 {
        self.0
    }

    /// `self + ms`, saturating at the bounds.
    pub const fn saturating_add(self, ms: i64) -> EventTime {
        EventTime(self.0.saturating_add(ms))
    }

    /// `self − ms`, saturating at the bounds.
    pub const fn saturating_sub(self, ms: i64) -> EventTime {
        EventTime(self.0.saturating_sub(ms))
    }
}

impl fmt::Display for EventTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            EventTime::MIN => f.write_str("-inf"),
            EventTime::MAX => f.write_str("+inf"),
            EventTime(ms) => write!(f, "{ms}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arithmetic_saturates_at_the_sentinels() {
        assert_eq!(EventTime::MIN.saturating_sub(1), EventTime::MIN);
        assert_eq!(EventTime::MAX.saturating_add(1), EventTime::MAX);
        assert_eq!(EventTime(10).saturating_sub(3), EventTime(7));
    }

    #[test]
    fn sentinels_order_around_real_times() {
        assert!(EventTime::MIN < EventTime(0));
        assert!(EventTime(0) < EventTime::MAX);
        assert_eq!(EventTime::MIN.to_string(), "-inf");
    }
}
