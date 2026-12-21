use std::fmt;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

/// Where ingest times come from.
///
/// Ingest time is processing time, so it is the one input that is not part of the data.
/// A fixed clock makes runs reproducible; the wall clock is what a live system uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Clock {
    /// Unix time in milliseconds when the source reads a record. Not deterministic.
    Wall,
    /// The same value for every record. Deterministic.
    Fixed(i64),
}

impl Clock {
    /// The current ingest time in milliseconds since the Unix epoch.
    pub fn now_ms(&self) -> i64 {
        match self {
            Clock::Fixed(ms) => *ms,
            Clock::Wall => SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
                // A system clock before 1970 is a broken host; treat it as the epoch.
                .unwrap_or(0),
        }
    }

    /// Whether this clock gives the same value on every run.
    pub fn is_deterministic(&self) -> bool {
        matches!(self, Clock::Fixed(_))
    }
}

impl fmt::Display for Clock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Clock::Wall => f.write_str("wall"),
            Clock::Fixed(ms) => write!(f, "fixed:{ms}"),
        }
    }
}

/// The text was neither `wall` nor `fixed:<milliseconds>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClockParseError(String);

impl fmt::Display for ClockParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "invalid clock `{}`: expected `wall` or `fixed:<milliseconds since epoch>`",
            self.0
        )
    }
}

impl std::error::Error for ClockParseError {}

impl FromStr for Clock {
    type Err = ClockParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s == "wall" {
            return Ok(Clock::Wall);
        }
        s.strip_prefix("fixed:")
            .and_then(|ms| ms.parse::<i64>().ok())
            .map(Clock::Fixed)
            .ok_or_else(|| ClockParseError(s.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_both_forms() {
        assert_eq!("wall".parse(), Ok(Clock::Wall));
        assert_eq!(
            "fixed:1767225600000".parse(),
            Ok(Clock::Fixed(1_767_225_600_000))
        );
        assert!("fixed:".parse::<Clock>().is_err());
        assert!("now".parse::<Clock>().is_err());
    }

    #[test]
    fn fixed_clock_is_constant() {
        let clock = Clock::Fixed(42);
        assert_eq!(clock.now_ms(), 42);
        assert!(clock.is_deterministic());
        assert!(!Clock::Wall.is_deterministic());
    }
}
