/// An incremental, mergeable aggregation.
///
/// - `add` folds one input into the accumulator;
/// - `merge` combines two accumulators, which is what makes key-partitioned
///   parallelism possible later: workers aggregate separately, then merge;
/// - `finish` reads the result.
///
/// `Default` must be the empty accumulator: `finish` of a default value is the
/// result over zero inputs.
pub trait Aggregate: Default {
    /// What one event contributes.
    type Input: ?Sized;
    /// The finished result.
    type Output;

    fn add(&mut self, input: &Self::Input);
    fn merge(&mut self, other: &Self);
    fn finish(&self) -> Self::Output;
}

/// Count, sum, minimum and maximum of `f64` values.
///
/// Floating-point addition is not associative, so `sum` depends on the order of
/// `add` calls. Within one window the engine always adds in arrival order, which is
/// what lets the oracle reproduce sums bit for bit (ADR 0004). `merge` changes the
/// order and is therefore exact only for values whose sums are exactly representable.
///
/// Inputs must be finite; validation guarantees that upstream.
#[derive(Debug, Clone, PartialEq)]
pub struct Summary {
    count: u64,
    sum: f64,
    min: f64,
    max: f64,
}

/// The finished result of a [`Summary`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SummaryStats {
    pub count: u64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    /// `sum / count`.
    pub mean: f64,
}

impl Default for Summary {
    fn default() -> Self {
        // Starting at ±∞ means the first value always initialises min and max.
        Self {
            count: 0,
            sum: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
        }
    }
}

impl Summary {
    /// Number of values added so far.
    pub fn count(&self) -> u64 {
        self.count
    }
}

impl Aggregate for Summary {
    type Input = f64;
    type Output = Option<SummaryStats>;

    fn add(&mut self, value: &f64) {
        let value = *value;
        self.count += 1;
        self.sum += value;
        // Strict comparisons: a later equal value never replaces the current one.
        // That only matters for 0.0 vs -0.0, and the oracle does the same.
        if value < self.min {
            self.min = value;
        }
        if value > self.max {
            self.max = value;
        }
    }

    fn merge(&mut self, other: &Self) {
        self.count += other.count;
        self.sum += other.sum;
        if other.min < self.min {
            self.min = other.min;
        }
        if other.max > self.max {
            self.max = other.max;
        }
    }

    fn finish(&self) -> Option<SummaryStats> {
        if self.count == 0 {
            return None;
        }
        Some(SummaryStats {
            count: self.count,
            sum: self.sum,
            min: self.min,
            max: self.max,
            mean: self.sum / self.count as f64,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn summary_of(values: &[f64]) -> Summary {
        let mut s = Summary::default();
        for v in values {
            s.add(v);
        }
        s
    }

    #[test]
    fn empty_summary_has_no_result() {
        assert_eq!(Summary::default().finish(), None);
    }

    #[test]
    fn single_value() {
        let stats = summary_of(&[4.5]).finish();
        assert_eq!(
            stats,
            Some(SummaryStats {
                count: 1,
                sum: 4.5,
                min: 4.5,
                max: 4.5,
                mean: 4.5
            })
        );
    }

    #[test]
    fn negative_and_mixed_signs() {
        let stats = summary_of(&[-3.0, 7.0, -10.0, 2.0]).finish();
        assert_eq!(
            stats.map(|s| (s.min, s.max, s.sum)),
            Some((-10.0, 7.0, -4.0))
        );
    }

    #[test]
    fn first_zero_sign_wins() {
        // -0.0 < 0.0 is false, so whichever zero came first stays.
        let stats = summary_of(&[-0.0, 0.0]).finish();
        assert!(stats.is_some_and(|s| s.min.is_sign_negative() && s.max.is_sign_negative()));
    }

    #[test]
    fn merge_equals_sequential_for_exact_values() {
        let mut left = summary_of(&[1.0, 5.0]);
        let right = summary_of(&[-2.0, 3.0]);
        left.merge(&right);
        assert_eq!(left, summary_of(&[1.0, 5.0, -2.0, 3.0]));
    }
}
