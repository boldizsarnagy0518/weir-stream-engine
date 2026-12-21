use std::collections::{BTreeMap, BTreeSet};

use crate::{EventTime, ParamError};

/// Whether a key was seen before.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedupOutcome {
    /// First time within the horizon: the event is accepted and remembered.
    New,
    /// The key is still remembered: the event is a duplicate.
    Duplicate,
}

/// Exact duplicate detection within a watermark horizon.
///
/// Remembers each accepted key together with its event time, and forgets keys whose
/// event time falls more than `horizon_ms` behind the watermark. Memory is therefore
/// bounded by the number of events inside the horizon, at the price of letting very
/// late duplicates through. That trade-off is deliberate: a probabilistic filter would
/// bound memory too, but would drop unique events (see ADR 0006).
#[derive(Debug, Clone)]
pub struct Deduplicator<K> {
    horizon_ms: i64,
    /// Key → event time of the first accepted copy.
    seen: BTreeMap<K, EventTime>,
    /// The same entries, ordered by event time, so eviction is a scan from the front.
    expiry: BTreeSet<(EventTime, K)>,
    peak_len: usize,
}

impl<K: Ord + Clone> Deduplicator<K> {
    /// `horizon_ms` must be ≥ 0.
    pub fn new(horizon_ms: i64) -> Result<Self, ParamError> {
        if horizon_ms < 0 {
            return Err(ParamError::new("dedup.horizon_ms", "must be >= 0"));
        }
        Ok(Self {
            horizon_ms,
            seen: BTreeMap::new(),
            expiry: BTreeSet::new(),
            peak_len: 0,
        })
    }

    /// Checks `key`; if it is new, remembers it with `event_time`.
    pub fn check_and_insert(&mut self, key: K, event_time: EventTime) -> DedupOutcome {
        if self.seen.contains_key(&key) {
            return DedupOutcome::Duplicate;
        }
        self.expiry.insert((event_time, key.clone()));
        self.seen.insert(key, event_time);
        self.peak_len = self.peak_len.max(self.seen.len());
        DedupOutcome::New
    }

    /// Forgets every key with `event_time < watermark − horizon_ms`. Returns how many.
    pub fn evict(&mut self, watermark: EventTime) -> usize {
        let cutoff = watermark.saturating_sub(self.horizon_ms);
        let mut evicted = 0;
        while let Some((oldest, _)) = self.expiry.first() {
            if *oldest >= cutoff {
                break;
            }
            if let Some((_, key)) = self.expiry.pop_first() {
                self.seen.remove(&key);
                evicted += 1;
            }
        }
        evicted
    }

    /// Number of keys currently remembered.
    pub fn len(&self) -> usize {
        self.seen.len()
    }

    /// Whether no key is remembered.
    pub fn is_empty(&self) -> bool {
        self.seen.is_empty()
    }

    /// The largest number of keys remembered at any time.
    pub fn peak_len(&self) -> usize {
        self.peak_len
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dedup(horizon: i64) -> Deduplicator<u32> {
        match Deduplicator::new(horizon) {
            Ok(d) => d,
            Err(e) => panic!("{e}"),
        }
    }

    #[test]
    fn second_copy_is_a_duplicate() {
        let mut d = dedup(100);
        assert_eq!(d.check_and_insert(1, EventTime(10)), DedupOutcome::New);
        assert_eq!(
            d.check_and_insert(1, EventTime(99)),
            DedupOutcome::Duplicate
        );
        assert_eq!(d.len(), 1);
    }

    #[test]
    fn eviction_boundary_is_strict() {
        let mut d = dedup(100);
        d.check_and_insert(1, EventTime(900));
        d.check_and_insert(2, EventTime(899));
        // cutoff = 1000 − 100 = 900: 899 is evicted, 900 is kept.
        assert_eq!(d.evict(EventTime(1000)), 1);
        assert_eq!(
            d.check_and_insert(1, EventTime(900)),
            DedupOutcome::Duplicate
        );
        assert_eq!(d.check_and_insert(2, EventTime(899)), DedupOutcome::New);
    }

    #[test]
    fn minus_infinity_watermark_evicts_nothing() {
        let mut d = dedup(0);
        d.check_and_insert(1, EventTime(0));
        assert_eq!(d.evict(EventTime::MIN), 0);
    }

    #[test]
    fn rejects_negative_horizon() {
        assert!(Deduplicator::<u32>::new(-1).is_err());
    }
}
