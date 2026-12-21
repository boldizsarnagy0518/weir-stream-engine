//! Stage T2: decode, validate, key budget, deduplicate, assign watermarks.
//!
//! Deduplication and watermark generation share this stage on purpose (ADR 0002):
//! dedup eviction is driven by the watermark, and keeping both in one thread means the
//! eviction that follows reading *n* happens before reading *n + 1* is checked, which
//! is exactly the order `docs/SEMANTICS.md` §4–§5 prescribes. No locks are needed.

use std::collections::HashMap;
use std::time::Instant;

use serde::Serialize;
use weir_core::{BoundedOutOfOrderness, DedupOutcome, Deduplicator, EventTime, ParamError};
use weir_runtime::{Position, RawLine};

use crate::config::Config;
use crate::schema::{self, Reading, Reason, StreamKey};

/// What T2 sends downstream for each input line: exactly one of these.
#[derive(Debug, Clone, PartialEq)]
pub enum IngestItem {
    Accepted(Accepted),
    DeadLetter {
        position: Position,
        reason: Reason,
        raw: String,
    },
    Duplicate {
        position: Position,
        reading: Reading,
    },
}

/// A reading that passed validation and deduplication.
#[derive(Debug, Clone, PartialEq)]
pub struct Accepted {
    pub position: Position,
    pub reading: Reading,
    pub created: Instant,
}

/// Counters kept by T2, reported at the end of the run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct IngestCounts {
    pub lines: u64,
    pub invalid_by_reason: [u64; 12],
    pub duplicates: u64,
    pub accepted: u64,
    pub watermark_advances: u64,
    pub dedup_evicted: u64,
}

impl IngestCounts {
    pub fn invalid(&self) -> u64 {
        self.invalid_by_reason.iter().sum()
    }
}

/// The T2 operator. Deterministic: the same lines in the same order give the same
/// items and watermarks.
#[derive(Debug)]
pub struct Ingest {
    max_future_skew_ms: i64,
    max_keys: usize,
    /// Admitted streams: device id → bit set of admitted sensors.
    admitted: HashMap<String, u8>,
    admitted_count: usize,
    dedup: Deduplicator<(StreamKey, u64)>,
    watermark: BoundedOutOfOrderness,
    counts: IngestCounts,
}

/// The maximum size of the `raw` excerpt in a dead letter.
const RAW_EXCERPT_BYTES: usize = 256;

impl Ingest {
    pub fn new(config: &Config) -> Result<Self, ParamError> {
        Ok(Self {
            max_future_skew_ms: config.time.max_future_skew_ms,
            max_keys: config.limits.max_keys,
            admitted: HashMap::new(),
            admitted_count: 0,
            dedup: Deduplicator::new(config.dedup.horizon_ms)?,
            watermark: BoundedOutOfOrderness::new(
                config.time.max_out_of_orderness_ms,
                config.time.watermark_every_n_records,
            )?,
            counts: IngestCounts::default(),
        })
    }

    /// Processes one line. Returns its item and, if the watermark advanced because of
    /// it, the new watermark. The caller must deliver the item *before* the watermark.
    pub fn process(&mut self, line: RawLine) -> (IngestItem, Option<EventTime>) {
        self.counts.lines += 1;
        let reading = match self.validate(&line) {
            Ok(reading) => reading,
            Err(reason) => {
                self.counts.invalid_by_reason[reason.index()] += 1;
                let excerpt = &line.bytes[..line.bytes.len().min(RAW_EXCERPT_BYTES)];
                let item = IngestItem::DeadLetter {
                    position: line.position,
                    reason,
                    raw: String::from_utf8_lossy(excerpt).into_owned(),
                };
                return (item, None);
            }
        };

        let dedup_key = (reading.key.clone(), reading.seq);
        if self.dedup.check_and_insert(dedup_key, reading.event_time) == DedupOutcome::Duplicate {
            self.counts.duplicates += 1;
            let item = IngestItem::Duplicate {
                position: line.position,
                reading,
            };
            return (item, None);
        }

        self.counts.accepted += 1;
        let advanced = self.watermark.observe(reading.event_time);
        if let Some(watermark) = advanced {
            self.counts.watermark_advances += 1;
            self.counts.dedup_evicted += self.dedup.evict(watermark) as u64;
        }
        let item = IngestItem::Accepted(Accepted {
            position: line.position,
            reading,
            created: line.created,
        });
        (item, advanced)
    }

    /// The input has ended: the watermark becomes +∞.
    pub fn end_of_stream(&mut self) -> EventTime {
        self.watermark.end_of_stream()
    }

    pub fn counts(&self) -> &IngestCounts {
        &self.counts
    }

    pub fn keys_admitted(&self) -> usize {
        self.admitted_count
    }

    pub fn dedup_peak_entries(&self) -> usize {
        self.dedup.peak_len()
    }

    /// Rules 1–12 of §3.
    fn validate(&mut self, line: &RawLine) -> Result<Reading, Reason> {
        let reading = schema::decode(&line.bytes, line.too_long)?;
        // Rule 11. Saturating: a huge skew must not wrap around.
        let latest_allowed = line.ingest_ms.saturating_add(self.max_future_skew_ms);
        if reading.event_time.millis() > latest_allowed {
            return Err(Reason::FutureTimestamp);
        }
        // Rule 12. Only a record that passed every other rule can admit a key.
        self.admit(&reading.key)?;
        Ok(reading)
    }

    fn admit(&mut self, key: &StreamKey) -> Result<(), Reason> {
        let bit = 1u8 << key.sensor.index();
        if let Some(sensors) = self.admitted.get_mut(&key.device_id) {
            if *sensors & bit != 0 {
                return Ok(());
            }
            if self.admitted_count >= self.max_keys {
                return Err(Reason::KeyBudget);
            }
            *sensors |= bit;
        } else {
            if self.admitted_count >= self.max_keys {
                return Err(Reason::KeyBudget);
            }
            self.admitted.insert(key.device_id.clone(), bit);
        }
        self.admitted_count += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weir_runtime::Clock;

    fn config(text: &str) -> Config {
        Config::parse(text).expect("valid test config")
    }

    fn line(n: u64, text: &str) -> RawLine {
        RawLine {
            position: Position::File { line: n, offset: 0 },
            ingest_ms: Clock::Fixed(10_000).now_ms(),
            created: Instant::now(),
            bytes: text.as_bytes().to_vec(),
            too_long: false,
        }
    }

    fn reading(device: &str, seq: u64, ts: i64) -> String {
        format!(
            r#"{{"schema_version":1,"device_id":"{device}","sensor":"flow","ts_ms":{ts},"seq":{seq},"value":1,"gateway_id":"g"}}"#
        )
    }

    fn reason_of(item: &IngestItem) -> Option<Reason> {
        match item {
            IngestItem::DeadLetter { reason, .. } => Some(*reason),
            _ => None,
        }
    }

    #[test]
    fn future_timestamps_respect_the_skew() {
        let mut ingest = Ingest::new(&config("[time]\nmax_future_skew_ms = 100")).expect("ok");
        let (ok, _) = ingest.process(line(1, &reading("a", 1, 10_100)));
        assert!(matches!(ok, IngestItem::Accepted(_)));
        let (late, _) = ingest.process(line(2, &reading("a", 2, 10_101)));
        assert_eq!(reason_of(&late), Some(Reason::FutureTimestamp));
    }

    #[test]
    fn key_budget_admits_only_the_first_keys() {
        let mut ingest = Ingest::new(&config("[limits]\nmax_keys = 1")).expect("ok");
        let (a, _) = ingest.process(line(1, &reading("a", 1, 1)));
        let (b, _) = ingest.process(line(2, &reading("b", 1, 1)));
        let (a2, _) = ingest.process(line(3, &reading("a", 2, 1)));
        assert!(matches!(a, IngestItem::Accepted(_)));
        assert_eq!(reason_of(&b), Some(Reason::KeyBudget));
        assert!(matches!(a2, IngestItem::Accepted(_)));
        assert_eq!(ingest.keys_admitted(), 1);
    }

    #[test]
    fn duplicates_do_not_move_the_watermark() {
        let cfg = config("[time]\nwatermark_every_n_records = 1\nmax_out_of_orderness_ms = 0");
        let mut ingest = Ingest::new(&cfg).expect("ok");
        let (_, w1) = ingest.process(line(1, &reading("a", 1, 100)));
        assert_eq!(w1, Some(EventTime(100)));
        let (dup, w2) = ingest.process(line(2, &reading("a", 1, 500)));
        assert!(matches!(dup, IngestItem::Duplicate { .. }));
        assert_eq!(w2, None);
        assert_eq!(ingest.counts().duplicates, 1);
    }

    #[test]
    fn evicted_keys_are_accepted_again() {
        let cfg = config(
            "[time]\nwatermark_every_n_records = 1\nmax_out_of_orderness_ms = 0\n[dedup]\nhorizon_ms = 10",
        );
        let mut ingest = Ingest::new(&cfg).expect("ok");
        ingest.process(line(1, &reading("a", 1, 100)));
        // Watermark 111: entries with event_time < 111 - 10 = 101 are evicted.
        ingest.process(line(2, &reading("a", 2, 111)));
        let (again, _) = ingest.process(line(3, &reading("a", 1, 100)));
        assert!(matches!(again, IngestItem::Accepted(_)));
    }
}
