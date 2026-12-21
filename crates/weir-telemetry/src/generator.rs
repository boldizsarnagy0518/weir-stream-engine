//! Synthetic sensor data with a ground-truth sidecar.
//!
//! Every stream `(device, sensor)` samples once per `period_ms`, with jitter. Each
//! reading gets an *arrival delay* from the profile; lines are written in arrival
//! order, which is how disorder and late data arise. A min-heap ordered by arrival time
//! holds only the readings that may still be overtaken, so memory stays bounded by the
//! largest delay, not by the length of the run.
//!
//! The ground truth records what was injected — invalid lines per reason, duplicates,
//! sequence gaps — so tests can check the engine against facts that do not depend on
//! the engine's own semantics. Lateness is *not* predicted here: whether a delayed
//! reading is late depends on the watermark, which is what the oracle is for.
//!
//! The generator uses only integer arithmetic and exactly rounded `f64` operations
//! (`+ - * /`, `round`), so a seed produces the same bytes on every platform.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::fmt;
use std::io::{self, Write};
use std::str::FromStr;

use serde::Serialize;

use crate::prng::SplitMix64;
use crate::schema::{Reason, Sensor};

/// 2026-01-01T00:00:00Z.
pub const DEFAULT_START_MS: i64 = 1_767_225_600_000;

/// Event time used for injected `future_timestamp` lines (2096-10-02). Below the
/// `timestamp_out_of_range` limit, and in the future for any realistic clock.
pub const FUTURE_EVENT_TIME_MS: i64 = 4_000_000_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Profile {
    /// In order, no faults.
    Clean,
    /// Bounded disorder plus a heavy tail of very delayed readings.
    Disorder,
    /// Disorder plus invalid lines, duplicates and sequence gaps.
    Faulty,
}

impl FromStr for Profile {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "clean" => Ok(Profile::Clean),
            "disorder" => Ok(Profile::Disorder),
            "faulty" => Ok(Profile::Faulty),
            other => Err(format!(
                "unknown profile `{other}`: expected clean, disorder or faulty"
            )),
        }
    }
}

impl fmt::Display for Profile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Profile::Clean => "clean",
            Profile::Disorder => "disorder",
            Profile::Faulty => "faulty",
        })
    }
}

#[derive(Debug, Clone)]
pub struct GenOptions {
    pub profile: Profile,
    pub seed: u64,
    /// Unique valid readings to generate (duplicates and invalid lines come on top).
    pub events: u64,
    pub devices: u32,
    pub start_ms: i64,
    /// Sampling period of every stream.
    pub period_ms: i64,
    /// Used to build `line_too_long` lines; must match `pipeline.max_line_bytes`.
    pub max_line_bytes: usize,
}

impl Default for GenOptions {
    fn default() -> Self {
        Self {
            profile: Profile::Clean,
            seed: 1,
            events: 100_000,
            devices: 100,
            start_ms: DEFAULT_START_MS,
            period_ms: 1_000,
            max_line_bytes: 4096,
        }
    }
}

/// Probabilities used by the profiles. Fixed, so a seed fully determines the output.
const HEAVY_TAIL_P: f64 = 0.02;
const DUPLICATE_P: f64 = 0.01;
const INVALID_P: f64 = 0.005;
const GAP_P: f64 = 0.002;
const NORMAL_DELAY_MS: u64 = 2_000;
const HEAVY_DELAY_MIN_MS: i64 = 5_000;
const HEAVY_DELAY_SPAN_MS: u64 = 55_000;
const DUPLICATE_DELAY_MS: u64 = 2_000;

/// What the generator produced, for checking the engine against.
#[derive(Debug, Clone, Serialize)]
pub struct GroundTruth {
    pub generator: &'static str,
    pub profile: Profile,
    pub seed: u64,
    pub devices: u32,
    pub streams: u64,
    pub start_ms: i64,
    pub period_ms: i64,
    pub max_line_bytes: usize,
    /// Every line written.
    pub lines: u64,
    /// Distinct valid readings (originals of duplicates counted once).
    pub valid_unique: u64,
    /// Invalid lines per reason; all twelve reasons are present.
    pub invalid_by_reason: BTreeMap<&'static str, u64>,
    pub invalid: u64,
    /// Exact copies of valid readings, written after their original.
    pub duplicates_injected: u64,
    /// Largest (arrival delay of the original + extra delay of the copy). Every
    /// injected duplicate is detected if `B + H` is at least this value.
    pub duplicate_max_total_delay_ms: i64,
    /// Skipped sequence numbers.
    pub seq_gaps_injected: u64,
    /// Streams whose value never changes.
    pub stuck_streams: u64,
    pub min_event_time_ms: Option<i64>,
    pub max_event_time_ms: Option<i64>,
    pub max_arrival_delay_ms: i64,
    pub readings_delayed_over_5s: u64,
    /// Conditions under which the counts above are what the engine must report.
    pub assumptions: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct ArrivalKey {
    arrival_ms: i64,
    order: u64,
}

struct Pending {
    key: ArrivalKey,
    line: Vec<u8>,
}

impl PartialEq for Pending {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}
impl Eq for Pending {}
impl PartialOrd for Pending {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Pending {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key.cmp(&other.key)
    }
}

/// The fields of one line, as JSON fragments, so faults can replace any of them.
struct Fields<'a> {
    version: u8,
    device_id: &'a str,
    sensor: &'a str,
    time_ms: i64,
    seq: String,
    value: String,
    unit: Option<&'a str>,
    quality: Option<&'a str>,
    gateway_id: &'a str,
    extra: Option<String>,
}

impl Fields<'_> {
    fn render(&self, out: &mut Vec<u8>) {
        let time_field = if self.version == 2 {
            "event_time_ms"
        } else {
            "ts_ms"
        };
        // `write!` into a Vec cannot fail.
        let _ = write!(
            out,
            r#"{{"schema_version":{},"device_id":"{}","sensor":"{}","{}":{},"seq":{},"value":{}"#,
            self.version,
            self.device_id,
            self.sensor,
            time_field,
            self.time_ms,
            self.seq,
            self.value
        );
        if let Some(unit) = self.unit {
            let _ = write!(out, r#","unit":"{unit}""#);
        }
        if let Some(quality) = self.quality {
            let _ = write!(out, r#","quality":"{quality}""#);
        }
        let _ = write!(out, r#","gateway_id":"{}""#, self.gateway_id);
        if let Some(extra) = &self.extra {
            let _ = write!(out, ",{extra}");
        }
        out.push(b'}');
    }
}

struct Stream {
    device_id: String,
    gateway_id: String,
    sensor: Sensor,
    version: u8,
    seq: u64,
    value: f64,
    stuck: bool,
}

/// Formats a value as a JSON number: shortest round-trip form, never `-0`.
fn json_number(value: f64) -> String {
    let value = if value == 0.0 { 0.0 } else { value };
    format!("{value}")
}

/// Generates lines into `out` and returns the ground truth.
pub fn generate(options: &GenOptions, out: &mut impl Write) -> io::Result<GroundTruth> {
    let mut rng = SplitMix64::new(options.seed);
    let disorder = options.profile != Profile::Clean;
    let faulty = options.profile == Profile::Faulty;
    let period = options.period_ms.max(1);

    let mut streams: Vec<Stream> = Vec::new();
    for d in 0..options.devices {
        for sensor in Sensor::ALL {
            let index = streams.len() as u64;
            let (low, high) = sensor.range();
            let start = low + (high - low) * (0.3 + 0.4 * rng.next_f64());
            streams.push(Stream {
                device_id: format!("dev-{d:05}"),
                gateway_id: format!("gw-{:03}", d / 16),
                sensor,
                version: if d % 2 == 0 { 1 } else { 2 },
                seq: 0,
                value: (start * 100.0).round() / 100.0,
                stuck: index % 97 == 13,
            });
        }
    }

    let mut truth = GroundTruth {
        generator: "weir gen (format 1)",
        profile: options.profile,
        seed: options.seed,
        devices: options.devices,
        streams: streams.len() as u64,
        start_ms: options.start_ms,
        period_ms: period,
        max_line_bytes: options.max_line_bytes,
        lines: 0,
        valid_unique: 0,
        invalid_by_reason: Reason::ALL.iter().map(|r| (r.as_str(), 0)).collect(),
        invalid: 0,
        duplicates_injected: 0,
        duplicate_max_total_delay_ms: 0,
        seq_gaps_injected: 0,
        stuck_streams: streams.iter().filter(|s| s.stuck).count() as u64,
        min_event_time_ms: None,
        max_event_time_ms: None,
        max_arrival_delay_ms: 0,
        readings_delayed_over_5s: 0,
        assumptions: Vec::new(),
    };

    let mut heap: BinaryHeap<Reverse<Pending>> = BinaryHeap::new();
    let mut order = 0u64;
    let mut push = |heap: &mut BinaryHeap<Reverse<Pending>>, arrival_ms: i64, line: Vec<u8>| {
        heap.push(Reverse(Pending {
            key: ArrivalKey { arrival_ms, order },
            line,
        }));
        order += 1;
    };

    let mut produced = 0u64;
    let mut tick = 0i64;
    'ticks: while produced < options.events && !streams.is_empty() {
        let tick_ms = options.start_ms + tick * period;
        for stream in &mut streams {
            if produced >= options.events {
                break 'ticks;
            }
            let event_time = tick_ms + rng.below((period / 2).max(1) as u64) as i64;
            if faulty && rng.chance(GAP_P) {
                stream.seq += 1;
                truth.seq_gaps_injected += 1;
            }
            let seq = stream.seq;
            stream.seq += 1;
            if !stream.stuck {
                let (low, high) = stream.sensor.range();
                let step = (rng.next_f64() - 0.5) * (high - low) * 0.01;
                let next = (stream.value + step).clamp(low, high);
                stream.value = (next * 100.0).round() / 100.0;
            }
            let delay = if !disorder {
                0
            } else if rng.chance(HEAVY_TAIL_P) {
                HEAVY_DELAY_MIN_MS + rng.below(HEAVY_DELAY_SPAN_MS) as i64
            } else {
                rng.below(NORMAL_DELAY_MS) as i64
            };
            let arrival = event_time + delay;

            let quality = if stream.version == 2 && !rng.chance(0.3) {
                Some(match rng.below(100) {
                    0 => "bad",
                    1 | 2 => "uncertain",
                    _ => "good",
                })
            } else {
                None
            };
            let extra = rng.chance(0.05).then(|| r#""fw":"2.1.0""#.to_string());
            let fields = Fields {
                version: stream.version,
                device_id: &stream.device_id,
                sensor: stream.sensor.name(),
                time_ms: event_time,
                seq: seq.to_string(),
                value: json_number(stream.value),
                unit: (stream.version == 2).then(|| stream.sensor.unit()),
                quality,
                gateway_id: &stream.gateway_id,
                extra,
            };
            let mut line = Vec::with_capacity(192);
            fields.render(&mut line);

            produced += 1;
            truth.valid_unique += 1;
            truth.min_event_time_ms = Some(
                truth
                    .min_event_time_ms
                    .map_or(event_time, |m| m.min(event_time)),
            );
            truth.max_event_time_ms = Some(
                truth
                    .max_event_time_ms
                    .map_or(event_time, |m| m.max(event_time)),
            );
            truth.max_arrival_delay_ms = truth.max_arrival_delay_ms.max(delay);
            if delay > 5_000 {
                truth.readings_delayed_over_5s += 1;
            }

            if faulty && delay < NORMAL_DELAY_MS as i64 && rng.chance(DUPLICATE_P) {
                let extra_delay = rng.below(DUPLICATE_DELAY_MS) as i64;
                push(&mut heap, arrival, line.clone());
                push(&mut heap, arrival + extra_delay, line);
                truth.duplicates_injected += 1;
                truth.duplicate_max_total_delay_ms =
                    truth.duplicate_max_total_delay_ms.max(delay + extra_delay);
            } else {
                push(&mut heap, arrival, line);
            }

            if faulty && rng.chance(INVALID_P) {
                // Every reason except key_budget, which depends on the configuration.
                let reason = Reason::ALL[rng.below(11) as usize];
                let mut invalid = Vec::with_capacity(256);
                render_invalid(reason, &fields, options, &mut invalid);
                push(&mut heap, arrival, invalid);
                if let Some(count) = truth.invalid_by_reason.get_mut(reason.as_str()) {
                    *count += 1;
                }
                truth.invalid += 1;
            }
        }
        tick += 1;
        // Everything generated later has event time ≥ the next tick, and arrival time
        // ≥ event time, so whatever arrives before the next tick can be written now.
        let horizon = options.start_ms + tick * period;
        while heap.peek().is_some_and(|p| p.0.key.arrival_ms < horizon) {
            if let Some(Reverse(p)) = heap.pop() {
                out.write_all(&p.line)?;
                out.write_all(b"\n")?;
                truth.lines += 1;
            }
        }
    }
    while let Some(Reverse(p)) = heap.pop() {
        out.write_all(&p.line)?;
        out.write_all(b"\n")?;
        truth.lines += 1;
    }

    truth.assumptions = vec![
        format!(
            "pipeline.max_line_bytes = {} (line_too_long lines are built for it)",
            options.max_line_bytes
        ),
        format!(
            "limits.max_keys >= {} (no key_budget dead letters expected)",
            truth.streams
        ),
        format!(
            "the ingest clock is later than max_event_time_ms - time.max_future_skew_ms, and earlier than {} - time.max_future_skew_ms",
            FUTURE_EVENT_TIME_MS
        ),
        format!(
            "time.max_out_of_orderness_ms + dedup.horizon_ms >= {} (every injected duplicate is detected)",
            truth.duplicate_max_total_delay_ms
        ),
    ];
    Ok(truth)
}

/// Builds a line that fails exactly `reason` and no earlier rule.
fn render_invalid(reason: Reason, base: &Fields<'_>, options: &GenOptions, out: &mut Vec<u8>) {
    let mut f = Fields {
        version: base.version,
        device_id: base.device_id,
        sensor: base.sensor,
        time_ms: base.time_ms,
        seq: base.seq.clone(),
        value: base.value.clone(),
        unit: base.unit,
        quality: base.quality,
        gateway_id: base.gateway_id,
        extra: None,
    };
    let sensor = Sensor::parse(base.sensor).unwrap_or(Sensor::Pressure);
    match reason {
        Reason::LineTooLong => {
            f.extra = Some(format!(r#""pad":"{}""#, "x".repeat(options.max_line_bytes)));
        }
        Reason::UnsupportedSchemaVersion => f.version = 3,
        Reason::SchemaMismatch => f.seq = format!("\"{}\"", base.seq),
        Reason::EmptyDeviceId => f.device_id = "",
        Reason::UnknownSensor => f.sensor = "humidity",
        Reason::UnitMismatch => {
            f.version = 2;
            f.unit = Some(if sensor == Sensor::Pressure {
                "psi"
            } else {
                "bar"
            });
        }
        Reason::OutOfRange => f.value = json_number(sensor.range().1 + 1.5),
        Reason::TimestampOutOfRange => f.time_ms = -1_000,
        Reason::FutureTimestamp => f.time_ms = FUTURE_EVENT_TIME_MS,
        Reason::InvalidUtf8 | Reason::MalformedJson | Reason::KeyBudget => {}
    }
    // A version-3 line keeps a v1 layout; give v2 lines their unit back if forced.
    if f.version == 2 && f.unit.is_none() {
        f.unit = Some(sensor.unit());
    }
    f.render(out);
    match reason {
        Reason::InvalidUtf8 => {
            // A lone 0xFF byte can never occur in UTF-8.
            let at = out
                .windows(13)
                .position(|w| w == br#""device_id":""#)
                .map_or(1, |p| p + 13);
            out.insert(at, 0xFF);
        }
        Reason::MalformedJson => {
            // Cut the closing brace and the last field's end.
            out.truncate(out.len().saturating_sub(5));
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::decode;

    fn run(profile: Profile, seed: u64) -> (Vec<u8>, GroundTruth) {
        let options = GenOptions {
            profile,
            seed,
            events: 20_000,
            devices: 25,
            ..GenOptions::default()
        };
        let mut out = Vec::new();
        let truth = generate(&options, &mut out).expect("in-memory write");
        (out, truth)
    }

    #[test]
    fn same_seed_same_bytes() {
        assert_eq!(run(Profile::Faulty, 7).0, run(Profile::Faulty, 7).0);
        assert_ne!(run(Profile::Faulty, 7).0, run(Profile::Faulty, 8).0);
    }

    #[test]
    fn clean_data_is_valid_and_in_order() {
        let (bytes, truth) = run(Profile::Clean, 3);
        assert_eq!(truth.lines, 20_000);
        let mut last = i64::MIN;
        for line in bytes.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
            let reading = decode(line, false).expect("clean lines are valid");
            assert!(reading.event_time.millis() >= last);
            last = reading.event_time.millis();
        }
    }

    #[test]
    fn invalid_lines_fail_with_their_reason() {
        let (bytes, truth) = run(Profile::Faulty, 11);
        let mut counts: BTreeMap<&str, u64> = BTreeMap::new();
        for line in bytes.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
            let too_long = line.len() > 4096;
            if let Err(reason) = decode(line, too_long) {
                *counts.entry(reason.as_str()).or_default() += 1;
            } else if let Ok(r) = decode(line, false) {
                // Rule 11 is checked by the ingest stage, not by `decode`.
                if r.event_time.millis() == FUTURE_EVENT_TIME_MS {
                    *counts.entry("future_timestamp").or_default() += 1;
                }
            }
        }
        let expected: BTreeMap<&str, u64> = truth
            .invalid_by_reason
            .iter()
            .filter(|(_, n)| **n > 0)
            .map(|(k, n)| (*k, *n))
            .collect();
        assert_eq!(counts, expected);
        assert!(truth.invalid > 0 && truth.duplicates_injected > 0);
    }
}
