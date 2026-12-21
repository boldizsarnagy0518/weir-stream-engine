//! Stage T3: event-time windows, lateness, data-quality fields, alerts and the
//! per-device summary (`docs/SEMANTICS.md` §6–§10).

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::Serialize;
use weir_core::{Aggregate, EventTime, KeyedWindows, ParamError, Summary, Window};

use crate::config::{Config, ConfigError, Metric};
use crate::ingest::{Accepted, IngestItem};
use crate::records::{
    AcceptedRecord, AlertRecord, DeadLetterRecord, DeviceSummaryRecord, DuplicateRecord,
    LateRecord, LateWindow, SinkItem, WindowRecord,
};
use crate::schema::{Sensor, StreamKey};

/// The input of [`ReadingAgg`]: one reading's value and sequence number.
#[derive(Debug, Clone, Copy)]
pub struct Sample {
    pub value: f64,
    pub seq: u64,
}

/// Per-window state: a [`Summary`] of the values plus the sequence-number bounds that
/// the data-quality fields need.
#[derive(Debug, Clone, PartialEq)]
pub struct ReadingAgg {
    summary: Summary,
    seq_min: u64,
    seq_max: u64,
}

impl Default for ReadingAgg {
    fn default() -> Self {
        Self {
            summary: Summary::default(),
            seq_min: u64::MAX,
            seq_max: 0,
        }
    }
}

/// The finished values of a [`ReadingAgg`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WindowStats {
    pub count: u64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    pub mean: f64,
    pub seq_min: u64,
    pub seq_max: u64,
    pub seq_missing: i128,
}

impl Aggregate for ReadingAgg {
    type Input = Sample;
    type Output = Option<WindowStats>;

    fn add(&mut self, sample: &Sample) {
        self.summary.add(&sample.value);
        self.seq_min = self.seq_min.min(sample.seq);
        self.seq_max = self.seq_max.max(sample.seq);
    }

    fn merge(&mut self, other: &Self) {
        self.summary.merge(&other.summary);
        self.seq_min = self.seq_min.min(other.seq_min);
        self.seq_max = self.seq_max.max(other.seq_max);
    }

    fn finish(&self) -> Option<WindowStats> {
        let s = self.summary.finish()?;
        let span = i128::from(self.seq_max) - i128::from(self.seq_min) + 1;
        Some(WindowStats {
            count: s.count,
            sum: s.sum,
            min: s.min,
            max: s.max,
            mean: s.mean,
            seq_min: self.seq_min,
            seq_max: self.seq_max,
            seq_missing: span - i128::from(s.count),
        })
    }
}

/// Counters kept by T3.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct WindowCounts {
    pub accepted: u64,
    pub on_time: u64,
    pub partially_late: u64,
    pub fully_late: u64,
    pub late_assignments: u64,
    pub duplicates: u64,
    pub dead_letters: u64,
    pub windows_emitted: u64,
    pub alerts_emitted: u64,
}

#[derive(Debug, Clone, Default)]
struct DeviceStats {
    accepted: u64,
    on_time: u64,
    partially_late: u64,
    fully_late: u64,
    late_assignments: u64,
    duplicates: u64,
    max_lateness_ms: Option<i64>,
}

#[derive(Debug)]
struct NamedWindows {
    name: Arc<str>,
    windows: KeyedWindows<StreamKey, ReadingAgg>,
}

#[derive(Debug)]
struct AlertRule {
    name: Arc<str>,
    window_index: usize,
    sensor: Sensor,
    metric: Metric,
    threshold: f64,
    above: bool,
}

impl AlertRule {
    /// Strict comparisons (§9): a value equal to the threshold does not fire.
    fn fires(&self, stats: &WindowStats) -> Option<f64> {
        let value = match self.metric {
            Metric::Mean => stats.mean,
            Metric::Min => stats.min,
            Metric::Max => stats.max,
        };
        let fired = if self.above {
            value > self.threshold
        } else {
            value < self.threshold
        };
        fired.then_some(value)
    }
}

/// The T3 operator.
#[derive(Debug)]
pub struct WindowOperator {
    specs: Vec<NamedWindows>,
    alerts: Vec<AlertRule>,
    stuck_min_samples: u64,
    write_accepted: bool,
    /// The last watermark received. A reading is judged against this value, which is
    /// the watermark *before* the reading itself can move it.
    watermark: EventTime,
    devices: BTreeMap<String, DeviceStats>,
    counts: WindowCounts,
    late_scratch: Vec<Window>,
}

impl WindowOperator {
    pub fn new(config: &Config) -> Result<Self, ConfigError> {
        let to_config_error = |e: ParamError| ConfigError(e.to_string());
        let specs = config
            .windows
            .iter()
            .zip(config.window_specs()?)
            .map(|(w, spec)| {
                Ok(NamedWindows {
                    name: Arc::from(w.name.as_str()),
                    windows: KeyedWindows::new(spec, config.time.allowed_lateness_ms)
                        .map_err(to_config_error)?,
                })
            })
            .collect::<Result<Vec<_>, ConfigError>>()?;
        let alerts = config
            .alerts
            .iter()
            .map(|a| {
                let window_index = config
                    .windows
                    .iter()
                    .position(|w| w.name == a.window)
                    .ok_or_else(|| ConfigError(format!("unknown window `{}`", a.window)))?;
                let (threshold, above) = match (a.above, a.below) {
                    (Some(t), _) => (t, true),
                    (None, Some(t)) => (t, false),
                    (None, None) => {
                        return Err(ConfigError(format!("alert `{}` has no threshold", a.name)));
                    }
                };
                Ok(AlertRule {
                    name: Arc::from(a.name.as_str()),
                    window_index,
                    sensor: a.sensor,
                    metric: a.metric,
                    threshold,
                    above,
                })
            })
            .collect::<Result<Vec<_>, ConfigError>>()?;
        Ok(Self {
            specs,
            alerts,
            stuck_min_samples: config.dq.stuck_min_samples,
            write_accepted: config.output.write_accepted,
            watermark: EventTime::MIN,
            devices: BTreeMap::new(),
            counts: WindowCounts::default(),
            late_scratch: Vec::new(),
        })
    }

    pub fn counts(&self) -> &WindowCounts {
        &self.counts
    }

    /// Whether accepted readings are forwarded to the sink (`output.write_accepted`).
    pub fn writes_accepted(&self) -> bool {
        self.write_accepted
    }

    /// How many windows each accepted reading is assigned to, over all specs: each
    /// spec contributes `size / slide` (SEMANTICS §6).
    pub fn assignments_per_reading(&self) -> u64 {
        self.specs
            .iter()
            .map(|s| s.windows.spec().windows_per_event().unsigned_abs())
            .sum()
    }

    /// Peak number of open windows per spec, in configuration order.
    pub fn peak_live_windows(&self) -> Vec<(Arc<str>, usize)> {
        self.specs
            .iter()
            .map(|s| (Arc::clone(&s.name), s.windows.peak_live_windows()))
            .collect()
    }

    /// Handles one item from T2, appending outputs to `out`.
    pub fn on_item(&mut self, item: IngestItem, out: &mut Vec<SinkItem>) {
        match item {
            IngestItem::Accepted(accepted) => self.on_accepted(accepted, out),
            IngestItem::DeadLetter {
                position,
                reason,
                raw,
            } => {
                self.counts.dead_letters += 1;
                out.push(SinkItem::DeadLetter(DeadLetterRecord {
                    origin: position.into(),
                    reason,
                    raw,
                }));
            }
            IngestItem::Duplicate { position, reading } => {
                self.counts.duplicates += 1;
                self.device(&reading.key.device_id).duplicates += 1;
                out.push(SinkItem::Duplicate(DuplicateRecord {
                    origin: position.into(),
                    device_id: reading.key.device_id,
                    sensor: reading.key.sensor,
                    seq: reading.seq,
                    event_time_ms: reading.event_time.millis(),
                }));
            }
        }
    }

    fn on_accepted(&mut self, accepted: Accepted, out: &mut Vec<SinkItem>) {
        let Accepted {
            position,
            reading,
            created,
        } = accepted;
        let watermark = self.watermark;
        let sample = Sample {
            value: reading.value,
            seq: reading.seq,
        };

        let mut on_time = 0u64;
        let mut late_windows = Vec::new();
        for spec in &mut self.specs {
            self.late_scratch.clear();
            let outcome = spec.windows.add(
                &reading.key,
                reading.event_time,
                &sample,
                watermark,
                &mut self.late_scratch,
            );
            on_time += u64::from(outcome.on_time);
            late_windows.extend(self.late_scratch.iter().map(|w| LateWindow {
                window: Arc::clone(&spec.name),
                start_ms: w.start.millis(),
                end_ms: w.end.millis(),
            }));
        }

        let late = late_windows.len() as u64;
        let fully_late = late > 0 && on_time == 0;
        let partially_late = late > 0 && on_time > 0;
        self.counts.accepted += 1;
        self.counts.late_assignments += late;
        if fully_late {
            self.counts.fully_late += 1;
        } else {
            self.counts.on_time += 1;
        }
        if partially_late {
            self.counts.partially_late += 1;
        }

        let device = self.device(&reading.key.device_id);
        device.accepted += 1;
        device.late_assignments += late;
        if fully_late {
            device.fully_late += 1;
        } else {
            device.on_time += 1;
        }
        if partially_late {
            device.partially_late += 1;
        }
        if late > 0 {
            // Late implies W ≥ end + L > event_time, so this is positive.
            let lateness = watermark
                .millis()
                .saturating_sub(reading.event_time.millis());
            device.max_lateness_ms =
                Some(device.max_lateness_ms.map_or(lateness, |m| m.max(lateness)));
            out.push(SinkItem::Late(LateRecord {
                origin: position.into(),
                device_id: reading.key.device_id.clone(),
                sensor: reading.key.sensor,
                seq: reading.seq,
                event_time_ms: reading.event_time.millis(),
                watermark_ms: watermark.millis(),
                fully_late,
                late_windows,
            }));
        }

        if self.write_accepted {
            out.push(SinkItem::Accepted(AcceptedRecord {
                origin: position.into(),
                device_id: reading.key.device_id,
                sensor: reading.key.sensor,
                seq: reading.seq,
                event_time_ms: reading.event_time.millis(),
                value: reading.value,
                quality: reading.quality,
                gateway_id: reading.gateway_id,
                created: Some(created),
            }));
        }
    }

    /// The watermark advanced: fire every closed window, spec by spec in configuration
    /// order, and evaluate the alert rules on each result.
    pub fn on_watermark(&mut self, watermark: EventTime, out: &mut Vec<SinkItem>) {
        if watermark <= self.watermark {
            return;
        }
        self.watermark = watermark;
        let stuck_min = self.stuck_min_samples;
        for (index, spec) in self.specs.iter_mut().enumerate() {
            let name = &spec.name;
            let alerts = &self.alerts;
            let counts = &mut self.counts;
            spec.windows.fire(watermark, |key, window, agg| {
                let Some(stats) = agg.finish() else {
                    return; // unreachable: a window holds state only after an add
                };
                for rule in alerts
                    .iter()
                    .filter(|r| r.window_index == index && r.sensor == key.sensor)
                {
                    if let Some(value) = rule.fires(&stats) {
                        counts.alerts_emitted += 1;
                        out.push(SinkItem::Alert(AlertRecord {
                            rule: Arc::clone(&rule.name),
                            window: Arc::clone(name),
                            device_id: key.device_id.clone(),
                            sensor: key.sensor,
                            start_ms: window.start.millis(),
                            end_ms: window.end.millis(),
                            metric: rule.metric.as_str(),
                            value,
                            threshold: rule.threshold,
                            direction: if rule.above { "above" } else { "below" },
                        }));
                    }
                }
                counts.windows_emitted += 1;
                out.push(SinkItem::Window(WindowRecord {
                    window: Arc::clone(name),
                    device_id: key.device_id,
                    sensor: key.sensor,
                    start_ms: window.start.millis(),
                    end_ms: window.end.millis(),
                    count: stats.count,
                    sum: stats.sum,
                    min: stats.min,
                    max: stats.max,
                    mean: stats.mean,
                    seq_min: stats.seq_min,
                    seq_max: stats.seq_max,
                    seq_missing: stats.seq_missing,
                    stuck: stats.count >= stuck_min && stats.min == stats.max,
                }));
            });
        }
    }

    /// The input has ended. Emits the device summaries, sorted by device id. The caller
    /// must have delivered the final (+∞) watermark first.
    pub fn on_end(&mut self, out: &mut Vec<SinkItem>) {
        for (device_id, stats) in std::mem::take(&mut self.devices) {
            out.push(SinkItem::DeviceSummary(DeviceSummaryRecord {
                device_id,
                accepted: stats.accepted,
                on_time: stats.on_time,
                partially_late: stats.partially_late,
                fully_late: stats.fully_late,
                late_assignments: stats.late_assignments,
                duplicates: stats.duplicates,
                max_lateness_ms: stats.max_lateness_ms,
            }));
        }
    }

    /// Looks a device up by `&str` and allocates its id only the first time.
    fn device(&mut self, device_id: &str) -> &mut DeviceStats {
        if !self.devices.contains_key(device_id) {
            self.devices
                .insert(device_id.to_string(), DeviceStats::default());
        }
        self.devices
            .get_mut(device_id)
            .unwrap_or_else(|| unreachable!("inserted above"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn agg(values: &[(f64, u64)]) -> Option<WindowStats> {
        let mut a = ReadingAgg::default();
        for &(value, seq) in values {
            a.add(&Sample { value, seq });
        }
        a.finish()
    }

    #[test]
    fn seq_missing_counts_gaps_and_hidden_duplicates() {
        let gaps = agg(&[(1.0, 10), (2.0, 13)]).map(|s| s.seq_missing);
        assert_eq!(gaps, Some(2));
        let dupes = agg(&[(1.0, 5), (1.0, 5), (1.0, 6)]).map(|s| s.seq_missing);
        assert_eq!(dupes, Some(-1));
        let extreme = agg(&[(1.0, 0), (1.0, u64::MAX)]).map(|s| s.seq_missing);
        assert_eq!(extreme, Some(i128::from(u64::MAX) - 1));
    }

    #[test]
    fn empty_aggregate_has_no_stats() {
        assert_eq!(agg(&[]), None);
    }
}
