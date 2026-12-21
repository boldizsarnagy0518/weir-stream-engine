//! The TOML configuration and its validation.
//!
//! Unknown keys are errors (`deny_unknown_fields`): a typo such as `alowed_lateness_ms`
//! must not silently fall back to a default. Validation happens once, at start-up, and
//! produces an error message that names the offending key.

use std::collections::BTreeSet;
use std::fmt;
use std::path::Path;

use serde::Deserialize;
use weir_core::WindowSpec;
use weir_runtime::Backpressure;

use crate::schema::Sensor;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub pipeline: PipelineConfig,
    #[serde(default)]
    pub time: TimeConfig,
    #[serde(default)]
    pub dedup: DedupConfig,
    #[serde(default)]
    pub limits: LimitsConfig,
    #[serde(default)]
    pub dq: DqConfig,
    #[serde(default)]
    pub output: OutputConfig,
    #[serde(default)]
    pub tcp: TcpConfig,
    #[serde(default)]
    pub windows: Vec<WindowConfig>,
    #[serde(default)]
    pub alerts: Vec<AlertConfig>,
}

/// Performance and I/O settings. None of them change results, except `drop_newest`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct PipelineConfig {
    pub max_line_bytes: usize,
    /// Records per message on every edge.
    pub batch_max_records: usize,
    /// Messages (batches) each edge can hold.
    pub channel_capacity: usize,
    pub source_backpressure: BackpressureConfig,
    /// How long the stages may take to drain after the input has ended.
    pub shutdown_timeout_ms: u64,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self {
            max_line_bytes: 4096,
            batch_max_records: 512,
            channel_capacity: 16,
            source_backpressure: BackpressureConfig::Block,
            shutdown_timeout_ms: 10_000,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackpressureConfig {
    Block,
    DropNewest,
}

impl From<BackpressureConfig> for Backpressure {
    fn from(value: BackpressureConfig) -> Self {
        match value {
            BackpressureConfig::Block => Backpressure::Block,
            BackpressureConfig::DropNewest => Backpressure::DropNewest,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct TimeConfig {
    /// `B`: how much disorder the watermark waits for.
    pub max_out_of_orderness_ms: i64,
    /// `L`: how long a window stays open after the watermark passes its end.
    pub allowed_lateness_ms: i64,
    /// `N`: the watermark is recomputed after every `N` accepted readings.
    pub watermark_every_n_records: u64,
    pub max_future_skew_ms: i64,
}

impl Default for TimeConfig {
    fn default() -> Self {
        Self {
            max_out_of_orderness_ms: 5_000,
            allowed_lateness_ms: 0,
            watermark_every_n_records: 100,
            max_future_skew_ms: 60_000,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct DedupConfig {
    /// `H`: keys are remembered until the watermark is `H` past their event time.
    pub horizon_ms: i64,
}

impl Default for DedupConfig {
    fn default() -> Self {
        Self { horizon_ms: 60_000 }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct LimitsConfig {
    /// Most distinct `(device_id, sensor)` streams admitted per run.
    pub max_keys: usize,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self { max_keys: 100_000 }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct DqConfig {
    /// A window is `stuck` if it has at least this many readings, all equal.
    pub stuck_min_samples: u64,
}

impl Default for DqConfig {
    fn default() -> Self {
        Self {
            stuck_min_samples: 5,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct OutputConfig {
    /// Also write every accepted reading to `accepted.jsonl`.
    pub write_accepted: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct TcpConfig {
    pub listen: String,
    pub max_connections: usize,
}

impl Default for TcpConfig {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:7878".to_string(),
            max_connections: 64,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WindowConfig {
    pub name: String,
    pub kind: WindowKind,
    pub size_ms: i64,
    pub slide_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WindowKind {
    Tumbling,
    Sliding,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlertConfig {
    pub name: String,
    pub window: String,
    pub sensor: Sensor,
    pub metric: Metric,
    pub above: Option<f64>,
    pub below: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Metric {
    Mean,
    Min,
    Max,
}

impl Metric {
    pub fn as_str(self) -> &'static str {
        match self {
            Metric::Mean => "mean",
            Metric::Min => "min",
            Metric::Max => "max",
        }
    }
}

/// A configuration problem, with the key it concerns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

fn invalid(key: impl fmt::Display, problem: impl fmt::Display) -> ConfigError {
    ConfigError(format!("`{key}` {problem}"))
}

/// Upper limit for every duration in the configuration: 100 years. With it, and event
/// times limited to 0..=2100 by validation, no time arithmetic gets near `i64` bounds
/// (`docs/SEMANTICS.md` §14).
pub const MAX_DURATION_MS: i64 = 3_155_760_000_000;

fn check_duration(key: &str, value: i64) -> Result<(), ConfigError> {
    if (0..=MAX_DURATION_MS).contains(&value) {
        Ok(())
    } else {
        Err(invalid(
            key,
            format!("must be between 0 and {MAX_DURATION_MS}"),
        ))
    }
}

impl Config {
    /// Reads and validates a configuration file.
    pub fn load(path: &Path) -> Result<Config, ConfigError> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| ConfigError(format!("cannot read {}: {e}", path.display())))?;
        Config::parse(&text)
            .map_err(|e| ConfigError(format!("invalid configuration {}: {e}", path.display())))
    }

    /// Parses and validates TOML text.
    pub fn parse(text: &str) -> Result<Config, ConfigError> {
        let config: Config = toml::from_str(text).map_err(|e| ConfigError(e.to_string()))?;
        config.validate()?;
        Ok(config)
    }

    /// The window shapes, in configuration order.
    pub fn window_specs(&self) -> Result<Vec<WindowSpec>, ConfigError> {
        self.windows
            .iter()
            .map(|w| {
                let spec = match w.kind {
                    WindowKind::Tumbling => WindowSpec::tumbling(w.size_ms),
                    WindowKind::Sliding => {
                        WindowSpec::sliding(w.size_ms, w.slide_ms.unwrap_or_default())
                    }
                };
                spec.map_err(|e| invalid(format!("windows.{}.{}", w.name, e.name), &e.message))
            })
            .collect()
    }

    fn validate(&self) -> Result<(), ConfigError> {
        let p = &self.pipeline;
        if p.max_line_bytes == 0 {
            return Err(invalid("pipeline.max_line_bytes", "must be >= 1"));
        }
        if p.batch_max_records == 0 {
            return Err(invalid("pipeline.batch_max_records", "must be >= 1"));
        }
        if p.channel_capacity == 0 {
            return Err(invalid("pipeline.channel_capacity", "must be >= 1"));
        }
        let t = &self.time;
        check_duration("time.max_out_of_orderness_ms", t.max_out_of_orderness_ms)?;
        check_duration("time.allowed_lateness_ms", t.allowed_lateness_ms)?;
        check_duration("time.max_future_skew_ms", t.max_future_skew_ms)?;
        check_duration("dedup.horizon_ms", self.dedup.horizon_ms)?;
        if t.watermark_every_n_records == 0 {
            return Err(invalid("time.watermark_every_n_records", "must be >= 1"));
        }
        if self.limits.max_keys == 0 {
            return Err(invalid("limits.max_keys", "must be >= 1"));
        }
        if self.dq.stuck_min_samples == 0 {
            return Err(invalid("dq.stuck_min_samples", "must be >= 1"));
        }
        if self.tcp.max_connections == 0 {
            return Err(invalid("tcp.max_connections", "must be >= 1"));
        }

        let mut names = BTreeSet::new();
        for w in &self.windows {
            if w.name.is_empty() {
                return Err(invalid("windows.name", "must not be empty"));
            }
            if !names.insert(w.name.as_str()) {
                return Err(invalid(format!("windows.{}", w.name), "is defined twice"));
            }
            if w.size_ms > MAX_DURATION_MS {
                return Err(invalid(
                    format!("windows.{}.size_ms", w.name),
                    format!("must be at most {MAX_DURATION_MS}"),
                ));
            }
            match (w.kind, w.slide_ms) {
                (WindowKind::Tumbling, Some(_)) => {
                    return Err(invalid(
                        format!("windows.{}.slide_ms", w.name),
                        "is only allowed for sliding windows",
                    ));
                }
                (WindowKind::Sliding, None) => {
                    return Err(invalid(
                        format!("windows.{}.slide_ms", w.name),
                        "is required for sliding windows",
                    ));
                }
                _ => {}
            }
        }
        self.window_specs()?;

        let mut rules = BTreeSet::new();
        for a in &self.alerts {
            let key = format!("alerts.{}", a.name);
            if a.name.is_empty() {
                return Err(invalid("alerts.name", "must not be empty"));
            }
            if !rules.insert(a.name.as_str()) {
                return Err(invalid(&key, "is defined twice"));
            }
            if !names.contains(a.window.as_str()) {
                return Err(invalid(
                    format!("{key}.window"),
                    format!("refers to an unknown window `{}`", a.window),
                ));
            }
            match (a.above, a.below) {
                (Some(t), None) | (None, Some(t)) if t.is_finite() => {}
                (Some(_), None) | (None, Some(_)) => {
                    return Err(invalid(&key, "threshold must be a finite number"));
                }
                _ => {
                    return Err(invalid(&key, "must set exactly one of `above` or `below`"));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error(text: &str) -> String {
        match Config::parse(text) {
            Ok(_) => panic!("expected an error for:\n{text}"),
            Err(e) => e.0,
        }
    }

    #[test]
    fn empty_config_uses_defaults() {
        let c = Config::parse("").expect("defaults are valid");
        assert_eq!(c.pipeline.max_line_bytes, 4096);
        assert!(c.windows.is_empty());
    }

    #[test]
    fn durations_are_bounded() {
        assert!(error("[time]\nallowed_lateness_ms = -1").contains("allowed_lateness_ms"));
        assert!(error("[dedup]\nhorizon_ms = 3155760000001").contains("horizon_ms"));
        assert!(Config::parse("[dedup]\nhorizon_ms = 3155760000000").is_ok());
    }

    #[test]
    fn rejects_unknown_keys() {
        assert!(error("[time]\nalowed_lateness_ms = 5").contains("alowed_lateness_ms"));
    }

    #[test]
    fn validates_windows_and_alerts() {
        let tumbling_with_slide = "[[windows]]\nname='w'\nkind='tumbling'\nsize_ms=10\nslide_ms=5";
        assert!(error(tumbling_with_slide).contains("only allowed for sliding"));
        let bad_slide = "[[windows]]\nname='w'\nkind='sliding'\nsize_ms=10\nslide_ms=3";
        assert!(error(bad_slide).contains("windows.w.slide_ms"));
        let unknown_window =
            "[[alerts]]\nname='a'\nwindow='x'\nsensor='flow'\nmetric='max'\nabove=1";
        assert!(error(unknown_window).contains("unknown window"));
        let both = "[[windows]]\nname='w'\nkind='tumbling'\nsize_ms=10\n\
                    [[alerts]]\nname='a'\nwindow='w'\nsensor='flow'\nmetric='max'\nabove=1\nbelow=0";
        assert!(error(both).contains("exactly one"));
        let ok = "[[windows]]\nname='w'\nkind='tumbling'\nsize_ms=10\n\
                  [[alerts]]\nname='a'\nwindow='w'\nsensor='flow'\nmetric='max'\nabove=1";
        assert!(Config::parse(ok).is_ok());
    }
}
