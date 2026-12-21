//! The wire format of sensor readings and its validation (`docs/SEMANTICS.md` §3).
//!
//! [`decode`] applies rules 1–10, which depend only on the line itself. Rules 11
//! (future timestamp) and 12 (key budget) need the ingest time and run-wide state, so
//! they live in [`crate::ingest::Ingest`].

use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use weir_core::EventTime;

/// Largest accepted event time: 2100-01-01T00:00:00Z.
pub const MAX_EVENT_TIME_MS: i64 = 4_102_444_800_000;

/// A sensor type. The set is closed: anything else is `unknown_sensor`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Sensor {
    Pressure,
    Temperature,
    Vibration,
    Flow,
}

impl Sensor {
    pub const ALL: [Sensor; 4] = [
        Sensor::Pressure,
        Sensor::Temperature,
        Sensor::Vibration,
        Sensor::Flow,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Sensor::Pressure => "pressure",
            Sensor::Temperature => "temperature",
            Sensor::Vibration => "vibration",
            Sensor::Flow => "flow",
        }
    }

    /// Exact, case-sensitive match.
    pub fn parse(name: &str) -> Option<Sensor> {
        Sensor::ALL.into_iter().find(|s| s.name() == name)
    }

    /// The canonical unit that schema version 2 must state.
    pub fn unit(self) -> &'static str {
        match self {
            Sensor::Pressure => "bar",
            Sensor::Temperature => "celsius",
            Sensor::Vibration => "mm_s",
            Sensor::Flow => "l_min",
        }
    }

    /// Valid values, inclusive at both ends.
    pub fn range(self) -> (f64, f64) {
        match self {
            Sensor::Pressure => (0.0, 400.0),
            Sensor::Temperature => (-40.0, 200.0),
            Sensor::Vibration => (0.0, 50.0),
            Sensor::Flow => (0.0, 500.0),
        }
    }

    /// A small dense index, used for bit sets.
    pub fn index(self) -> usize {
        self as usize
    }
}

impl fmt::Display for Sensor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The data-quality flag sent by version-2 gateways.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Quality {
    Good,
    Uncertain,
    Bad,
}

impl Quality {
    fn parse(name: &str) -> Option<Quality> {
        match name {
            "good" => Some(Quality::Good),
            "uncertain" => Some(Quality::Uncertain),
            "bad" => Some(Quality::Bad),
            _ => None,
        }
    }
}

/// One stream: the unit of keyed state, watermark-independent ordering and sequence
/// numbering.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamKey {
    pub device_id: String,
    pub sensor: Sensor,
}

/// A record that passed rules 1–10.
#[derive(Debug, Clone, PartialEq)]
pub struct Reading {
    pub key: StreamKey,
    pub event_time: EventTime,
    pub seq: u64,
    pub value: f64,
    pub gateway_id: String,
    pub quality: Quality,
    pub schema_version: u8,
}

/// Why a record was rejected. The declaration order is the precedence order of §3.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Reason {
    LineTooLong,
    InvalidUtf8,
    MalformedJson,
    UnsupportedSchemaVersion,
    SchemaMismatch,
    EmptyDeviceId,
    UnknownSensor,
    UnitMismatch,
    OutOfRange,
    TimestampOutOfRange,
    FutureTimestamp,
    KeyBudget,
}

impl Reason {
    /// All reasons in precedence order.
    pub const ALL: [Reason; 12] = [
        Reason::LineTooLong,
        Reason::InvalidUtf8,
        Reason::MalformedJson,
        Reason::UnsupportedSchemaVersion,
        Reason::SchemaMismatch,
        Reason::EmptyDeviceId,
        Reason::UnknownSensor,
        Reason::UnitMismatch,
        Reason::OutOfRange,
        Reason::TimestampOutOfRange,
        Reason::FutureTimestamp,
        Reason::KeyBudget,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Reason::LineTooLong => "line_too_long",
            Reason::InvalidUtf8 => "invalid_utf8",
            Reason::MalformedJson => "malformed_json",
            Reason::UnsupportedSchemaVersion => "unsupported_schema_version",
            Reason::SchemaMismatch => "schema_mismatch",
            Reason::EmptyDeviceId => "empty_device_id",
            Reason::UnknownSensor => "unknown_sensor",
            Reason::UnitMismatch => "unit_mismatch",
            Reason::OutOfRange => "out_of_range",
            Reason::TimestampOutOfRange => "timestamp_out_of_range",
            Reason::FutureTimestamp => "future_timestamp",
            Reason::KeyBudget => "key_budget",
        }
    }

    /// Position in [`Reason::ALL`]; used to index per-reason counters.
    pub fn index(self) -> usize {
        self as usize
    }
}

impl Serialize for Reason {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Applies rules 1–10 of §3 to one line.
///
/// Decoding is two-step: the line is parsed into a generic JSON value first, and the
/// fields are then checked one by one. That is slower than deserialising straight into
/// a struct, but it is what makes the rules exact: a repeated key keeps its last value
/// (a struct would reject it), unknown fields are ignored, and every type error maps
/// to `schema_mismatch` instead of a parser message.
pub fn decode(bytes: &[u8], too_long: bool) -> Result<Reading, Reason> {
    if too_long {
        return Err(Reason::LineTooLong);
    }
    let text = std::str::from_utf8(bytes).map_err(|_| Reason::InvalidUtf8)?;
    // serde_json rejects NaN/Infinity tokens, unpaired surrogate escapes and nesting
    // deeper than 127 levels, all of which §3 classifies as malformed_json.
    let value: Value = serde_json::from_str(text).map_err(|_| Reason::MalformedJson)?;
    if !number_literals_are_finite(text) {
        return Err(Reason::MalformedJson);
    }
    let Value::Object(mut fields) = value else {
        return Err(Reason::MalformedJson);
    };

    let version = match fields.get("schema_version") {
        Some(Value::Number(n)) => n.as_i64(),
        _ => None,
    };
    let version: u8 = match version {
        Some(1) => 1,
        Some(2) => 2,
        _ => return Err(Reason::UnsupportedSchemaVersion),
    };

    // Rule 5: every field the version requires, with the right type.
    let device_id = take_string(&mut fields, "device_id")?;
    let sensor = take_string(&mut fields, "sensor")?;
    let time_field = if version == 1 {
        "ts_ms"
    } else {
        "event_time_ms"
    };
    let event_time = get_i64(&fields, time_field)?;
    let seq = get_u64(&fields, "seq")?;
    let value = get_number(&fields, "value")?;
    let gateway_id = take_string(&mut fields, "gateway_id")?;
    let (unit, quality) = if version == 2 {
        let unit = take_string(&mut fields, "unit")?;
        let quality = match fields.get("quality") {
            None => Quality::Good,
            Some(Value::String(q)) => Quality::parse(q).ok_or(Reason::SchemaMismatch)?,
            Some(_) => return Err(Reason::SchemaMismatch),
        };
        (Some(unit), quality)
    } else {
        (None, Quality::Good)
    };

    // Rules 6–10.
    if device_id.is_empty() {
        return Err(Reason::EmptyDeviceId);
    }
    let sensor = Sensor::parse(&sensor).ok_or(Reason::UnknownSensor)?;
    if unit.is_some_and(|unit| unit != sensor.unit()) {
        return Err(Reason::UnitMismatch);
    }
    let (low, high) = sensor.range();
    if !(low..=high).contains(&value) {
        return Err(Reason::OutOfRange);
    }
    if !(0..=MAX_EVENT_TIME_MS).contains(&event_time) {
        return Err(Reason::TimestampOutOfRange);
    }

    Ok(Reading {
        key: StreamKey { device_id, sensor },
        event_time: EventTime(event_time),
        seq,
        value,
        gateway_id,
        quality,
        schema_version: version,
    })
}

/// Every number literal in the text must round to a finite `f64` (§3 rule 3).
///
/// With serde_json's `arbitrary_precision` feature, numbers keep their literal text and
/// the parser does not range-check them, so overflow (`1e400`, or an integer literal
/// with 400 digits) is detected here. The check scans the *text*, not the parsed value,
/// because a repeated key discards its earlier values, and §3 says an overflowing
/// literal anywhere makes the line malformed. Call it only on text that parsed: then
/// every run of number characters outside a string is exactly one number token.
fn number_literals_are_finite(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut in_string = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if in_string {
            match b {
                b'\\' => i += 1, // skip the escaped character
                b'"' => in_string = false,
                _ => {}
            }
            i += 1;
        } else if b == b'"' {
            in_string = true;
            i += 1;
        } else if b == b'-' || b.is_ascii_digit() {
            let start = i;
            while i < bytes.len()
                && matches!(bytes[i], b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
            {
                i += 1;
            }
            let finite = text[start..i].parse::<f64>().is_ok_and(f64::is_finite);
            if !finite {
                return false;
            }
        } else {
            i += 1;
        }
    }
    true
}

fn take_string(fields: &mut Map<String, Value>, name: &str) -> Result<String, Reason> {
    match fields.remove(name) {
        Some(Value::String(s)) => Ok(s),
        _ => Err(Reason::SchemaMismatch),
    }
}

/// A JSON integer (no fraction, no exponent) in the signed 64-bit range.
fn get_i64(fields: &Map<String, Value>, name: &str) -> Result<i64, Reason> {
    match fields.get(name) {
        // `as_i64` parses the literal text, so `5.0` and `5e0` are rejected and `-0`
        // is accepted as 0, exactly as §3 defines a JSON integer.
        Some(Value::Number(n)) => n.as_i64().ok_or(Reason::SchemaMismatch),
        _ => Err(Reason::SchemaMismatch),
    }
}

/// A JSON integer in `[0, 2^64 − 1]`.
fn get_u64(fields: &Map<String, Value>, name: &str) -> Result<u64, Reason> {
    match fields.get(name) {
        Some(Value::Number(n)) => n
            .as_u64()
            // `-0` is the integer zero, but does not parse as an unsigned literal.
            .or_else(|| (n.as_i64() == Some(0)).then_some(0))
            .ok_or(Reason::SchemaMismatch),
        _ => Err(Reason::SchemaMismatch),
    }
}

/// Any JSON number, as the nearest `f64`.
fn get_number(fields: &Map<String, Value>, name: &str) -> Result<f64, Reason> {
    match fields.get(name) {
        Some(Value::Number(n)) => n.as_f64().ok_or(Reason::SchemaMismatch),
        _ => Err(Reason::SchemaMismatch),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const V1: &str = r#"{"schema_version":1,"device_id":"d1","sensor":"pressure","ts_ms":1000,"seq":7,"value":12.5,"gateway_id":"g1"}"#;
    const V2: &str = r#"{"schema_version":2,"device_id":"d1","sensor":"flow","event_time_ms":1000,"seq":7,"value":1,"unit":"l_min","gateway_id":"g1"}"#;

    fn reason(line: &str) -> Option<Reason> {
        decode(line.as_bytes(), false).err()
    }

    fn with(base: &str, from: &str, to: &str) -> String {
        assert!(base.contains(from), "fixture does not contain {from}");
        base.replace(from, to)
    }

    #[test]
    fn accepts_both_versions() {
        let r = decode(V1.as_bytes(), false).expect("v1 is valid");
        assert_eq!(r.key.sensor, Sensor::Pressure);
        assert_eq!((r.event_time, r.seq, r.value), (EventTime(1000), 7, 12.5));
        assert_eq!(r.quality, Quality::Good);
        let r = decode(V2.as_bytes(), false).expect("v2 is valid");
        assert_eq!(
            (r.key.sensor, r.value, r.schema_version),
            (Sensor::Flow, 1.0, 2)
        );
    }

    #[test]
    fn framing_and_text_rules() {
        assert_eq!(decode(b"{}", true).err(), Some(Reason::LineTooLong));
        assert_eq!(
            decode(b"{\"a\":\"\xff\"}", false).err(),
            Some(Reason::InvalidUtf8)
        );
        for bad in [
            "",
            "   ",
            "[]",
            "1",
            "{",
            "{} {}",
            r#"{"value":NaN}"#,
            r#"{"x":1e400}"#,
        ] {
            assert_eq!(reason(bad), Some(Reason::MalformedJson), "{bad:?}");
        }
        assert_eq!(
            reason(&format!(" \t{V1}\r ")),
            None,
            "JSON whitespace is allowed"
        );
    }

    #[test]
    fn version_rules() {
        assert_eq!(
            reason(&with(V1, r#""schema_version":1"#, r#""schema_version":3"#)),
            Some(Reason::UnsupportedSchemaVersion)
        );
        assert_eq!(
            reason(&with(
                V1,
                r#""schema_version":1"#,
                r#""schema_version":1.0"#
            )),
            Some(Reason::UnsupportedSchemaVersion)
        );
        assert_eq!(
            reason(&with(
                V1,
                r#""schema_version":1"#,
                r#""schema_version":"1""#
            )),
            Some(Reason::UnsupportedSchemaVersion)
        );
    }

    #[test]
    fn schema_mismatch_cases() {
        let cases = [
            with(V1, r#""seq":7"#, r#""seq":"7""#),
            with(V1, r#""seq":7"#, r#""seq":7.0"#),
            with(V1, r#""seq":7"#, r#""seq":-1"#),
            with(V1, r#""seq":7"#, r#""seq":18446744073709551616"#),
            with(V1, r#""ts_ms":1000"#, r#""ts_ms":1e3"#),
            with(V1, r#""value":12.5"#, r#""value":null"#),
            with(V1, r#""value":12.5"#, r#""value":true"#),
            with(V1, r#","gateway_id":"g1""#, ""),
            // Version 2 needs its own time field; the v1 name is ignored.
            with(V2, r#""event_time_ms":1000"#, r#""ts_ms":1000"#),
            with(V2, r#""unit":"l_min","#, ""),
            with(
                V2,
                r#""unit":"l_min""#,
                r#""unit":"l_min","quality":"great""#,
            ),
            with(V2, r#""unit":"l_min""#, r#""unit":"l_min","quality":null"#),
        ];
        for line in &cases {
            assert_eq!(reason(line), Some(Reason::SchemaMismatch), "{line}");
        }
    }

    #[test]
    fn integer_edge_cases_follow_the_spec() {
        let r = decode(with(V1, r#""seq":7"#, r#""seq":-0"#).as_bytes(), false);
        assert_eq!(r.map(|r| r.seq), Ok(0));
        let r = decode(
            with(V1, r#""seq":7"#, r#""seq":18446744073709551615"#).as_bytes(),
            false,
        );
        assert_eq!(r.map(|r| r.seq), Ok(u64::MAX));
    }

    #[test]
    fn repeated_keys_keep_the_last_value() {
        let line = with(V1, r#""seq":7"#, r#""seq":"oops","seq":8"#);
        assert_eq!(decode(line.as_bytes(), false).map(|r| r.seq), Ok(8));
    }

    #[test]
    fn content_rules_in_precedence_order() {
        assert_eq!(
            reason(&with(V1, r#""device_id":"d1""#, r#""device_id":"""#)),
            Some(Reason::EmptyDeviceId)
        );
        assert_eq!(
            reason(&with(
                V1,
                r#""sensor":"pressure""#,
                r#""sensor":"Pressure""#
            )),
            Some(Reason::UnknownSensor)
        );
        assert_eq!(
            reason(&with(V2, r#""unit":"l_min""#, r#""unit":"bar""#)),
            Some(Reason::UnitMismatch)
        );
        assert_eq!(
            reason(&with(V1, r#""value":12.5"#, r#""value":400.0001"#)),
            Some(Reason::OutOfRange)
        );
        assert_eq!(reason(&with(V1, r#""value":12.5"#, r#""value":400"#)), None);
        assert_eq!(
            reason(&with(V1, r#""ts_ms":1000"#, r#""ts_ms":-1"#)),
            Some(Reason::TimestampOutOfRange)
        );
        assert_eq!(
            reason(&with(V1, r#""ts_ms":1000"#, r#""ts_ms":4102444800001"#)),
            Some(Reason::TimestampOutOfRange)
        );
        // An empty device id is reported before an unknown sensor.
        let both = with(&with(V1, r#""d1""#, r#""""#), "pressure", "humidity");
        assert_eq!(reason(&both), Some(Reason::EmptyDeviceId));
    }

    #[test]
    fn overflow_is_malformed_wherever_it_occurs() {
        let huge_integer = format!("1{}", "0".repeat(400));
        let cases = [
            with(
                V1,
                r#""gateway_id":"g1""#,
                r#""gateway_id":"g1","x":[1,{"y":-2e308}]"#,
            ),
            with(V1, r#""seq":7"#, &format!(r#""seq":{huge_integer}"#)),
            // The overflowing copy is discarded by "last wins", but still counts.
            with(V1, r#""value":12.5"#, r#""value":1e400,"value":12.5"#),
        ];
        for line in &cases {
            assert_eq!(reason(line), Some(Reason::MalformedJson), "{line}");
        }
        // Underflow is not overflow, and numbers inside strings are just text.
        let fine = with(
            V1,
            r#""gateway_id":"g1""#,
            r#""gateway_id":"1e400","x":1e-400"#,
        );
        assert_eq!(reason(&fine), None);
        let escaped = with(V1, r#""gateway_id":"g1""#, r#""gateway_id":"a\"1e400""#);
        assert_eq!(reason(&escaped), None);
    }

    #[test]
    fn nesting_limit_is_127_levels() {
        let nested = |levels: usize| {
            let inner = format!("{}{}", "[".repeat(levels - 1), "]".repeat(levels - 1));
            with(
                V1,
                r#""gateway_id":"g1""#,
                &format!(r#""gateway_id":"g1","deep":{inner}"#),
            )
        };
        assert_eq!(reason(&nested(127)), None);
        assert_eq!(reason(&nested(128)), Some(Reason::MalformedJson));
    }

    #[test]
    fn a_byte_order_mark_is_malformed() {
        assert_eq!(
            reason(&format!("\u{feff}{V1}")),
            Some(Reason::MalformedJson)
        );
    }

    #[test]
    fn unpaired_surrogate_escapes_are_malformed() {
        assert_eq!(
            reason(&with(V1, r#""device_id":"d1""#, r#""device_id":"\ud800""#)),
            Some(Reason::MalformedJson)
        );
    }

    #[test]
    fn reasons_are_in_precedence_order() {
        for (i, r) in Reason::ALL.iter().enumerate() {
            assert_eq!(r.index(), i);
        }
    }
}
