//! JSON form of dora's per-message metadata.

use chrono::SecondsFormat;
use dora_message::metadata::{Metadata, Parameter};
use serde_json::{Map, Value, json};

/// `hlc` is the exact send time (raw NTP64) and the id of the sending clock;
/// `p` holds the user-defined parameters, each as `{type: value}`.
pub fn to_json(metadata: &Metadata) -> Value {
    let parameters: Map<String, Value> = metadata
        .parameters
        .iter()
        .map(|(name, parameter)| (name.clone(), parameter_to_json(parameter)))
        .collect();
    let timestamp = metadata.timestamp();
    json!({
        "v": metadata.metadata_version(),
        "hlc": [timestamp.get_time().as_u64(), timestamp.get_id().to_string()],
        "p": parameters,
    })
}

/// Send time in nanoseconds since the Unix epoch.
pub fn publish_nanos(metadata: &Metadata) -> u64 {
    metadata.timestamp().get_time().to_duration().as_nanos() as u64
}

/// The parameter `name` as a time in nanoseconds since the Unix epoch, if it is one.
pub fn stamp_nanos(metadata: &Metadata, name: &str) -> Option<i64> {
    match metadata.parameters.get(name)? {
        Parameter::Integer(v) => Some(*v),
        Parameter::Timestamp(v) => v.timestamp_nanos_opt(),
        _ => None,
    }
}

fn parameter_to_json(parameter: &Parameter) -> Value {
    match parameter {
        Parameter::Bool(v) => json!({ "bool": v }),
        Parameter::Integer(v) => json!({ "int": v }),
        Parameter::String(v) => json!({ "string": v }),
        Parameter::ListInt(v) => json!({ "int_list": v }),
        Parameter::Float(v) => json!({ "float": float_to_json(*v) }),
        Parameter::ListFloat(v) => {
            json!({ "float_list": v.iter().map(|f| float_to_json(*f)).collect::<Vec<_>>() })
        }
        Parameter::ListString(v) => json!({ "string_list": v }),
        Parameter::Timestamp(v) => {
            json!({ "datetime": v.to_rfc3339_opts(SecondsFormat::Nanos, true) })
        }
    }
}

/// JSON cannot represent NaN and infinities, so those are stored as their bits.
fn float_to_json(value: f64) -> Value {
    if value.is_finite() {
        json!(value)
    } else {
        json!(format!("bits:{:016x}", value.to_bits()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dora_message::uhlc;

    #[test]
    fn a_stamp_is_an_integer_or_a_datetime() {
        let mut metadata = Metadata::new(uhlc::HLC::default().new_timestamp());
        let when = chrono::DateTime::from_timestamp(1, 5).unwrap();
        metadata
            .parameters
            .insert("int".into(), Parameter::Integer(7));
        metadata
            .parameters
            .insert("time".into(), Parameter::Timestamp(when));
        metadata
            .parameters
            .insert("text".into(), Parameter::String("7".into()));

        assert_eq!(stamp_nanos(&metadata, "int"), Some(7));
        assert_eq!(stamp_nanos(&metadata, "time"), Some(1_000_000_005));
        assert_eq!(stamp_nanos(&metadata, "text"), None);
        assert_eq!(stamp_nanos(&metadata, "missing"), None);
    }

    #[test]
    fn parameters_keep_their_type() {
        let when = chrono::DateTime::from_timestamp(1, 5).unwrap();
        let cases = [
            (Parameter::Bool(true), json!({ "bool": true })),
            (Parameter::Integer(i64::MAX), json!({ "int": i64::MAX })),
            (Parameter::String("a".into()), json!({ "string": "a" })),
            (
                Parameter::ListInt(vec![1, -1]),
                json!({ "int_list": [1, -1] }),
            ),
            (Parameter::Float(2.0), json!({ "float": 2.0 })),
            (
                Parameter::ListFloat(vec![0.1, f64::INFINITY]),
                json!({ "float_list": [0.1, "bits:7ff0000000000000"] }),
            ),
            (
                Parameter::ListString(vec!["".into()]),
                json!({ "string_list": [""] }),
            ),
            (
                Parameter::Timestamp(when),
                json!({ "datetime": "1970-01-01T00:00:01.000000005Z" }),
            ),
        ];
        for (parameter, expected) in cases {
            assert_eq!(parameter_to_json(&parameter), expected);
        }
    }
}
