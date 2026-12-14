use serde_json::{Map, Value};
use std::fmt;

/// Canonical JSON used by this v1 implementation: sorted object keys, no
/// whitespace, arrays in order, UTF-8 strings, integers only. Floating point
/// is rejected because the protocol does not yet pin a cross-language number
/// format. This is intentionally explicit and covered by fixed vectors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CanonicalError {
    FloatsUnsupported,
    NonFiniteNumber,
    NestedTooDeep,
    Serialize(String),
}

impl fmt::Display for CanonicalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FloatsUnsupported => f.write_str("floating point numbers are not canonical"),
            Self::NonFiniteNumber => f.write_str("non-finite number"),
            Self::NestedTooDeep => f.write_str("json nesting is too deep"),
            Self::Serialize(detail) => write!(f, "json serialization failed: {detail}"),
        }
    }
}

impl std::error::Error for CanonicalError {}

pub fn canonical_json(value: &Value) -> Result<String, CanonicalError> {
    let mut out = String::new();
    write_value(value, &mut out, 0)?;
    Ok(out)
}

fn write_value(value: &Value, out: &mut String, depth: usize) -> Result<(), CanonicalError> {
    if depth > 128 {
        return Err(CanonicalError::NestedTooDeep);
    }
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                out.push_str(&value.to_string());
            } else if let Some(value) = number.as_u64() {
                out.push_str(&value.to_string());
            } else {
                return Err(CanonicalError::FloatsUnsupported);
            }
        }
        Value::String(text) => {
            let encoded = serde_json::to_string(text)
                .map_err(|error| CanonicalError::Serialize(error.to_string()))?;
            out.push_str(&encoded);
        }
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_value(item, out, depth + 1)?;
            }
            out.push(']');
        }
        Value::Object(map) => write_object(map, out, depth)?,
    }
    Ok(())
}

fn write_object(
    map: &Map<String, Value>,
    out: &mut String,
    depth: usize,
) -> Result<(), CanonicalError> {
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort_unstable();
    out.push('{');
    for (index, key) in keys.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        let encoded = serde_json::to_string(key)
            .map_err(|error| CanonicalError::Serialize(error.to_string()))?;
        out.push_str(&encoded);
        out.push(':');
        write_value(&map[*key], out, depth + 1)?;
    }
    out.push('}');
    Ok(())
}

/// Remove one top-level field, as required before verifying signatures that
/// live inside the signed object.
pub fn without_field(value: &Value, field: &str) -> Value {
    let mut clone = value.clone();
    if let Value::Object(map) = &mut clone {
        map.remove(field);
    }
    clone
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn sorts_keys_and_preserves_array_order() {
        let value = json!({"b": 2, "a": [1, {"z": true, "y": null}], "c": "x\ny"});
        assert_eq!(
            canonical_json(&value).unwrap(),
            r#"{"a":[1,{"y":null,"z":true}],"b":2,"c":"x\ny"}"#
        );
    }

    #[test]
    fn rejects_floats_instead_of_guessing() {
        let value = json!({"temperature": 1.5});
        assert_eq!(
            canonical_json(&value),
            Err(CanonicalError::FloatsUnsupported)
        );
    }

    #[test]
    fn removes_only_top_level_signature() {
        let value = json!({"a": 1, "sig": "deadbeef", "nested": {"sig": "keep"}});
        assert_eq!(
            canonical_json(&without_field(&value, "sig")).unwrap(),
            r#"{"a":1,"nested":{"sig":"keep"}}"#
        );
    }
}
