//! JSON messages as Kafka Connect's `JsonConverter` writes them with `schemas.enable`: each key
//! and value `{"schema": …, "payload": …}`. A message without its schema can't be typed without
//! guessing, which the source refuses (KS-P3).

use std::collections::BTreeMap;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use serde_json::Value;

use super::connect::{ConnectField, ConnectSchema, ConnectType, Datum};
use super::{ChangeMessage, DecodeError, DecodeOptions, malformed, message};

/// A JSON message's key and value (`None`: a null, a tombstone's value) read back.
///
/// # Errors
/// [`DecodeError::Malformed`] for bytes that aren't a `JsonConverter` message with its schema;
/// [`DecodeError::Value`] for a value its schema doesn't describe.
pub fn json_message(
    key: Option<&[u8]>,
    value: Option<&[u8]>,
    opts: &DecodeOptions,
) -> Result<ChangeMessage, DecodeError> {
    let (ks, kd) = side(key, "key")?.unzip();
    let (vs, vd) = side(value, "value")?.unzip();
    // A JSON message carries its own schemas: no plan to share with the next.
    message(ks.as_ref().zip(kd), vs.as_ref().zip(vd), opts, None)
}

/// The schema of a JSON message's key (`key`), its payload unread: what names the table's
/// identifier. `None` for a null key, or one whose schema and payload are both null.
///
/// # Errors
/// [`DecodeError::Malformed`] for bytes that aren't a `JsonConverter` message with its schema.
pub fn json_key_schema(key: &[u8]) -> Result<Option<ConnectSchema>, DecodeError> {
    split(key, "key")?
        .map(|(schema, _)| connect_schema(&schema))
        .transpose()
}

/// A side's `schema` and `payload`; `None` for a null, or a null schema with a null payload.
fn split(bytes: &[u8], what: &str) -> Result<Option<(Value, Value)>, DecodeError> {
    let v: Value = serde_json::from_slice(bytes)
        .map_err(|e| DecodeError::Malformed(format!("the {what} isn't JSON: {e}")))?;
    if v.is_null() {
        return Ok(None);
    }
    let no_schema = || {
        DecodeError::Malformed(format!(
            "the {what} has no schema: a JSON topic needs its messages' schemas (JsonConverter's schemas.enable)"
        ))
    };
    let Value::Object(mut o) = v else {
        return Err(no_schema());
    };
    let (Some(schema), Some(payload)) = (o.remove("schema"), o.remove("payload")) else {
        return Err(no_schema());
    };
    if schema.is_null() {
        return if payload.is_null() {
            Ok(None)
        } else {
            Err(no_schema())
        };
    }
    Ok(Some((schema, payload)))
}

fn side(bytes: Option<&[u8]>, what: &str) -> Result<Option<(ConnectSchema, Datum)>, DecodeError> {
    let Some(bytes) = bytes else { return Ok(None) };
    let Some((schema, payload)) = split(bytes, what)? else {
        return Ok(None);
    };
    let schema = connect_schema(&schema)?;
    if payload.is_null() {
        return Ok(None);
    }
    let datum = datum(&schema, payload, "")?;
    Ok(Some((schema, datum)))
}

/// A `JsonConverter` schema (a message's `schema`) as Kafka Connect's.
///
/// # Errors
/// [`DecodeError::Malformed`] for one that isn't a `JsonConverter` schema.
pub fn json_schema(v: &Value) -> Result<ConnectSchema, DecodeError> {
    connect_schema(v)
}

/// A `JsonConverter` schema.
pub(crate) fn connect_schema(v: &Value) -> Result<ConnectSchema, DecodeError> {
    let o = v
        .as_object()
        .ok_or_else(|| malformed("a JsonConverter schema that isn't an object"))?;
    let kind = match o.get("type").and_then(Value::as_str) {
        Some("int8") => ConnectType::Int8,
        Some("int16") => ConnectType::Int16,
        Some("int32") => ConnectType::Int32,
        Some("int64") => ConnectType::Int64,
        Some("float") => ConnectType::Float32,
        Some("double") => ConnectType::Float64,
        Some("boolean") => ConnectType::Boolean,
        Some("string") => ConnectType::String,
        Some("bytes") => ConnectType::Bytes,
        Some("array") => ConnectType::Array(Box::new(connect_schema(
            o.get("items")
                .ok_or_else(|| malformed("an array schema without items"))?,
        )?)),
        Some("map") => ConnectType::Map(
            Box::new(connect_schema(
                o.get("keys")
                    .ok_or_else(|| malformed("a map schema without keys"))?,
            )?),
            Box::new(connect_schema(
                o.get("values")
                    .ok_or_else(|| malformed("a map schema without values"))?,
            )?),
        ),
        Some("struct") => ConnectType::Struct(
            o.get("fields")
                .and_then(Value::as_array)
                .ok_or_else(|| malformed("a struct schema without fields"))?
                .iter()
                .map(|f| {
                    let name = f
                        .get("field")
                        .and_then(Value::as_str)
                        .ok_or_else(|| malformed("a struct field without its name"))?;
                    Ok(ConnectField {
                        name: name.to_owned(),
                        schema: connect_schema(f)?,
                    })
                })
                .collect::<Result<_, DecodeError>>()?,
        ),
        other => {
            return Err(DecodeError::Malformed(format!(
                "a JsonConverter type {other:?}"
            )));
        }
    };
    let parameters = o
        .get("parameters")
        .and_then(Value::as_object)
        .map(|p| {
            p.iter()
                .filter_map(|(k, v)| v.as_str().map(|v| (k.clone(), v.to_owned())))
                .collect()
        })
        .unwrap_or_else(BTreeMap::new);
    let mut schema = ConnectSchema {
        kind,
        optional: o.get("optional").and_then(Value::as_bool).unwrap_or(false),
        name: o.get("name").and_then(Value::as_str).map(str::to_owned),
        parameters,
        default: None,
    };
    if let Some(default) = o.get("default").filter(|d| !d.is_null()) {
        schema.default = Some(datum(&schema, default.clone(), "default")?);
    }
    Ok(schema)
}

/// `v` as `s` describes it.
fn datum(s: &ConnectSchema, v: Value, at: &str) -> Result<Datum, DecodeError> {
    // The text is built only when a value doesn't fit: not at every node of every message.
    let wrong = |v: &Value| DecodeError::Malformed(format!("{at}: {v} doesn't fit its schema"));
    if v.is_null() {
        return Ok(Datum::Null);
    }
    Ok(match &s.kind {
        ConnectType::Int8 | ConnectType::Int16 | ConnectType::Int32 | ConnectType::Int64 => {
            Datum::Int(v.as_i64().ok_or_else(|| wrong(&v))?)
        }
        ConnectType::Float32 | ConnectType::Float64 => {
            let f = match &v {
                Value::Number(n) => n.as_f64().ok_or_else(|| wrong(&v))?,
                Value::String(t) => match t.as_str() {
                    "NaN" => f64::NAN,
                    "Infinity" => f64::INFINITY,
                    "-Infinity" => f64::NEG_INFINITY,
                    _ => return Err(wrong(&v)),
                },
                _ => return Err(wrong(&v)),
            };
            if s.kind == ConnectType::Float32 {
                // The number's own f32: its shortest form parsed as an f32.
                #[expect(clippy::cast_possible_truncation, reason = "a float32's value")]
                let f32v = match &v {
                    Value::Number(n) => n.to_string().parse::<f32>().unwrap_or(f as f32),
                    _ => f as f32,
                };
                Datum::Float32(f32v)
            } else {
                Datum::Float64(f)
            }
        }
        ConnectType::Boolean => Datum::Bool(v.as_bool().ok_or_else(|| wrong(&v))?),
        ConnectType::String => match v {
            Value::String(t) => Datum::String(t),
            other => return Err(wrong(&other)),
        },
        ConnectType::Bytes => Datum::Bytes(
            B64.decode(v.as_str().ok_or_else(|| wrong(&v))?)
                .map_err(|e| DecodeError::Malformed(format!("{at}: not base64: {e}")))?,
        ),
        ConnectType::Array(items) => match v {
            Value::Array(a) => Datum::Array(
                a.into_iter()
                    .map(|x| datum(items, x, at))
                    .collect::<Result<_, _>>()?,
            ),
            other => return Err(wrong(&other)),
        },
        ConnectType::Map(k, val) => match v {
            // JsonConverter writes a map with string keys as an object, any other as pairs.
            Value::Object(o) => Datum::Map(
                o.into_iter()
                    .map(|(key, x)| Ok((datum(k, Value::String(key), at)?, datum(val, x, at)?)))
                    .collect::<Result<_, DecodeError>>()?,
            ),
            Value::Array(pairs) => Datum::Map(
                pairs
                    .into_iter()
                    .map(|p| match p {
                        Value::Array(mut kv) if kv.len() == 2 => {
                            let x = kv.pop().expect("two");
                            let key = kv.pop().expect("two");
                            Ok((datum(k, key, at)?, datum(val, x, at)?))
                        }
                        other => Err(wrong(&other)),
                    })
                    .collect::<Result<_, DecodeError>>()?,
            ),
            other => return Err(wrong(&other)),
        },
        ConnectType::Struct(fields) => match v {
            Value::Object(mut o) => Datum::Struct(
                fields
                    .iter()
                    .map(|f| {
                        let at = if at.is_empty() {
                            f.name.clone()
                        } else {
                            format!("{at}.{}", f.name)
                        };
                        match o.remove(&f.name) {
                            Some(x) => datum(&f.schema, x, &at),
                            // A field the message leaves out: its default, else null if it is
                            // optional.
                            None => match &f.schema.default {
                                Some(d) => Ok(d.clone()),
                                None if f.schema.optional => Ok(Datum::Null),
                                None => Err(DecodeError::Malformed(format!(
                                    "{at}: a required field is missing"
                                ))),
                            },
                        }
                    })
                    .collect::<Result<_, _>>()?,
            ),
            other => return Err(wrong(&other)),
        },
    })
}
