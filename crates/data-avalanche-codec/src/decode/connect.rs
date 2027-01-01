//! Kafka Connect schemas, the one model the three converters' schemas are read into, and how a
//! Connect column becomes a pipeline column (`Type_Mapping.md`, Hop 1 for a Kafka source).

use std::collections::BTreeMap;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use data_avalanche_core::{
    ColumnSchema, ColumnValue, ColumnValueType, Decimal, LogicalType, MAX_DECIMAL_PRECISION,
    canonical_logical, conversion, date_text, hop2_compatible, time_text, timestamp_text,
};

use super::{DecodeError, DecodeOptions, NumericOverflow};
use crate::debezium::UNAVAILABLE_UUID;

/// The scales a `VariableScaleDecimal` may have: PostgreSQL's `numeric` limits (131072 digits
/// before the point, 16383 after), the widest of Debezium's sources. A message's own scale pads
/// the text with that many zeros, so another is refused before it is written.
const SCALES: std::ops::RangeInclusive<i64> = -131_072..=16_383;

/// Debezium's placeholder for a value the source didn't send (unchanged TOAST).
pub const UNAVAILABLE: &str = "__debezium_unavailable_value";

/// A Kafka Connect schema: its type, whether it is optional, its semantic name and parameters.
#[derive(Debug, Clone, PartialEq)]
pub struct ConnectSchema {
    pub kind: ConnectType,
    pub optional: bool,
    /// The semantic name (`io.debezium.time.Date`, `org.apache.kafka.connect.data.Decimal`), or a
    /// struct's record name.
    pub name: Option<String>,
    pub parameters: BTreeMap<String, String>,
    /// The schema's default, which stands for a field missing from a message.
    pub default: Option<Datum>,
}

/// A Connect type. A struct's fields are in order.
#[derive(Debug, Clone, PartialEq)]
pub enum ConnectType {
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Boolean,
    String,
    Bytes,
    Array(Box<ConnectSchema>),
    Map(Box<ConnectSchema>, Box<ConnectSchema>),
    Struct(Vec<ConnectField>),
}

/// A struct's field.
#[derive(Debug, Clone, PartialEq)]
pub struct ConnectField {
    pub name: String,
    pub schema: ConnectSchema,
}

impl ConnectSchema {
    pub fn new(kind: ConnectType) -> Self {
        Self {
            kind,
            optional: false,
            name: None,
            parameters: BTreeMap::new(),
            default: None,
        }
    }

    /// A struct's fields; none for another type.
    pub fn fields(&self) -> &[ConnectField] {
        match &self.kind {
            ConnectType::Struct(f) => f,
            _ => &[],
        }
    }

    /// The field named `name`, and its index.
    pub fn field(&self, name: &str) -> Option<(usize, &ConnectField)> {
        self.fields()
            .iter()
            .enumerate()
            .find(|(_, f)| f.name == name)
    }
}

/// A value as a converter wrote it, before the column's type gives it a meaning. A struct's
/// values are in its fields' order.
#[derive(Debug, Clone, PartialEq)]
pub enum Datum {
    Null,
    Bool(bool),
    Int(i64),
    Float32(f32),
    Float64(f64),
    String(String),
    Bytes(Vec<u8>),
    Array(Vec<Datum>),
    Map(Vec<(Datum, Datum)>),
    Struct(Vec<Datum>),
}

/// How a column's datums become values.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Conv {
    Bool,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Text,
    Bytes,
    /// Connect's `Decimal`: the unscaled value's two's complement.
    Decimal {
        precision: u8,
        scale: i8,
    },
    /// A `Decimal` beyond 38 digits, under `numeric_overflow_action: string`: its text.
    DecimalText {
        scale: i8,
    },
    /// Debezium's `VariableScaleDecimal` (`{scale, value}`): its text. The indexes are those of
    /// its `scale` and `value` fields.
    VariableDecimal {
        scale: usize,
        value: usize,
    },
    Date,
    /// A time of day or an interval, in milliseconds, microseconds or nanoseconds.
    Time(i64),
    /// A wall-clock timestamp, in units of `1/(n)` seconds: 1_000 ms, 1_000_000 µs, 1e9 ns.
    Timestamp(i64),
    /// `ZonedTimestamp`: ISO text with an offset.
    Zoned,
    Uuid,
    Json,
    /// A struct or a map: the value as a JSON object.
    JsonOf(ConnectSchema),
    Array(Box<Conv>),
    /// A `column_type_overrides` conversion of the column's value (`ColumnValue::convert`).
    Convert {
        from: Box<Conv>,
        to: ColumnValueType,
    },
    /// A `column_type_overrides: string`: the value's text.
    AsText(Box<Conv>),
}

/// The pipeline column a Connect field becomes, and how its values convert.
pub(crate) fn column(
    name: &str,
    s: &ConnectSchema,
    opts: &DecodeOptions,
) -> Result<(ColumnSchema, Conv), DecodeError> {
    let (t, conv, source_type) = column_type(name, s, opts, 0)?;
    let (t, logical, conv) = match opts.column_types.get(name) {
        None => (t.clone(), canonical_logical(&t), conv),
        Some(LogicalType::String) => {
            if t == ColumnValueType::Bytes
                || t == ColumnValueType::Array(Box::new(ColumnValueType::Bytes))
            {
                return Err(DecodeError::Value {
                    column: name.to_owned(),
                    detail: "column_type_overrides string: a byte column has no text form".into(),
                });
            }
            (
                ColumnValueType::Text,
                LogicalType::String,
                Conv::AsText(Box::new(conv)),
            )
        }
        Some(l) if hop2_compatible(&t, l) => (t, l.clone(), conv),
        Some(l) => match conversion(&t, l) {
            Some(to) => (
                to.clone(),
                l.clone(),
                Conv::Convert {
                    from: Box::new(conv),
                    to,
                },
            ),
            None => {
                return Err(DecodeError::Value {
                    column: name.to_owned(),
                    detail: format!(
                        "column_type_overrides {l} doesn't fit values of {t:?}; use string, a compatible type or a lossless conversion"
                    ),
                });
            }
        },
    };
    let mut c = ColumnSchema::new(name, t, &source_type);
    c.logical = logical;
    c.nullable = s.optional;
    Ok((c, conv))
}

/// A value's text, for `column_type_overrides: string`.
fn text_of(v: ColumnValue) -> ColumnValue {
    use ColumnValue as C;
    let t = match v {
        C::Null | C::Unchanged | C::Text(_) => return v,
        C::Bool(b) => b.to_string(),
        C::Int16(i) => i.to_string(),
        C::Int32(i) => i.to_string(),
        C::Int64(i) => i.to_string(),
        C::UInt64(i) => i.to_string(),
        C::Float32(f) => f.to_string(),
        C::Float64(f) => f.to_string(),
        C::Numeric(d) => d.to_string(),
        C::Date(d) => date_text(d.into()),
        C::Time(t) => time_text(t),
        C::Timestamp { micros, with_tz } => {
            let t = timestamp_text(micros, 'T');
            if with_tz { format!("{t}Z") } else { t }
        }
        C::Uuid(u) => u.to_string(),
        C::Json(j) => j.to_string(),
        C::Array { values, .. } => json_text(values).to_string(),
        C::Bytes(b) => B64.encode(b),
    };
    C::Text(t)
}

/// A list's text: its JSON array, numbers and booleans as JSON's, every other value its text.
fn json_text(values: Vec<ColumnValue>) -> serde_json::Value {
    use ColumnValue as C;
    use serde_json::Value as J;
    J::Array(
        values
            .into_iter()
            .map(|v| match v {
                C::Null | C::Unchanged => J::Null,
                C::Bool(b) => J::Bool(b),
                C::Int16(i) => i.into(),
                C::Int32(i) => i.into(),
                C::Int64(i) => i.into(),
                C::Float32(f) => {
                    serde_json::Number::from_f64(widened(f)).map_or(J::Null, J::Number)
                }
                C::Float64(f) => serde_json::Number::from_f64(f).map_or(J::Null, J::Number),
                C::Array { values, .. } => json_text(values),
                C::Json(j) => j,
                other => match text_of(other) {
                    C::Text(t) => J::String(t),
                    _ => J::Null,
                },
            })
            .collect(),
    )
}

fn column_type(
    column: &str,
    s: &ConnectSchema,
    opts: &DecodeOptions,
    depth: usize,
) -> Result<(ColumnValueType, Conv, String), DecodeError> {
    use ColumnValueType as V;
    let semantic = s.name.as_deref().unwrap_or("");
    let base = base_name(&s.kind);
    let source_type = if semantic.is_empty() {
        base.to_owned()
    } else {
        semantic.to_owned()
    };
    let out = |t, c| Ok((t, c, source_type.clone()));
    match (semantic, &s.kind) {
        ("org.apache.kafka.connect.data.Decimal", ConnectType::Bytes) => {
            let scale = param(s, "scale").unwrap_or(0);
            let precision = param(s, "connect.decimal.precision")
                .or_else(|| param(s, "precision"))
                .unwrap_or(i64::from(MAX_DECIMAL_PRECISION));
            let scale = i8::try_from(scale).map_err(|_| value(column, "a decimal's scale"))?;
            if precision <= 0 {
                return Err(DecodeError::Malformed(format!(
                    "column {column:?}: a decimal's precision {precision}"
                )));
            }
            if precision > i64::from(MAX_DECIMAL_PRECISION) {
                return match opts.numeric_overflow {
                    NumericOverflow::String => out(V::Text, Conv::DecimalText { scale }),
                    NumericOverflow::Error => Err(DecodeError::Overflow {
                        column: column.to_owned(),
                    }),
                };
            }
            let precision = u8::try_from(precision).expect("at most 38");
            out(
                V::Numeric { precision, scale },
                Conv::Decimal { precision, scale },
            )
        }
        ("io.debezium.data.VariableScaleDecimal", ConnectType::Struct(fields)) => {
            let at = |n: &str| fields.iter().position(|f| f.name == n);
            let (Some(scale), Some(value)) = (at("scale"), at("value")) else {
                return Err(DecodeError::Malformed(format!(
                    "column {column:?}: a VariableScaleDecimal without its scale and value"
                )));
            };
            out(V::Text, Conv::VariableDecimal { scale, value })
        }
        ("io.debezium.time.Date" | "org.apache.kafka.connect.data.Date", ConnectType::Int32) => {
            out(V::Date, Conv::Date)
        }
        ("io.debezium.time.Time" | "org.apache.kafka.connect.data.Time", ConnectType::Int32) => {
            out(V::Time, Conv::Time(1_000))
        }
        ("io.debezium.time.MicroTime", ConnectType::Int64) => out(V::Time, Conv::Time(1)),
        ("io.debezium.time.NanoTime", ConnectType::Int64) => out(V::Time, Conv::Time(-1_000)),
        (
            "io.debezium.time.Timestamp" | "org.apache.kafka.connect.data.Timestamp",
            ConnectType::Int64,
        ) => out(V::Timestamp { with_tz: false }, Conv::Timestamp(1_000)),
        ("io.debezium.time.MicroTimestamp", ConnectType::Int64) => {
            out(V::Timestamp { with_tz: false }, Conv::Timestamp(1))
        }
        ("io.debezium.time.NanoTimestamp", ConnectType::Int64) => {
            out(V::Timestamp { with_tz: false }, Conv::Timestamp(-1_000))
        }
        ("io.debezium.time.ZonedTimestamp", ConnectType::String) => {
            out(V::Timestamp { with_tz: true }, Conv::Zoned)
        }
        ("io.debezium.data.Uuid", ConnectType::String) => out(V::Uuid, Conv::Uuid),
        ("io.debezium.data.Json", ConnectType::String) => out(V::Json, Conv::Json),
        (_, ConnectType::Int8 | ConnectType::Int16) => out(V::Int16, Conv::Int16),
        (_, ConnectType::Int32) => out(V::Int32, Conv::Int32),
        (_, ConnectType::Int64) => out(V::Int64, Conv::Int64),
        (_, ConnectType::Float32) => out(V::Float32, Conv::Float32),
        (_, ConnectType::Float64) => out(V::Float64, Conv::Float64),
        (_, ConnectType::Boolean) => out(V::Bool, Conv::Bool),
        (_, ConnectType::String) => out(V::Text, Conv::Text),
        (_, ConnectType::Bytes) => out(V::Bytes, Conv::Bytes),
        (_, ConnectType::Array(items)) if depth == 0 => {
            let (t, c, inner) = column_type(column, items, opts, depth + 1)?;
            match t {
                V::Array(_) | V::Json => out(V::Json, Conv::JsonOf(s.clone())),
                t => Ok((
                    V::Array(Box::new(t)),
                    Conv::Array(Box::new(c)),
                    format!("array<{inner}>"),
                )),
            }
        }
        (_, ConnectType::Array(_) | ConnectType::Map(..) | ConnectType::Struct(_)) => {
            out(V::Json, Conv::JsonOf(s.clone()))
        }
    }
}

fn base_name(k: &ConnectType) -> &'static str {
    match k {
        ConnectType::Int8 => "int8",
        ConnectType::Int16 => "int16",
        ConnectType::Int32 => "int32",
        ConnectType::Int64 => "int64",
        ConnectType::Float32 => "float32",
        ConnectType::Float64 => "float64",
        ConnectType::Boolean => "boolean",
        ConnectType::String => "string",
        ConnectType::Bytes => "bytes",
        ConnectType::Array(_) => "array",
        ConnectType::Map(..) => "map",
        ConnectType::Struct(_) => "struct",
    }
}

fn param(s: &ConnectSchema, key: &str) -> Option<i64> {
    s.parameters.get(key).and_then(|v| v.parse().ok())
}

fn value(column: &str, what: &str) -> DecodeError {
    DecodeError::Value {
        column: column.to_owned(),
        detail: format!("{what} doesn't fit"),
    }
}

/// `d` as the column's value; Debezium's placeholder is [`ColumnValue::Unchanged`].
pub(crate) fn convert(column: &str, conv: &Conv, d: Datum) -> Result<ColumnValue, DecodeError> {
    if unavailable(conv, &d) {
        return Ok(ColumnValue::Unchanged);
    }
    cell(column, conv, d)
}

/// Whether `d` is Debezium's placeholder in the column type's own form (`Type_Mapping.md`'s
/// unchanged TOAST): a text form of it ([`placeholder`]); its bytes; an `hstore`'s map of one pair
/// of it; a one-element list of a text form, its bytes or its UUID; the bytes as numbers. A
/// Protobuf column has no semantic type, so a text form counts in any text column.
fn unavailable(conv: &Conv, d: &Datum) -> bool {
    match (conv, d) {
        (Conv::Convert { from: inner, .. } | Conv::AsText(inner), d) => unavailable(inner, d),
        (Conv::Text | Conv::Json, Datum::String(s)) => placeholder(s),
        (Conv::Bytes, Datum::Bytes(b)) => b == UNAVAILABLE.as_bytes(),
        (Conv::JsonOf(_), Datum::Map(pairs)) => match pairs.as_slice() {
            [(Datum::String(k), Datum::String(v))] => k == UNAVAILABLE && v == UNAVAILABLE,
            _ => false,
        },
        // A list of `json` or `jsonb`.
        (Conv::JsonOf(_), Datum::Array(items)) => {
            matches!(items.as_slice(), [Datum::String(s)] if placeholder(s))
        }
        (Conv::Array(_), Datum::Array(items)) => match items.as_slice() {
            [Datum::String(s)] => placeholder(s) || placeholder_uuid(s),
            [Datum::Bytes(b)] => b == UNAVAILABLE.as_bytes(),
            items if items.len() == UNAVAILABLE.len() => items
                .iter()
                .zip(UNAVAILABLE.bytes())
                .all(|(i, b)| *i == Datum::Int(i64::from(b))),
            _ => false,
        },
        _ => false,
    }
}

/// Whether a text is the placeholder: bare, as a JSON string (a `jsonb` array's element), or as an
/// `hstore`'s JSON object of one pair.
fn placeholder(s: &str) -> bool {
    use serde_json::Value as J;
    // Parsed only when it can be one: as short as the longest form, and naming the placeholder.
    s == UNAVAILABLE
        || (s.len() <= 3 * UNAVAILABLE.len()
            && s.contains(UNAVAILABLE)
            && match serde_json::from_str(s) {
                Ok(J::String(t)) => t == UNAVAILABLE,
                Ok(J::Object(o)) => {
                    o.len() == 1 && o.get(UNAVAILABLE).and_then(J::as_str) == Some(UNAVAILABLE)
                }
                _ => false,
            })
}

/// Whether a `uuid` array's element is the placeholder's.
fn placeholder_uuid(s: &str) -> bool {
    s.len() == 36 && s.parse() == Ok(uuid::Uuid::from_bytes(UNAVAILABLE_UUID))
}

fn mismatch(column: &str, conv: &Conv, d: &Datum) -> DecodeError {
    DecodeError::Value {
        column: column.to_owned(),
        detail: format!("{d:?} isn't a {conv:?} value"),
    }
}

fn cell(column: &str, conv: &Conv, d: Datum) -> Result<ColumnValue, DecodeError> {
    use ColumnValue as C;
    if d == Datum::Null {
        return Ok(C::Null);
    }
    let int = |d: &Datum| match d {
        Datum::Int(i) => Ok(*i),
        _ => Err(mismatch(column, conv, d)),
    };
    let fit = |what: &str| value(column, what);
    Ok(match conv {
        Conv::Bool => match d {
            Datum::Bool(b) => C::Bool(b),
            d => return Err(mismatch(column, conv, &d)),
        },
        Conv::Int16 => C::Int16(i16::try_from(int(&d)?).map_err(|_| fit("an int16"))?),
        Conv::Int32 => C::Int32(i32::try_from(int(&d)?).map_err(|_| fit("an int32"))?),
        Conv::Int64 => C::Int64(int(&d)?),
        Conv::Float32 => match d {
            Datum::Float32(f) => C::Float32(f),
            #[expect(
                clippy::cast_possible_truncation,
                reason = "a float column's own value"
            )]
            Datum::Float64(f) => C::Float32(f as f32),
            d => return Err(mismatch(column, conv, &d)),
        },
        Conv::Float64 => match d {
            Datum::Float64(f) => C::Float64(f),
            Datum::Float32(f) => C::Float64(f64::from(f)),
            d => return Err(mismatch(column, conv, &d)),
        },
        Conv::Text => match d {
            Datum::String(s) => C::Text(s),
            d => return Err(mismatch(column, conv, &d)),
        },
        Conv::Bytes => match d {
            Datum::Bytes(b) => C::Bytes(b),
            d => return Err(mismatch(column, conv, &d)),
        },
        Conv::Decimal { scale, .. } => match d {
            Datum::Bytes(b) => C::Numeric(Decimal::new(
                unscaled(&b).ok_or_else(|| DecodeError::Overflow {
                    column: column.to_owned(),
                })?,
                *scale,
            )),
            d => return Err(mismatch(column, conv, &d)),
        },
        Conv::DecimalText { scale } => match d {
            Datum::Bytes(b) => C::Text(big_decimal_text(&b, i64::from(*scale))),
            d => return Err(mismatch(column, conv, &d)),
        },
        Conv::VariableDecimal { scale, value } => match d {
            Datum::Struct(f) => match (f.get(*scale), f.get(*value)) {
                (Some(Datum::Int(scale)), Some(Datum::Bytes(v))) => {
                    if !SCALES.contains(scale) {
                        return Err(DecodeError::Value {
                            column: column.to_owned(),
                            detail: format!("a VariableScaleDecimal of scale {scale}"),
                        });
                    }
                    C::Text(big_decimal_text(v, *scale))
                }
                _ => return Err(fit("a VariableScaleDecimal")),
            },
            d => return Err(mismatch(column, conv, &d)),
        },
        Conv::Date => C::Date(i32::try_from(int(&d)?).map_err(|_| fit("a date"))?),
        Conv::Time(unit) => C::Time(micros(int(&d)?, *unit).ok_or_else(|| fit("a time"))?),
        Conv::Timestamp(unit) => C::Timestamp {
            micros: micros(int(&d)?, *unit).ok_or_else(|| fit("a timestamp"))?,
            with_tz: false,
        },
        Conv::Zoned => match d {
            Datum::String(s) => C::Timestamp {
                micros: s
                    .parse::<jiff::Timestamp>()
                    .map_err(|e| DecodeError::Value {
                        column: column.to_owned(),
                        detail: format!("{s:?} isn't an ISO timestamp: {e}"),
                    })?
                    .as_microsecond(),
                with_tz: true,
            },
            d => return Err(mismatch(column, conv, &d)),
        },
        Conv::Uuid => match d {
            Datum::String(s) => C::Uuid(s.parse().map_err(|e| DecodeError::Value {
                column: column.to_owned(),
                detail: format!("{s:?} isn't a UUID: {e}"),
            })?),
            d => return Err(mismatch(column, conv, &d)),
        },
        Conv::Json => match d {
            Datum::String(s) => {
                C::Json(serde_json::from_str(&s).map_err(|e| DecodeError::Value {
                    column: column.to_owned(),
                    detail: format!("not JSON: {e}"),
                })?)
            }
            d => return Err(mismatch(column, conv, &d)),
        },
        Conv::JsonOf(s) => C::Json(to_json(s, d)),
        Conv::Convert { from, to } => cell(column, from, d)?.convert(to),
        Conv::AsText(inner) => text_of(cell(column, inner, d)?),
        Conv::Array(inner) => match d {
            Datum::Array(items) => {
                let element_type = element_type(inner);
                C::Array {
                    element_type,
                    values: items
                        .into_iter()
                        .map(|i| cell(column, inner, i))
                        .collect::<Result<_, _>>()?,
                }
            }
            d => return Err(mismatch(column, conv, &d)),
        },
    })
}

fn element_type(c: &Conv) -> ColumnValueType {
    use ColumnValueType as V;
    match c {
        Conv::Bool => V::Bool,
        Conv::Int16 => V::Int16,
        Conv::Int32 => V::Int32,
        Conv::Int64 => V::Int64,
        Conv::Float32 => V::Float32,
        Conv::Float64 => V::Float64,
        Conv::Text | Conv::DecimalText { .. } | Conv::VariableDecimal { .. } => V::Text,
        Conv::Bytes => V::Bytes,
        Conv::Decimal { precision, scale } => V::Numeric {
            precision: *precision,
            scale: *scale,
        },
        Conv::Date => V::Date,
        Conv::Time(_) => V::Time,
        Conv::Timestamp(_) => V::Timestamp { with_tz: false },
        Conv::Zoned => V::Timestamp { with_tz: true },
        Conv::Uuid => V::Uuid,
        Conv::Json | Conv::JsonOf(_) => V::Json,
        Conv::Array(i) => V::Array(Box::new(element_type(i))),
        Conv::Convert { to, .. } => to.clone(),
        Conv::AsText(_) => V::Text,
    }
}

/// `v` in `unit`s as microseconds: a positive unit is that many microseconds, a negative one
/// that many units per microsecond (nanoseconds: -1000, floored).
fn micros(v: i64, unit: i64) -> Option<i64> {
    if unit > 0 {
        v.checked_mul(unit)
    } else {
        Some(v.div_euclid(-unit))
    }
}

/// A big-endian two's complement integer of at most 16 bytes.
fn unscaled(b: &[u8]) -> Option<i128> {
    if b.is_empty() {
        return Some(0);
    }
    if b.len() > 16 {
        return None;
    }
    let fill = if b[0] & 0x80 != 0 { 0xFF } else { 0 };
    let mut be = [fill; 16];
    be[16 - b.len()..].copy_from_slice(b);
    Some(i128::from_be_bytes(be))
}

/// The decimal text of a two's complement integer of any length at `scale`.
fn big_decimal_text(b: &[u8], scale: i64) -> String {
    let negative = b.first().is_some_and(|x| x & 0x80 != 0);
    // The magnitude, big-endian.
    let mut mag: Vec<u8> = if negative {
        let mut v: Vec<u8> = b.iter().map(|x| !x).collect();
        for x in v.iter_mut().rev() {
            let (n, carry) = x.overflowing_add(1);
            *x = n;
            if !carry {
                break;
            }
        }
        v
    } else {
        b.to_vec()
    };
    // Repeated division by 10 of the big-endian magnitude.
    let mut digits = Vec::new();
    while mag.iter().any(|x| *x != 0) {
        let mut rem = 0u32;
        for x in &mut mag {
            let cur = (rem << 8) | u32::from(*x);
            *x = u8::try_from(cur / 10).expect("a byte");
            rem = cur % 10;
        }
        digits.push(char::from(b'0' + u8::try_from(rem).expect("a digit")));
    }
    if digits.is_empty() {
        digits.push('0');
    }
    digits.reverse();
    let mut text: String = digits.into_iter().collect();
    if scale > 0 {
        let s = usize::try_from(scale).expect("positive");
        if text.len() <= s {
            text = format!("{}{text}", "0".repeat(s + 1 - text.len()));
        }
        text.insert(text.len() - s, '.');
    } else if scale < 0 {
        text.push_str(&"0".repeat(usize::try_from(-scale).expect("positive")));
    }
    if negative { format!("-{text}") } else { text }
}

/// A struct, map or nested array as JSON: bytes as base64, the non-finite floats as text.
fn to_json(s: &ConnectSchema, d: Datum) -> serde_json::Value {
    use serde_json::Value as J;
    match (d, &s.kind) {
        (Datum::Null, _) => J::Null,
        (Datum::Bool(b), _) => J::Bool(b),
        (Datum::Int(i), _) => J::from(i),
        (Datum::Float32(f), _) => float_json(widened(f)),
        (Datum::Float64(f), _) => float_json(f),
        (Datum::String(t), _) => J::String(t),
        (Datum::Bytes(b), _) => J::String(B64.encode(b)),
        (Datum::Array(items), ConnectType::Array(i)) => {
            J::Array(items.into_iter().map(|d| to_json(i, d)).collect())
        }
        (Datum::Map(entries), ConnectType::Map(k, v)) => J::Object(
            entries
                .into_iter()
                .map(|(key, val)| {
                    let key = match to_json(k, key) {
                        J::String(t) => t,
                        other => other.to_string(),
                    };
                    (key, to_json(v, val))
                })
                .collect(),
        ),
        (Datum::Struct(values), ConnectType::Struct(fields)) => J::Object(
            fields
                .iter()
                .zip(values)
                .map(|(f, v)| (f.name.clone(), to_json(&f.schema, v)))
                .collect(),
        ),
        (d, _) => J::String(format!("{d:?}")),
    }
}

/// `f` as the `f64` of its own shortest digits, not its widening (1.1, not 1.100000023841858).
fn widened(f: f32) -> f64 {
    f.to_string().parse().unwrap_or(f64::from(f))
}

fn float_json(f: f64) -> serde_json::Value {
    serde_json::Number::from_f64(f).map_or_else(
        || {
            serde_json::Value::String(
                if f.is_nan() {
                    "NaN"
                } else if f > 0.0 {
                    "Infinity"
                } else {
                    "-Infinity"
                }
                .to_owned(),
            )
        },
        serde_json::Value::Number,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn big_decimals_print_their_digits_at_their_scale() {
        assert_eq!(big_decimal_text(&[0x30, 0x39], 2), "123.45");
        assert_eq!(big_decimal_text(&[0xCF, 0xC7], 2), "-123.45");
        assert_eq!(big_decimal_text(&[0x05], 3), "0.005");
        assert_eq!(big_decimal_text(&[], 0), "0");
        assert_eq!(big_decimal_text(&[0x01], -2), "100");
        // 17 bytes: 2^128 at scale 3, and its negation.
        let mut big = vec![0x01];
        big.extend([0; 16]);
        assert_eq!(
            big_decimal_text(&big, 3),
            "340282366920938463463374607431768211.456"
        );
        // -2^128 in 17 bytes of two's complement: 0xFF, then 16 zeros.
        let mut neg = vec![0xFF];
        neg.extend([0; 16]);
        assert_eq!(
            big_decimal_text(&neg, 3),
            "-340282366920938463463374607431768211.456"
        );
        // -(2^128 + 1): 0xFE, then 15 0xFF and a 0xFF.
        let mut neg1 = vec![0xFE];
        neg1.extend([0xFF; 16]);
        assert_eq!(
            big_decimal_text(&neg1, 3),
            "-340282366920938463463374607431768211.457"
        );
        // 17 bytes, the sign byte 0x00 before a top bit: 2^128 - 1.
        let mut max = vec![0x00];
        max.extend([0xFF; 16]);
        assert_eq!(
            big_decimal_text(&max, 3),
            "340282366920938463463374607431768211.455"
        );
    }

    #[test]
    fn nanoseconds_floor_to_microseconds() {
        assert_eq!(micros(1_999, -1_000), Some(1));
        assert_eq!(micros(-1, -1_000), Some(-1));
        assert_eq!(micros(5, 1_000), Some(5_000));
    }

    fn plain(kind: ConnectType) -> ConnectSchema {
        ConnectSchema::new(kind)
    }

    /// A 32-bit float inside JSON prints its own digits, in a struct, a map or a list.
    #[test]
    fn a_float32_in_json_prints_its_own_digits() {
        let list = plain(ConnectType::Array(Box::new(plain(ConnectType::Float32))));
        let d = Datum::Array(vec![Datum::Float32(1.1), Datum::Float32(f32::NAN)]);
        assert_eq!(to_json(&list, d), serde_json::json!([1.1, "NaN"]));
        for f in [0.1f32, f32::MAX, f32::MIN_POSITIVE, 16_777_216.0] {
            assert_eq!(widened(f) as f32, f);
        }
    }

    /// A message's own scale can't make its text gigabytes long.
    #[test]
    fn a_variable_decimal_s_scale_is_bounded() {
        let conv = Conv::VariableDecimal { scale: 0, value: 1 };
        let read = |scale: i64| {
            let d = Datum::Struct(vec![Datum::Int(scale), Datum::Bytes(vec![5])]);
            convert("n", &conv, d)
        };
        assert_eq!(read(3), Ok(ColumnValue::Text("0.005".into())));
        for scale in [-131_072, 16_383] {
            assert!(read(scale).is_ok(), "{scale}");
        }
        for scale in [-131_073, 16_384, i64::MAX, i64::MIN] {
            assert!(
                matches!(read(scale), Err(DecodeError::Value { .. })),
                "{scale}"
            );
        }
    }
}
