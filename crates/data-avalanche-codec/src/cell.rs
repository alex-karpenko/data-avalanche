//! One value of an event, read from its Arrow column by its Arrow type and its logical tag: what
//! the JSON, CBOR and CSV writers render (Hop 3c).

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, DecimalType, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Time64MicrosecondType, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType, Field, TimeUnit};
use data_avalanche_core::LOGICAL_TAG;

use crate::CodecError;

#[derive(Debug, Clone, PartialEq)]
pub enum Cell<'a> {
    Null,
    Bool(bool),
    Int(i64),
    /// A `uint64` column (`decimal(20,0)` tagged `uint64`).
    UInt(u64),
    F32(f32),
    F64(f64),
    Decimal {
        value: i128,
        precision: u8,
        scale: i8,
    },
    Text(&'a str),
    /// A `json` column's text, as the source wrote it.
    Json(&'a str),
    Bytes(&'a [u8]),
    Uuid(&'a [u8]),
    /// Days since the Unix epoch.
    Date(i32),
    /// Signed microseconds (`time`: MySQL's intervals reach ±838 hours).
    Time(i64),
    /// Microseconds since the Unix epoch, a UTC instant.
    TimestampTz(i64),
    /// Microseconds since the Unix epoch, a wall clock.
    TimestampNtz(i64),
    List(Vec<Cell<'a>>),
    Struct(Vec<(&'a str, Cell<'a>)>),
}

fn tag(field: &Field) -> Option<&str> {
    field.metadata().get(LOGICAL_TAG).map(String::as_str)
}

/// The value of `field`'s `array` at `row`; `column` names the top-level column in errors.
pub fn cell<'a>(
    array: &'a ArrayRef,
    field: &Field,
    row: usize,
    column: &str,
) -> Result<Cell<'a>, CodecError> {
    if array.is_null(row) {
        return Ok(Cell::Null);
    }
    let unsupported = || CodecError::Value {
        column: column.to_string(),
        detail: format!(
            "Arrow type {} isn't one the pipeline builds",
            array.data_type()
        ),
    };
    Ok(match array.data_type() {
        DataType::Boolean => Cell::Bool(array.as_boolean().value(row)),
        DataType::Int16 => Cell::Int(array.as_primitive::<Int16Type>().value(row).into()),
        DataType::Int32 => Cell::Int(array.as_primitive::<Int32Type>().value(row).into()),
        DataType::Int64 => Cell::Int(array.as_primitive::<Int64Type>().value(row)),
        DataType::Float32 => Cell::F32(array.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => Cell::F64(array.as_primitive::<Float64Type>().value(row)),
        DataType::Decimal128(precision, scale) => {
            let value = array.as_primitive::<Decimal128Type>().value(row);
            match (tag(field), u64::try_from(value)) {
                (Some("uint64"), Ok(v)) if *scale == 0 => Cell::UInt(v),
                _ => Cell::Decimal {
                    value,
                    precision: *precision,
                    scale: *scale,
                },
            }
        }
        DataType::Utf8 => {
            let text = array.as_string::<i32>().value(row);
            if tag(field) == Some("json") {
                Cell::Json(text)
            } else {
                Cell::Text(text)
            }
        }
        DataType::Binary => Cell::Bytes(array.as_binary::<i32>().value(row)),
        DataType::FixedSizeBinary(16) => Cell::Uuid(array.as_fixed_size_binary().value(row)),
        DataType::Date32 => Cell::Date(array.as_primitive::<Date32Type>().value(row)),
        DataType::Time64(TimeUnit::Microsecond) => {
            Cell::Time(array.as_primitive::<Time64MicrosecondType>().value(row))
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            let micros = array.as_primitive::<TimestampMicrosecondType>().value(row);
            if tz.is_some() {
                Cell::TimestampTz(micros)
            } else {
                Cell::TimestampNtz(micros)
            }
        }
        DataType::List(element) => {
            let list = array.as_list::<i32>();
            let (start, end) = (
                list.value_offsets()[row] as usize,
                list.value_offsets()[row + 1] as usize,
            );
            let values = list.values();
            (start..end)
                .map(|i| cell(values, element, i, column))
                .collect::<Result<Vec<_>, _>>()
                .map(Cell::List)?
        }
        DataType::Struct(fields) => {
            let s = array.as_struct();
            fields
                .iter()
                .zip(s.columns())
                .map(|(f, c)| Ok((f.name().as_str(), cell(c, f, row, column)?)))
                .collect::<Result<Vec<_>, CodecError>>()
                .map(Cell::Struct)?
        }
        _ => return Err(unsupported()),
    })
}

/// A JSON text without the whitespace between its tokens, its keys and their order as the text
/// has them: a `json` value fits on one line of a JSON-lines file. Errors when it isn't JSON.
/// Hop 1 already parses a `json` value into a `serde_json::Value`, so the text reaches the codec
/// compact, its keys sorted and a duplicate key keeping its last value; this is a defence.
pub fn minified_json(text: &str) -> Result<String, String> {
    serde_json::from_str::<serde::de::IgnoredAny>(text).map_err(|e| e.to_string())?;
    let mut out = String::with_capacity(text.len());
    let (mut in_string, mut escaped) = (false, false);
    for c in text.chars() {
        if in_string {
            out.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
        } else if c == '"' {
            in_string = true;
            out.push(c);
        } else if !matches!(c, ' ' | '\t' | '\n' | '\r') {
            out.push(c);
        }
    }
    Ok(out)
}

/// The text of a decimal: its digits with `scale` of them after the point (`-12.30`).
pub fn decimal_text(value: i128, precision: u8, scale: i8) -> String {
    Decimal128Type::format_decimal(value, precision, scale)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_json_text_is_minified_keeping_its_keys_and_strings() {
        assert_eq!(
            minified_json("{\n  \"b\": 1,\n  \"a\": [1, 2],\n  \"a\": \"x \\\" y\\n\"\n}").unwrap(),
            r#"{"b":1,"a":[1,2],"a":"x \" y\n"}"#
        );
        assert_eq!(minified_json(" 12.50 ").unwrap(), "12.50");
        assert!(minified_json("{\"a\":").is_err());
    }

    #[test]
    fn a_decimal_prints_its_scale() {
        assert_eq!(decimal_text(-1230, 10, 2), "-12.30");
        assert_eq!(decimal_text(5, 10, 3), "0.005");
        assert_eq!(
            decimal_text(-(10i128.pow(38) - 1), 38, 10),
            "-9999999999999999999999999999.9999999999"
        );
    }
}
