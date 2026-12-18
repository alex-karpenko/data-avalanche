//! The row envelope as a CBOR sequence (RFC 8742; Hop 3c, CBOR column): one map per event, its
//! keys in the row schema's order. CBOR keeps what JSON can't: integers to `u64`, NaN and the
//! infinities, decimals (tag 4), bytes.

use arrow_array::RecordBatch;
use ciborium::value::{Integer, Value};
use data_avalanche_core::{civil_from_days, date_text, time_text, timestamp_text};

use crate::cell::{Cell, cell};
use crate::{CodecError, Encoding};

/// RFC 8949 §3.4.1: a standard date/time string.
const TAG_DATETIME: u64 = 0;
/// RFC 8949 §3.4.3: unsigned and negative bignums.
const TAG_BIGNUM: u64 = 2;
const TAG_NEGATIVE_BIGNUM: u64 = 3;
/// RFC 8949 §3.4.4: a decimal fraction `[exponent, mantissa]`.
const TAG_DECIMAL: u64 = 4;
/// RFC 9562 / IANA: a UUID as 16 bytes.
const TAG_UUID: u64 = 37;
/// RFC 8943: a full-date string.
const TAG_DATE: u64 = 1004;

/// Whether days since the epoch fall in years 0…9999, the range RFC 3339 text covers.
fn rfc3339_year(days: i64) -> bool {
    (0..=9999).contains(&civil_from_days(days).0)
}

fn integer(v: i128) -> Value {
    match Integer::try_from(v) {
        Ok(i) => Value::Integer(i),
        Err(_) => {
            let (tag, n) = if v < 0 {
                (TAG_NEGATIVE_BIGNUM, (-1 - v) as u128)
            } else {
                (TAG_BIGNUM, v as u128)
            };
            let bytes = n.to_be_bytes();
            let first = bytes.iter().position(|&b| b != 0).unwrap_or(15);
            Value::Tag(tag, Box::new(Value::Bytes(bytes[first..].to_vec())))
        }
    }
}

/// `c` as a CBOR value.
pub fn value(c: &Cell<'_>) -> Value {
    match c {
        Cell::Null => Value::Null,
        Cell::Bool(b) => Value::Bool(*b),
        Cell::Int(i) => Value::Integer((*i).into()),
        Cell::UInt(u) => Value::Integer((*u).into()),
        Cell::F32(f) => Value::Float(f64::from(*f)),
        Cell::F64(f) => Value::Float(*f),
        Cell::Decimal { value, scale, .. } => Value::Tag(
            TAG_DECIMAL,
            Box::new(Value::Array(vec![
                Value::Integer((-i64::from(*scale)).into()),
                integer(*value),
            ])),
        ),
        Cell::Text(s) | Cell::Json(s) => Value::Text((*s).to_string()),
        Cell::Bytes(b) => Value::Bytes(b.to_vec()),
        Cell::Uuid(b) => Value::Tag(TAG_UUID, Box::new(Value::Bytes(b.to_vec()))),
        Cell::Date(d) => {
            let text = Value::Text(date_text((*d).into()));
            if rfc3339_year((*d).into()) {
                Value::Tag(TAG_DATE, Box::new(text))
            } else {
                text
            }
        }
        Cell::Time(t) => Value::Text(time_text(*t)),
        Cell::TimestampTz(t) => {
            let text = Value::Text(format!("{}Z", timestamp_text(*t, 'T')));
            if rfc3339_year(t.div_euclid(86_400_000_000)) {
                Value::Tag(TAG_DATETIME, Box::new(text))
            } else {
                text
            }
        }
        Cell::TimestampNtz(t) => Value::Text(timestamp_text(*t, 'T')),
        Cell::List(items) => Value::Array(items.iter().map(value).collect()),
        Cell::Struct(fields) => Value::Map(
            fields
                .iter()
                .map(|(name, c)| (Value::Text((*name).to_string()), value(c)))
                .collect(),
        ),
    }
}

/// Each event's map, one after another.
pub fn sequence(batches: &[RecordBatch]) -> Result<Vec<u8>, CodecError> {
    let mut out = Vec::new();
    for b in batches {
        let fields = b.schema_ref().fields().clone();
        for row in 0..b.num_rows() {
            let map = fields
                .iter()
                .zip(b.columns())
                .map(|(f, a)| {
                    Ok((
                        Value::Text(f.name().clone()),
                        value(&cell(a, f, row, f.name())?),
                    ))
                })
                .collect::<Result<Vec<_>, CodecError>>()?;
            ciborium::into_writer(&Value::Map(map), &mut out).map_err(|e| CodecError::Writer {
                encoding: Encoding::Cbor,
                detail: e.to_string(),
            })?;
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_avalanche_core::days_from_civil;

    fn bignum(tag: u64, bytes: &[u8]) -> Value {
        Value::Tag(tag, Box::new(Value::Bytes(bytes.to_vec())))
    }

    #[test]
    fn integers_past_64_bits_are_bignums() {
        let two64 = 1i128 << 64;
        assert_eq!(integer(two64 - 1), Value::Integer(u64::MAX.into()));
        assert_eq!(integer(two64), bignum(2, &[1, 0, 0, 0, 0, 0, 0, 0, 0]));
        assert_eq!(
            integer(-two64),
            Value::Integer(Integer::try_from(-two64).unwrap())
        );
        assert_eq!(integer(-two64 - 1), bignum(3, &[1, 0, 0, 0, 0, 0, 0, 0, 0]));
        let mut max = vec![0x7f];
        max.extend([0xff; 15]);
        assert_eq!(integer(i128::MAX), bignum(2, &max));
        assert_eq!(integer(i128::MIN), bignum(3, &max));
    }

    #[test]
    fn the_datetime_tags_cover_years_0_to_9999() {
        assert!(rfc3339_year(days_from_civil(0, 1, 1)));
        assert!(rfc3339_year(days_from_civil(9999, 12, 31)));
        assert!(!rfc3339_year(days_from_civil(-1, 12, 31)));
        assert!(!rfc3339_year(days_from_civil(10000, 1, 1)));
    }
}
