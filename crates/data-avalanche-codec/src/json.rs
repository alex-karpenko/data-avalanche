//! The row envelope as JSON (Hop 3c, JSON column): one object per event, its keys in the row
//! schema's order. Numbers JSON can't carry exactly are strings: decimals, `uint64`, NaN and the
//! infinities; bytes are base64; a `json` value is embedded as JSON.

use std::io::Write;

use arrow_array::RecordBatch;
use base64::Engine;
use data_avalanche_core::{date_text, time_text, timestamp_text};

use crate::CodecError;
use crate::cell::{Cell, cell, decimal_text, minified_json};

/// Writes `s` as a JSON string.
pub(crate) fn string(out: &mut Vec<u8>, s: &str) {
    serde_json::to_writer(&mut *out, s).expect("a string serializes");
}

/// A JSON object written key by key, in the order they come (the `debezium` envelope's JSON and
/// its Avro schemas).
pub(crate) struct Obj<'o> {
    out: &'o mut Vec<u8>,
    first: bool,
}

impl<'o> Obj<'o> {
    pub(crate) fn new(out: &'o mut Vec<u8>) -> Self {
        out.push(b'{');
        Self { out, first: true }
    }

    /// Writes `key` and its `:`; the value goes into the returned buffer.
    pub(crate) fn key(&mut self, key: &str) -> &mut Vec<u8> {
        if !self.first {
            self.out.push(b',');
        }
        self.first = false;
        string(self.out, key);
        self.out.push(b':');
        self.out
    }

    pub(crate) fn end(self) {
        self.out.push(b'}');
    }
}

/// The text a non-finite float is written as: `NaN`, `Infinity`, `-Infinity`.
pub fn non_finite(v: f64) -> &'static str {
    if v.is_nan() {
        "NaN"
    } else if v > 0.0 {
        "Infinity"
    } else {
        "-Infinity"
    }
}

/// Writes `c` as JSON; `column` names it in errors.
pub fn value(out: &mut Vec<u8>, c: &Cell<'_>, column: &str) -> Result<(), CodecError> {
    match c {
        Cell::Null => out.extend_from_slice(b"null"),
        Cell::Bool(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Cell::Int(i) => write!(out, "{i}").expect("a Vec takes writes"),
        Cell::UInt(u) => string(out, &u.to_string()),
        Cell::F32(f) if f.is_finite() => {
            serde_json::to_writer(&mut *out, f).expect("a finite float serializes")
        }
        Cell::F64(f) if f.is_finite() => {
            serde_json::to_writer(&mut *out, f).expect("a finite float serializes")
        }
        Cell::F32(f) => string(out, non_finite(f64::from(*f))),
        Cell::F64(f) => string(out, non_finite(*f)),
        Cell::Decimal {
            value,
            precision,
            scale,
        } => string(out, &decimal_text(*value, *precision, *scale)),
        Cell::Text(s) => string(out, s),
        Cell::Json(s) => {
            let text = minified_json(s).map_err(|e| CodecError::Value {
                column: column.to_string(),
                detail: format!("a json value isn't JSON: {e}"),
            })?;
            out.extend_from_slice(text.as_bytes());
        }
        Cell::Bytes(b) => string(out, &base64::engine::general_purpose::STANDARD.encode(b)),
        // A `Cell::Uuid` comes from a FixedSizeBinary(16) column: always 16 bytes.
        Cell::Uuid(b) => string(
            out,
            &uuid::Uuid::from_slice(b)
                .expect("16 bytes")
                .hyphenated()
                .to_string(),
        ),
        Cell::Date(d) => string(out, &date_text((*d).into())),
        Cell::Time(t) => string(out, &time_text(*t)),
        Cell::TimestampTz(t) => string(out, &format!("{}Z", timestamp_text(*t, 'T'))),
        Cell::TimestampNtz(t) => string(out, &timestamp_text(*t, 'T')),
        Cell::List(items) => {
            out.push(b'[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                value(out, item, column)?;
            }
            out.push(b']');
        }
        Cell::Struct(fields) => {
            out.push(b'{');
            for (i, (name, item)) in fields.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                string(out, name);
                out.push(b':');
                value(out, item, column)?;
            }
            out.push(b'}');
        }
    }
    Ok(())
}

/// One event's object.
fn event(out: &mut Vec<u8>, batch: &RecordBatch, row: usize) -> Result<(), CodecError> {
    out.push(b'{');
    for (i, (f, a)) in batch
        .schema_ref()
        .fields()
        .iter()
        .zip(batch.columns())
        .enumerate()
    {
        if i > 0 {
            out.push(b',');
        }
        string(out, f.name());
        out.push(b':');
        value(out, &cell(a, f, row, f.name())?, f.name())?;
    }
    out.push(b'}');
    Ok(())
}

/// JSON lines: each event's object, then `\n`.
pub fn lines(batches: &[RecordBatch]) -> Result<Vec<u8>, CodecError> {
    let mut out = Vec::new();
    for b in batches {
        for row in 0..b.num_rows() {
            event(&mut out, b, row)?;
            out.push(b'\n');
        }
    }
    Ok(out)
}

/// One JSON array of the events' objects, `,`-separated.
pub fn array(batches: &[RecordBatch]) -> Result<Vec<u8>, CodecError> {
    let mut out = vec![b'['];
    let mut first = true;
    for b in batches {
        for row in 0..b.num_rows() {
            if !first {
                out.push(b',');
            }
            first = false;
            event(&mut out, b, row)?;
        }
    }
    out.push(b']');
    Ok(out)
}
