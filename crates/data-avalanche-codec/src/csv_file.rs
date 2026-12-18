//! The row envelope as CSV (RFC 4180; Hop 3c, CSV column): a header of the row schema's column
//! names, then one record per event. A cell holds the JSON text of its value, without the quotes
//! of a JSON string (a `json` value keeps its JSON text whole); a NULL is an empty cell (CSV can't tell it from an empty string).

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;

use crate::cell::{Cell, cell};
use crate::{CodecError, Encoding, json};

fn writer_error(e: impl std::fmt::Display) -> CodecError {
    CodecError::Writer {
        encoding: Encoding::Csv,
        detail: e.to_string(),
    }
}

/// The cell text of `c`.
fn text(c: &Cell<'_>, column: &str) -> Result<String, CodecError> {
    Ok(match c {
        Cell::Null => String::new(),
        Cell::Text(s) => (*s).to_string(),
        // A `json` value stays its JSON text, quotes included: `"123"` and `123` differ.
        Cell::Json(_) => {
            let mut out = Vec::new();
            json::value(&mut out, c, column)?;
            String::from_utf8(out).expect("JSON is UTF-8")
        }
        _ => {
            let mut out = Vec::new();
            json::value(&mut out, c, column)?;
            let s = String::from_utf8(out).expect("JSON is UTF-8");
            // A JSON string's own text: its quotes and escapes off.
            match serde_json::from_str::<String>(&s) {
                Ok(unquoted) if s.starts_with('"') => unquoted,
                _ => s,
            }
        }
    })
}

pub fn file(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<Vec<u8>, CodecError> {
    let mut w = csv::Writer::from_writer(Vec::new());
    w.write_record(schema.fields().iter().map(|f| f.name().as_str()))
        .map_err(writer_error)?;
    for b in batches {
        let fields = b.schema_ref().fields().clone();
        for row in 0..b.num_rows() {
            let record = fields
                .iter()
                .zip(b.columns())
                .map(|(f, a)| text(&cell(a, f, row, f.name())?, f.name()))
                .collect::<Result<Vec<_>, _>>()?;
            w.write_record(&record).map_err(writer_error)?;
        }
    }
    w.into_inner().map_err(writer_error)
}
