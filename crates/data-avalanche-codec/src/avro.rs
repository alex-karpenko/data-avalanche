//! The row envelope as an Avro object container file (Hop 3c, Avro column), through arrow-avro on
//! the workspace's arrow line (probe O2). Avro names are `[A-Za-z_][A-Za-z0-9_]*`: a table with
//! another column name is refused, naming the column.

use arrow_array::RecordBatch;
use arrow_avro::writer::AvroWriter;
use arrow_schema::{DataType, Field, SchemaRef};

use crate::{CodecError, Encoding};

fn writer_error(e: impl std::fmt::Display) -> CodecError {
    CodecError::Writer {
        encoding: Encoding::Avro,
        detail: e.to_string(),
    }
}

/// Whether `name` is a valid Avro name.
pub fn avro_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// The first field name, at any depth, that isn't an Avro name.
fn bad_name(fields: &[std::sync::Arc<Field>]) -> Option<String> {
    fields.iter().find_map(|f| {
        if !avro_name(f.name()) {
            return Some(f.name().clone());
        }
        match f.data_type() {
            DataType::Struct(children) => bad_name(children),
            _ => None,
        }
    })
}

pub fn container(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<Vec<u8>, CodecError> {
    if let Some(name) = bad_name(schema.fields()) {
        return Err(CodecError::Writer {
            encoding: Encoding::Avro,
            detail: format!("column {name:?} isn't an Avro name ([A-Za-z_][A-Za-z0-9_]*)"),
        });
    }
    let (schema, batches) = crate::row::typed(batches, schema, crate::row::Target::Avro)?;
    let mut w = AvroWriter::new(Vec::new(), schema.as_ref().clone()).map_err(writer_error)?;
    for b in &batches {
        w.write(b).map_err(writer_error)?;
    }
    w.finish().map_err(writer_error)?;
    Ok(w.into_inner())
}
