//! The row envelope as a Parquet file (Hop 3c, Parquet column): the row batches in Parquet's
//! portable types (`row::typed`), zstd-compressed.

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;

use crate::{CodecError, Encoding};

fn writer_error(e: impl std::fmt::Display) -> CodecError {
    CodecError::Writer {
        encoding: Encoding::Parquet,
        detail: e.to_string(),
    }
}

pub fn file(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<Vec<u8>, CodecError> {
    let (schema, batches) = crate::row::typed(batches, schema, crate::row::Target::Parquet)?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut out = Vec::new();
    let mut w =
        ArrowWriter::try_new(&mut out, schema.clone(), Some(props)).map_err(writer_error)?;
    for b in &batches {
        w.write(b).map_err(writer_error)?;
    }
    w.close().map_err(writer_error)?;
    Ok(out)
}
