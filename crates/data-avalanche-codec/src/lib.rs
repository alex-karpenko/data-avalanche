//! Change events as bytes (DA-SINK-19, `Type_Mapping.md` Hop 3c): a table's change log in the
//! **row envelope** (one record per event: the source columns, the lineage columns, the
//! before-image struct and the names of the unchanged columns, as a Delta changelog table holds
//! them), in one of the file [`Encoding`]s a sink writes.

mod avro;
mod encoding;
mod error;
mod parquet_file;
mod row;

pub use encoding::{Encoding, UnknownEncoding};
pub use error::CodecError;
pub use row::{row_batches, row_schema};

use data_avalanche_core::TableChangeLog;

/// The log's events as one file in `encoding`, in source order. A log without events gives an
/// empty file of that encoding: the header alone for Avro and Parquet.
pub fn encode(log: &TableChangeLog, encoding: Encoding) -> Result<Vec<u8>, CodecError> {
    let schema = row_schema(&log.schema);
    let batches = row_batches(log)?;
    match encoding {
        Encoding::Avro => avro::container(&schema, &batches),
        Encoding::Parquet => parquet_file::file(&schema, &batches),
    }
}
