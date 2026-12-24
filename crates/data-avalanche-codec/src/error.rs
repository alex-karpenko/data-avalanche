use thiserror::Error;

use crate::Encoding;

/// Why a log couldn't be encoded. Every variant is permanent: the same log fails the same way.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CodecError {
    /// A column's values can't be written: its Arrow type isn't one the pipeline builds, or a
    /// `json` value isn't JSON.
    #[error("column {column:?}: {detail}")]
    Value { column: String, detail: String },
    /// The encoding refuses the table's shape (an Avro name), or its writer failed.
    #[error("{encoding}: {detail}")]
    Writer { encoding: Encoding, detail: String },
    /// The `debezium` envelope's source facts don't fit the log: MySQL's or MariaDB's
    /// `server_id` or `binlog_base` is missing, or the log's positions are another dialect's.
    #[error("the debezium source: {0}")]
    Source(String),
    /// The Protobuf envelope refuses the table's shape: a name that isn't a Protobuf
    /// identifier, an array of arrays.
    #[error("protobuf: {0}")]
    Protobuf(String),
    /// An event batch doesn't start with the log's schema.
    #[error("the log's events don't fit its schema: {0}")]
    Shape(String),
}
