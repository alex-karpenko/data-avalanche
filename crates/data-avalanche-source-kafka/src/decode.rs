//! The seam between a message and a change (1.5.0 M21c writes the decoders: Debezium's envelope
//! in JSON, Avro or Protobuf, and the row envelope).

use async_trait::async_trait;
use data_avalanche_core::{HaltReason, Op, Row, SourceError, TableRef, TableSchema};

/// One message as the consumer read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawMessage<'a> {
    pub topic: &'a str,
    pub partition: u32,
    pub offset: u64,
    /// The message's own timestamp, milliseconds since the Unix epoch.
    pub timestamp_ms: Option<i64>,
    pub key: Option<&'a [u8]>,
    /// `None`: a tombstone.
    pub value: Option<&'a [u8]>,
}

/// What a message says about its table.
#[derive(Debug, Clone, PartialEq)]
pub enum Decoded {
    /// A row change, its images as [`data_avalanche_core::CdcEvent`] carries them. The commit
    /// time is the source's when the message says it (Debezium's `source.ts_us`), else the
    /// message's timestamp is used.
    Change {
        op: Op,
        before: Option<Row>,
        after: Option<Row>,
        commit_ts_micros: Option<i64>,
    },
    /// Nothing for the table: a tombstone after a delete, a heartbeat.
    Skip,
}

/// Turns a topic's messages into its table's changes.
#[async_trait]
pub trait Decoder: Send + Sync {
    /// The schema of `table`, read from its topic `topic` (the registry, or the config's declared
    /// columns). [`SourceError::TableHalt`] when the table can't be replicated.
    async fn schema(&self, table: &TableRef, topic: &str) -> Result<TableSchema, SourceError>;

    /// One message of the table `schema` describes. A message that can't be decoded halts the
    /// table (`Err`); the stream goes on with the others.
    fn decode(&self, schema: &TableSchema, message: &RawMessage<'_>)
    -> Result<Decoded, HaltReason>;
}
