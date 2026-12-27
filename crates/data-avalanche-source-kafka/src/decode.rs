//! The seam between a message and a change: a [`Decoder`] reads a topic's messages (M21c's is
//! [`KafkaDecoder`](crate::KafkaDecoder): Debezium's envelope or an upsert topic's rows, in JSON,
//! Avro or Protobuf) and gives each table its schema.

use std::sync::Arc;

use async_trait::async_trait;
use data_avalanche_core::{ColumnSchema, HaltReason, Op, Row, SourceError, TableRef, TableSchema};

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
    /// Every row of the table removed (Debezium's op `t`).
    Truncate { commit_ts_micros: Option<i64> },
    /// Nothing for the table: a tombstone after a delete.
    Skip,
}

/// A message read: what it says, and the columns its writer's schema gives the table (`None`
/// when it has no row schema: a tombstone, an upsert topic's delete).
#[derive(Debug, Clone, PartialEq)]
pub struct Reading {
    pub decoded: Decoded,
    pub columns: Option<Arc<[ColumnSchema]>>,
}

impl Reading {
    /// A reading without columns.
    pub fn of(decoded: Decoded) -> Self {
        Self {
            decoded,
            columns: None,
        }
    }
}

/// Why a message wasn't read.
#[derive(Debug, Clone, PartialEq)]
pub enum DecodeFailure {
    /// The message can't be read, now or later: its table halts, the stream goes on.
    Halt(HaltReason),
    /// What the message needs can't be had now (the registry doesn't answer): the stream ends
    /// with the error, and is opened again from the durable position.
    Retry(SourceError),
}

/// A topic's newest messages, as a start read them from the end of its partitions.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Newest<'a> {
    /// Its newest message with a value: each partition's last, the newest by timestamp across
    /// them.
    pub value: Option<RawMessage<'a>>,
    /// Its newest message with a key, the same way: the key schema when `value` has no key (a
    /// Debezium truncate's).
    pub keyed: Option<RawMessage<'a>>,
}

/// Turns a topic's messages into its table's changes.
#[async_trait]
pub trait Decoder: Send + Sync {
    /// The schema of `table`, read from its topic `topic`: the writer's schema of
    /// `newest.value`, else (none read) what the registry holds for the topic; its identifier
    /// `tables.primary_key`, else the key schema of `newest.value`, else of `newest.keyed`, else
    /// the registry's. `None` when no schema is had: the table is skipped.
    /// [`SourceError::TableHalt`] when the table can't be replicated.
    async fn schema(
        &self,
        table: &TableRef,
        topic: &str,
        newest: Newest<'_>,
    ) -> Result<Option<TableSchema>, SourceError>;

    /// One message of the table `schema` describes. Nothing changes before it returns: a
    /// caller may drop the future (a cancelled `next`) and decode the message again.
    async fn decode(
        &self,
        schema: &TableSchema,
        message: &RawMessage<'_>,
    ) -> Result<Reading, DecodeFailure>;
}
