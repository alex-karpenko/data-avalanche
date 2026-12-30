//! The Kafka source (`source.type: kafka`, DA-SRC-42, DA-SRC-43; `Sources_and_Sinks_Expansion.md`
//! §7): change topics, Debezium's or another pipeline's, each topic a table.
//!
//! The pipeline's lease assigns the partitions: the consumer assigns them by hand (`assign`,
//! never `subscribe`, so no group rebalances) and reads `read_committed` (probe K8). A position is
//! each partition's next offset ([`KafkaOffsets`](data_avalanche_core::position::KafkaOffsets)),
//! each message one transaction. A table's snapshot is its topic replayed from its start inside
//! the stream (`SnapshotRead::Replay`, D-M21a.2), up to where the stream opens, its live changes
//! after it (D-M21b.12). A message becomes a change through a [`Decoder`]: [`KafkaDecoder`] reads
//! Debezium's envelope or an upsert topic's rows, in JSON, Avro or Protobuf (the last two with
//! their schemas from the registry).

mod connector;
mod consumer;
mod decode;
mod kafka_decoder;
mod stream;
mod template;
mod written;

pub use connector::{KafkaConnector, OFFSET_OUT_OF_RANGE, SOURCE_CHANGED};
pub use decode::{DecodeFailure, Decoded, Decoder, Newest, RawMessage, Reading};
pub use kafka_decoder::{DecoderConfig, Encoding, KafkaDecoder};
pub use template::TopicTemplate;

#[cfg(test)]
mod tests;
