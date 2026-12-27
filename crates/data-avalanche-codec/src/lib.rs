//! Change events as bytes (DA-SINK-19, `Type_Mapping.md` Hop 3c): a table's change log in the
//! **row envelope** (one record per event: the source columns, the lineage columns, the
//! before-image struct and the names of the unchanged columns, as a Delta changelog table holds
//! them), in one of the file [`Encoding`]s a sink writes; and in the **`debezium` envelope**
//! (D-M20b.3), Debezium 3.8's change events as Kafka messages, in JSON ([`debezium_json`]) or
//! in Avro in Confluent's wire format ([`debezium_avro`], its schemas [`debezium_avro_schemas`]),
//! or in Protobuf in the same framing ([`debezium_protobuf`], its `.proto` files
//! [`debezium_protobuf_schemas`]); and a mirror's change set as an **upsert topic**'s messages
//! (D-M20f.1), each row alone as Debezium's `ExtractNewRecordState` leaves it and each delete a
//! tombstone ([`upsert_json`], [`upsert_avro`], [`upsert_protobuf`]).

mod avro;
mod cbor;
mod cell;
mod csv_file;
mod debezium;
mod debezium_avro;
mod debezium_json;
mod debezium_protobuf;
mod debezium_upsert;
pub mod decode;
mod encoding;
mod error;
mod json;
mod parquet_file;
mod row;

pub use debezium::{Connector, DebeziumSource, KafkaMessage, TABLE_KEY_FIELD, debezium_topic};
pub use debezium_avro::{
    AvroSchemas, DebeziumAvro, UpsertAvro, debezium_avro, debezium_avro_schemas, upsert_avro,
    upsert_avro_schemas,
};
pub use debezium_json::{DebeziumJson, UpsertJson, debezium_json, upsert_json};
pub use debezium_protobuf::{
    DebeziumProtobuf, ProtobufSchemas, UpsertProtobuf, debezium_protobuf,
    debezium_protobuf_schemas, upsert_protobuf, upsert_protobuf_schemas,
};
pub use decode::{
    AvroSchema, Body, ChangeMessage, ConnectField, ConnectSchema, ConnectType, DELETED_FIELD,
    Datum, DecodeError, DecodeOptions, Envelope, MAX_FILE_NODES, MAX_SCHEMA_DEPTH,
    MAX_SCHEMA_NODES, NumericOverflow, PHYSICAL_TABLE_FIELD, ProtobufSchema, UNAVAILABLE,
};
pub use encoding::{Encoding, UnknownEncoding};
pub use error::CodecError;
pub use row::{row_batches, row_schema};

use data_avalanche_core::TableChangeLog;

/// The log's events as one file in `encoding`, in source order. A log without events gives an
/// empty file of that encoding: no bytes for JSON lines, `[]` for a JSON array, the header
/// alone for CSV, Avro and Parquet.
pub fn encode(log: &TableChangeLog, encoding: Encoding) -> Result<Vec<u8>, CodecError> {
    let schema = row_schema(&log.schema);
    write(&schema, &row_batches(log)?, encoding)
}

/// The log's events as one file per UTC day of their commit time (`_ts`, the object-store
/// layout's `dt=`, D-M19e.4), the days in order, each day's events in source order. A log without
/// events gives no file.
pub fn encode_days(
    log: &TableChangeLog,
    encoding: Encoding,
) -> Result<Vec<(i64, Vec<u8>)>, CodecError> {
    let schema = row_schema(&log.schema);
    row::by_day(&row_batches(log)?)?
        .into_iter()
        .map(|(day, batches)| Ok((day, write(&schema, &batches, encoding)?)))
        .collect()
}

fn write(
    schema: &arrow_schema::SchemaRef,
    batches: &[arrow_array::RecordBatch],
    encoding: Encoding,
) -> Result<Vec<u8>, CodecError> {
    match encoding {
        Encoding::Jsonl => json::lines(batches),
        Encoding::Jsona => json::array(batches),
        Encoding::Cbor => cbor::sequence(batches),
        Encoding::Avro => avro::container(schema, batches),
        Encoding::Parquet => parquet_file::file(schema, batches),
        Encoding::Csv => csv_file::file(schema, batches),
    }
}
