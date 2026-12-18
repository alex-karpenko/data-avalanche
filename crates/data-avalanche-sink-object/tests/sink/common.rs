//! Fixtures: the table `public.items (id bigint key, doc text)`, a sink over a store, and the
//! table's events read back from its files.

use std::sync::Arc;

use arrow_array::RecordBatch;
use data_avalanche_codec::Encoding;
use data_avalanche_core::{ColumnSchema, ColumnValueType, TableRef, TableSchema, TableSpec};
use data_avalanche_sink_object::{Compression, ObjectSink, ObjectSinkConfig};
use object_store::ObjectStore;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

pub fn items() -> TableRef {
    TableRef::new("public", "items")
}

pub fn schema() -> TableSchema {
    TableSchema::new(
        items(),
        vec![
            ColumnSchema::new("id", ColumnValueType::Int64, "bigint").not_null(),
            ColumnSchema::new("doc", ColumnValueType::Text, "text"),
        ],
        vec!["id".into()],
    )
    .unwrap()
}

pub fn spec() -> TableSpec {
    TableSpec::new(&schema(), vec![]).unwrap()
}

/// A Parquet sink of pipeline `p` under `prefix`.
pub fn sink(store: &Arc<dyn ObjectStore>, prefix: &str) -> ObjectSink {
    ObjectSink::new(
        Arc::clone(store),
        ObjectSinkConfig {
            pipeline_id: "p".into(),
            prefix: prefix.into(),
            encoding: Encoding::Parquet,
            compression: Compression::None,
            location: format!("test:///{prefix}/"),
        },
    )
    .unwrap()
}

/// The table's events, file by file in name order.
pub async fn events(sink: &ObjectSink, table: &TableRef) -> Vec<RecordBatch> {
    let mut out = vec![];
    for key in sink.files(table).await.unwrap() {
        let bytes = sink.read(&key).await.unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap();
        out.extend(reader.map(Result::unwrap));
    }
    out
}
