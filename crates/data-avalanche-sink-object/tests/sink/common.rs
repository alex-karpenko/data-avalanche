//! Fixtures: the table `public.items (id bigint key, doc text)`, a sink over a store, and the
//! table's events read back from its files.

use std::collections::BTreeMap;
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
    read(sink, sink.files(table).await.unwrap()).await
}

/// The table's events in its committed files, by the reader's rule (the docs' "what a lister
/// sees"): a file's sequence is at most the marker's, and of the files of one sequence, the
/// highest epoch's count.
pub async fn committed_events(sink: &ObjectSink, table: &TableRef) -> Vec<RecordBatch> {
    let (doc, _) = sink.marker_doc(table).await.unwrap().unwrap();
    let files = sink.files(table).await.unwrap();
    // `part-<sequence, 20 digits>-e<epoch, 10 digits>.<ext>`
    let name = |k: &str| -> (u64, u64) {
        let f = k.rsplit('/').next().unwrap();
        (f[5..25].parse().unwrap(), f[27..37].parse().unwrap())
    };
    let mut top: BTreeMap<u64, u64> = BTreeMap::new();
    for k in &files {
        let (seq, epoch) = name(k);
        let e = top.entry(seq).or_default();
        *e = (*e).max(epoch);
    }
    let committed = files
        .into_iter()
        .filter(|k| {
            let (seq, epoch) = name(k);
            seq <= doc.sequence && top[&seq] == epoch
        })
        .collect();
    read(sink, committed).await
}

async fn read(sink: &ObjectSink, keys: Vec<String>) -> Vec<RecordBatch> {
    let mut out = vec![];
    for key in keys {
        let bytes = sink.read(&key).await.unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap();
        out.extend(reader.map(Result::unwrap));
    }
    out
}
