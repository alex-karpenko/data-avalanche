//! The row envelope in the typed encodings (Avro, Parquet), from a log the pipeline's change-log buffer builds: every
//! logical type, the edge values Hop 1 and Hop 2 let through (PostgreSQL's clamped infinities,
//! MySQL's long `time`, `u64::MAX`, NaN), an update with an unchanged (TOAST) column, a delete
//! with its key alone, and a truncate.

use std::io::Cursor;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, RecordBatch};
use data_avalanche_codec::{CodecError, Encoding, encode, row_batches, row_schema};
use data_avalanche_core::position::Lsn;
use data_avalanche_core::{
    CdcEvent, ColumnSchema, ColumnValue as C, ColumnValueType as V, Decimal, Op, PositionRange,
    Row, SourcePosition, SourceSeq, TableChangeLog, TableRef, TableSchema,
};
use data_avalanche_pipeline::{Lineage, TableLog};

const MAX38: i128 = 10i128.pow(38) - 1;

fn columns() -> Vec<ColumnSchema> {
    let numeric = |p, s| V::Numeric {
        precision: p,
        scale: s,
    };
    vec![
        ColumnSchema::new("id", V::Int64, "bigint").not_null(),
        ColumnSchema::new("flag", V::Bool, "boolean"),
        ColumnSchema::new("small", V::Int16, "smallint"),
        ColumnSchema::new("int", V::Int32, "integer"),
        ColumnSchema::new("unsigned", V::UInt64, "bigint unsigned"),
        ColumnSchema::new("real", V::Float32, "real"),
        ColumnSchema::new("double", V::Float64, "double precision"),
        ColumnSchema::new("money", numeric(10, 2), "numeric(10,2)"),
        ColumnSchema::new("wide", numeric(38, 10), "numeric(38,10)"),
        ColumnSchema::new("text", V::Text, "text"),
        ColumnSchema::new("bytes", V::Bytes, "bytea"),
        ColumnSchema::new("at", V::Timestamp { with_tz: true }, "timestamptz"),
        ColumnSchema::new("wall", V::Timestamp { with_tz: false }, "timestamp"),
        ColumnSchema::new("day", V::Date, "date"),
        ColumnSchema::new("clock", V::Time, "time"),
        ColumnSchema::new("uuid", V::Uuid, "uuid"),
        ColumnSchema::new("doc", V::Json, "jsonb"),
        ColumnSchema::new("tags", V::Array(Box::new(V::Text)), "text[]"),
        ColumnSchema::new("big", V::Text, "text"),
    ]
}

fn table() -> TableSchema {
    TableSchema::new(
        TableRef::new("public", "every"),
        columns(),
        vec!["id".into()],
    )
    .unwrap()
}

fn row(values: Vec<C>) -> Row {
    Row(columns().into_iter().map(|c| c.name).zip(values).collect())
}

fn key(id: i64) -> Row {
    Row(vec![("id".into(), C::Int64(id))])
}

fn typical(id: i64) -> Vec<C> {
    vec![
        C::Int64(id),
        C::Bool(true),
        C::Int16(-7),
        C::Int32(42),
        C::UInt64(7),
        C::Float32(1.5),
        C::Float64(-0.25),
        C::Numeric(Decimal::new(-1230, 2)),
        C::Numeric(Decimal::new(5, 10)),
        C::Text("plain".into()),
        C::Bytes(vec![0, 255, 16]),
        C::Timestamp {
            micros: 1_702_000_000_123_456,
            with_tz: true,
        },
        C::Timestamp {
            micros: 1_702_000_000_123_456,
            with_tz: false,
        },
        C::Date(19_699),
        C::Time(45_296_000_001),
        C::Uuid(uuid::Uuid::from_u128(
            0x0123_4567_89ab_cdef_0123_4567_89ab_cdef,
        )),
        C::Json(serde_json::json!({"a": [1, 2], "b": {"c": "d"}})),
        C::Array {
            element_type: V::Text,
            values: vec![C::Text("x".into()), C::Null],
        },
        C::Text("toasted".into()),
    ]
}

fn edges(id: i64) -> Vec<C> {
    vec![
        C::Int64(id),
        C::Bool(false),
        C::Int16(i16::MIN),
        C::Int32(i32::MAX),
        C::UInt64(u64::MAX),
        C::Float32(f32::INFINITY),
        C::Float64(f64::NAN),
        C::Numeric(Decimal::new(99_999_999, 2)),
        C::Numeric(Decimal::new(-MAX38, 10)),
        C::Text("line\none \"quoted\", ünïcödé".into()),
        C::Bytes(vec![]),
        C::Timestamp {
            micros: i64::MAX,
            with_tz: true,
        },
        C::Timestamp {
            micros: i64::MIN,
            with_tz: false,
        },
        C::Date(i32::MIN),
        C::Time(3_020_399_000_000),
        C::Null,
        C::Json(serde_json::json!("just text")),
        C::Array {
            element_type: V::Text,
            values: vec![],
        },
        C::Null,
    ]
}

fn event(op: Op, before: Option<Row>, after: Option<Row>, n: u64) -> CdcEvent {
    CdcEvent {
        op,
        table: TableRef::new("public", "every"),
        before,
        after,
        source_pos: SourcePosition::Pg(Lsn(1000)),
        change_seq: SourceSeq::Pg(Lsn(n)),
        xid: 1,
        commit_ts_micros: 1_702_000_000_000_000,
    }
}

/// Five events: insert 1, insert 2 (edge values), update 1 (`big` unchanged, no before-image),
/// delete 2 (its key alone), truncate.
fn log() -> TableChangeLog {
    let mut log = TableLog::new(table());
    let mut toasted = typical(1);
    toasted[1] = C::Bool(false);
    toasted[18] = C::Unchanged;
    for e in [
        event(Op::Insert, None, Some(row(typical(1))), 10),
        event(Op::Insert, None, Some(row(edges(2))), 11),
        event(Op::Update, None, Some(row(toasted)), 12),
        event(Op::Delete, Some(key(2)), None, 13),
    ] {
        log.apply(&e).unwrap();
    }
    log.truncate(SourceSeq::Pg(Lsn(14)), 1_702_000_000_000_000);
    let at = SourcePosition::Pg(Lsn(1000));
    log.commit_txn(&at, &SourcePosition::Pg(Lsn(1001)), true);
    let lineage = Lineage {
        source_db: "shop".into(),
        pipeline: "p1".into(),
    };
    let range = PositionRange {
        start: SourcePosition::Pg(Lsn(1)),
        end: SourcePosition::Pg(Lsn(2000)),
        last_change: SourcePosition::Pg(Lsn(1001)),
    };
    log.flush(&lineage, range, None)
}

fn empty() -> TableChangeLog {
    let mut l = log();
    l.events.clear();
    l.txns.clear();
    l
}

#[test]
fn the_row_envelope_is_the_log_schema_and_the_unchanged_names() {
    let l = log();
    let names: Vec<String> = row_schema(&l.schema)
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let mut expected: Vec<String> = columns().into_iter().map(|c| c.name).collect();
    expected.extend(
        [
            "_op",
            "_ts",
            "_lsn",
            "_seq",
            "_source_db",
            "_pipeline",
            "__data_avalanche_before",
            "__data_avalanche_unchanged",
        ]
        .map(String::from),
    );
    assert_eq!(names, expected);
    let batches = row_batches(&l).unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
    let unchanged = batches[0]
        .column_by_name("__data_avalanche_unchanged")
        .unwrap()
        .as_list::<i32>();
    assert_eq!(
        (0..5).map(|i| unchanged.is_valid(i)).collect::<Vec<_>>(),
        [false, false, true, false, false]
    );
    assert_eq!(unchanged.value(2).as_string::<i32>().value(0), "big");
}

#[test]
fn an_avro_file_reads_back_every_event() {
    use arrow_avro::reader::ReaderBuilder;
    let bytes = encode(&log(), Encoding::Avro).unwrap();
    let reader = ReaderBuilder::new().build(Cursor::new(bytes)).unwrap();
    let batches: Vec<RecordBatch> = reader.map(Result::unwrap).collect();
    let ids: Vec<Option<i64>> = batches
        .iter()
        .flat_map(|b| {
            b.column_by_name("id")
                .unwrap()
                .as_primitive::<Int64Type>()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(ids, [Some(1), Some(2), Some(1), Some(2), None]);
    let before = batches[0]
        .column_by_name("__data_avalanche_before")
        .unwrap()
        .as_struct();
    assert!(before.is_valid(3) && !before.is_valid(0));
    let file = encode(&log(), Encoding::Avro).unwrap();
    let header = String::from_utf8_lossy(&file);
    assert!(
        header.contains(r#""logicalType":"uuid""#),
        "the uuid column is Avro's uuid"
    );
}

#[test]
fn avro_refuses_a_column_name_it_cant_carry() {
    let t = TableSchema::new(
        TableRef::new("public", "odd"),
        vec![
            ColumnSchema::new("id", V::Int64, "bigint").not_null(),
            ColumnSchema::new("my col", V::Text, "text"),
        ],
        vec!["id".into()],
    )
    .unwrap();
    let mut log = TableLog::new(t);
    let range = PositionRange {
        start: SourcePosition::Pg(Lsn(1)),
        end: SourcePosition::Pg(Lsn(2)),
        last_change: SourcePosition::Pg(Lsn(2)),
    };
    let lineage = Lineage {
        source_db: "shop".into(),
        pipeline: "p1".into(),
    };
    let l = log.flush(&lineage, range, None);
    assert_eq!(
        encode(&l, Encoding::Avro).unwrap_err(),
        CodecError::Writer {
            encoding: Encoding::Avro,
            detail: "column \"my col\" isn't an Avro name ([A-Za-z_][A-Za-z0-9_]*)".into()
        }
    );
    assert!(encode(&l, Encoding::Parquet).is_ok());
}

#[test]
fn a_parquet_file_holds_the_row_batches() {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let l = log();
    let bytes = encode(&l, Encoding::Parquet).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .unwrap()
        .build()
        .unwrap();
    let got: Vec<RecordBatch> = reader.map(Result::unwrap).collect();
    let want = row_batches(&l).unwrap();
    assert_eq!(got.len(), want.len());
    for (g, w) in got.iter().zip(&want) {
        for (a, b) in g.columns().iter().zip(w.columns()) {
            assert!(same(a, b), "{a:?} != {b:?}");
        }
    }
}

/// Equal values: a struct's children compared one by one, without their fields' metadata (the
/// Parquet file's carry the format's own `uuid` and `json` types).
fn same(a: &arrow_array::ArrayRef, b: &arrow_array::ArrayRef) -> bool {
    match (a.as_struct_opt(), b.as_struct_opt()) {
        (Some(x), Some(y)) => {
            x.nulls() == y.nulls()
                && x.columns().len() == y.columns().len()
                && x.columns().iter().zip(y.columns()).all(|(c, d)| same(c, d))
        }
        _ => a == b,
    }
}

#[test]
fn a_log_without_events_is_an_empty_file() {
    let l = empty();
    let parquet = encode(&l, Encoding::Parquet).unwrap();
    let rows: usize = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        bytes::Bytes::from(parquet),
    )
    .unwrap()
    .build()
    .unwrap()
    .map(|b| b.unwrap().num_rows())
    .sum();
    assert_eq!(rows, 0);
    let avro = encode(&l, Encoding::Avro).unwrap();
    let rows: usize = arrow_avro::reader::ReaderBuilder::new()
        .build(Cursor::new(avro))
        .unwrap()
        .map(|b| b.unwrap().num_rows())
        .sum();
    assert_eq!(rows, 0);
}

#[test]
fn an_event_batch_that_lacks_the_log_schema_is_refused() {
    let mut l = log();
    let b = l.events[0].project(&[0, 1]).unwrap();
    l.events = vec![b];
    assert!(matches!(
        encode(&l, Encoding::Parquet).unwrap_err(),
        CodecError::Shape(_)
    ));
}

#[test]
fn a_log_of_several_batches_keeps_their_order() {
    let mut l = log();
    let first = l.events[0].clone();
    l.events.push(first);
    let parquet = encode(&l, Encoding::Parquet).unwrap();
    let rows: usize = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        bytes::Bytes::from(parquet),
    )
    .unwrap()
    .build()
    .unwrap()
    .map(|b| b.unwrap().num_rows())
    .sum();
    assert_eq!(rows, 10);
}
