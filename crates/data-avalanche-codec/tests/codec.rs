//! The row envelope in every encoding, from a log the pipeline's change-log buffer builds: every
//! logical type, the edge values Hop 1 and Hop 2 let through (PostgreSQL's clamped infinities,
//! MySQL's long `time`, `u64::MAX`, NaN), an update with an unchanged (TOAST) column, a delete
//! with its key alone, and a truncate.

use std::io::Cursor;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, RecordBatch};
use ciborium::value::{Integer, Value};
use data_avalanche_codec::{CodecError, Encoding, encode, encode_days, row_batches, row_schema};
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

fn json_lines(bytes: &[u8]) -> Vec<serde_json::Value> {
    std::str::from_utf8(bytes)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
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
fn json_lines_write_one_object_per_event_in_column_order() {
    let bytes = encode(&log(), Encoding::Jsonl).unwrap();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(text.ends_with('\n'));
    assert!(text.starts_with(r#"{"id":1,"flag":true,"small":-7,"int":42,"unsigned":"7","#));
    let events = json_lines(&bytes);
    assert_eq!(events.len(), 5);
    let ops: Vec<&str> = events.iter().map(|e| e["_op"].as_str().unwrap()).collect();
    assert_eq!(ops, ["I", "I", "U", "D", "T"]);
    let (typical, edge) = (&events[0], &events[1]);
    assert_eq!(typical["money"], "-12.30");
    assert_eq!(typical["wide"], "0.0000000005");
    assert_eq!(typical["real"].to_string(), "1.5");
    assert_eq!(typical["bytes"], "AP8Q");
    assert_eq!(typical["at"], "2023-12-08T01:46:40.123456Z");
    assert_eq!(typical["wall"], "2023-12-08T01:46:40.123456");
    assert_eq!(typical["day"], "2023-12-08");
    assert_eq!(typical["clock"], "12:34:56.000001");
    assert_eq!(typical["uuid"], "01234567-89ab-cdef-0123-456789abcdef");
    assert_eq!(
        typical["doc"],
        serde_json::json!({"a": [1, 2], "b": {"c": "d"}})
    );
    assert_eq!(typical["tags"], serde_json::json!(["x", null]));
    assert_eq!(typical["_ts"], "2023-12-08T01:46:40.000000Z");
    assert_eq!(typical["__data_avalanche_before"], serde_json::Value::Null);
    assert_eq!(edge["unsigned"], "18446744073709551615");
    assert_eq!(edge["real"], "Infinity");
    assert_eq!(edge["double"], "NaN");
    assert_eq!(edge["wide"], "-9999999999999999999999999999.9999999999");
    assert_eq!(edge["text"], "line\none \"quoted\", ünïcödé");
    assert_eq!(edge["bytes"], "");
    assert_eq!(edge["at"], "294247-01-10T04:00:54.775807Z");
    assert_eq!(edge["wall"], "-290308-12-21T19:59:05.224192");
    assert_eq!(edge["day"], "-5877641-06-23");
    assert_eq!(edge["clock"], "838:59:59.000000");
    assert_eq!(edge["uuid"], serde_json::Value::Null);
    assert_eq!(edge["doc"], "just text");
    assert_eq!(edge["tags"], serde_json::json!([]));
    let toasted = &events[2];
    assert_eq!(toasted["big"], serde_json::Value::Null);
    assert_eq!(
        toasted["__data_avalanche_unchanged"],
        serde_json::json!(["big"])
    );
    let delete = &events[3];
    assert_eq!(delete["id"], 2);
    assert_eq!(delete["__data_avalanche_before"]["id"], 2);
    assert_eq!(
        delete["__data_avalanche_before"]["text"],
        serde_json::Value::Null
    );
    let truncate = &events[4];
    assert_eq!(truncate["id"], serde_json::Value::Null);
}

#[test]
fn a_json_array_holds_the_same_objects() {
    let l = log();
    let lines = json_lines(&encode(&l, Encoding::Jsonl).unwrap());
    let array: serde_json::Value =
        serde_json::from_slice(&encode(&l, Encoding::Jsona).unwrap()).unwrap();
    assert_eq!(array, serde_json::Value::Array(lines));
}

#[test]
fn csv_has_a_header_and_the_json_text_of_each_value() {
    let l = log();
    let bytes = encode(&l, Encoding::Csv).unwrap();
    let mut r = csv::Reader::from_reader(bytes.as_slice());
    let header: Vec<String> = r.headers().unwrap().iter().map(String::from).collect();
    let names: Vec<String> = row_schema(&l.schema)
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(header, names);
    let records: Vec<csv::StringRecord> = r.records().map(Result::unwrap).collect();
    assert_eq!(records.len(), 5);
    let col = |name: &str| header.iter().position(|h| h == name).unwrap();
    assert_eq!(&records[1][col("double")], "NaN");
    assert_eq!(&records[1][col("unsigned")], "18446744073709551615");
    assert_eq!(&records[1][col("text")], "line\none \"quoted\", ünïcödé");
    assert_eq!(&records[0][col("money")], "-12.30");
    assert_eq!(&records[0][col("doc")], r#"{"a":[1,2],"b":{"c":"d"}}"#);
    assert_eq!(&records[1][col("doc")], r#""just text""#);
    assert_eq!(&records[0][col("tags")], r#"["x",null]"#);
    assert_eq!(&records[1][col("uuid")], "");
    assert_eq!(&records[2][col("__data_avalanche_unchanged")], r#"["big"]"#);
    let before: serde_json::Value =
        serde_json::from_str(&records[3][col("__data_avalanche_before")]).unwrap();
    assert_eq!(before["id"], 2);
}

#[test]
fn cbor_keeps_integers_floats_decimals_and_tags() {
    let bytes = encode(&log(), Encoding::Cbor).unwrap();
    let mut cursor = Cursor::new(bytes.as_slice());
    let mut events = Vec::new();
    while (cursor.position() as usize) < bytes.len() {
        let Value::Map(m) = ciborium::from_reader::<Value, _>(&mut cursor).unwrap() else {
            panic!("an event is a map");
        };
        events.push(m);
    }
    assert_eq!(events.len(), 5);
    let get = |e: usize, k: &str| -> Value {
        events[e]
            .iter()
            .find(|(n, _)| n.as_text() == Some(k))
            .unwrap()
            .1
            .clone()
    };
    assert_eq!(events[0][0].0, Value::Text("id".into()));
    assert_eq!(get(1, "unsigned"), Value::Integer(Integer::from(u64::MAX)));
    assert!(matches!(get(1, "double"), Value::Float(f) if f.is_nan()));
    assert_eq!(get(1, "real"), Value::Float(f64::INFINITY));
    assert_eq!(
        get(0, "money"),
        Value::Tag(
            4,
            Box::new(Value::Array(vec![
                Value::Integer((-2).into()),
                Value::Integer((-1230).into())
            ]))
        )
    );
    let Value::Tag(4, wide) = get(1, "wide") else {
        panic!("a decimal fraction");
    };
    assert!(matches!(&*wide, Value::Array(a) if matches!(a[1], Value::Tag(3, _))));
    assert!(
        matches!(get(0, "uuid"), Value::Tag(37, b) if matches!(*b, Value::Bytes(ref v) if v.len() == 16))
    );
    assert_eq!(
        get(0, "day"),
        Value::Tag(1004, Box::new(Value::Text("2023-12-08".into())))
    );
    assert_eq!(get(1, "day"), Value::Text("-5877641-06-23".into()));
    assert_eq!(
        get(0, "at"),
        Value::Tag(
            0,
            Box::new(Value::Text("2023-12-08T01:46:40.123456Z".into()))
        )
    );
    assert_eq!(
        get(1, "at"),
        Value::Text("294247-01-10T04:00:54.775807Z".into())
    );
    assert_eq!(get(0, "bytes"), Value::Bytes(vec![0, 255, 16]));
    assert_eq!(get(1, "uuid"), Value::Null);
    assert_eq!(
        get(2, "__data_avalanche_unchanged"),
        Value::Array(vec![Value::Text("big".into())])
    );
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
    let bytes = bytes::Bytes::from(encode(&l, Encoding::Parquet).unwrap());
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
    let metadata = builder.metadata().clone();
    let read_schema = builder.schema().clone();
    let got: Vec<RecordBatch> = builder.build().unwrap().map(Result::unwrap).collect();
    let want = row_batches(&l).unwrap();
    for (name, tag) in [("uuid", "uuid"), ("clock", "time")] {
        let field = read_schema.field_with_name(name).unwrap();
        assert_eq!(field.data_type(), &arrow_schema::DataType::Utf8, "{name}");
        assert_eq!(
            field
                .metadata()
                .get(data_avalanche_core::LOGICAL_TAG)
                .map(String::as_str),
            Some(tag),
            "{name}"
        );
    }
    let logical = |path: &str| {
        let column = metadata
            .file_metadata()
            .schema_descr()
            .columns()
            .iter()
            .find(|c| c.path().string() == path)
            .unwrap_or_else(|| panic!("no column {path}"))
            .clone();
        column.logical_type_ref().cloned()
    };
    use parquet::basic::LogicalType;
    // D-M19e.1: `uuid` and `time` as text, nested ones in the before-image too; `json` as JSON.
    for prefix in ["", "__data_avalanche_before."] {
        assert_eq!(logical(&format!("{prefix}uuid")), Some(LogicalType::String));
        assert_eq!(
            logical(&format!("{prefix}clock")),
            Some(LogicalType::String)
        );
        assert_eq!(logical(&format!("{prefix}doc")), Some(LogicalType::Json));
    }
    let texts = |name: &str| -> Vec<Option<String>> {
        got.iter()
            .flat_map(|b| {
                b.column_by_name(name)
                    .unwrap()
                    .as_string::<i32>()
                    .iter()
                    .map(|v| v.map(str::to_owned))
                    .collect::<Vec<_>>()
            })
            .collect()
    };
    let uuid = Some("01234567-89ab-cdef-0123-456789abcdef".to_owned());
    assert_eq!(texts("uuid"), [uuid.clone(), None, uuid, None, None]);
    let clock = Some("12:34:56.000001".to_owned());
    assert_eq!(
        texts("clock"),
        [
            clock.clone(),
            Some("838:59:59.000000".into()),
            clock,
            None,
            None
        ]
    );
    // Every other column as the row batches have it.
    let retyped = ["uuid", "clock", "__data_avalanche_before"];
    assert_eq!(got.len(), want.len());
    for (g, w) in got.iter().zip(&want) {
        for (f, b) in w.schema().fields().iter().zip(w.columns()) {
            if retyped.contains(&f.name().as_str()) {
                continue;
            }
            let a = g.column_by_name(f.name()).unwrap();
            assert!(same(a, b), "{}: {a:?} != {b:?}", f.name());
        }
    }
}

#[test]
fn an_avro_file_writes_time_as_text_and_keeps_the_uuid_type() {
    use arrow_avro::reader::ReaderBuilder;
    let bytes = encode(&log(), Encoding::Avro).unwrap();
    let header = String::from_utf8_lossy(&bytes).into_owned();
    assert!(header.contains(r#""logicalType":"uuid""#));
    assert!(!header.contains("time-micros"), "no Avro time type");
    let batches: Vec<RecordBatch> = ReaderBuilder::new()
        .build(Cursor::new(bytes))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let clock = batches[0]
        .column_by_name("clock")
        .unwrap()
        .as_string::<i32>();
    assert_eq!(clock.value(1), "838:59:59.000000");
}

#[test]
fn a_list_of_uuids_or_times_is_text_in_parquet() {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let t = TableSchema::new(
        TableRef::new("public", "lists"),
        vec![
            ColumnSchema::new("id", V::Int64, "bigint").not_null(),
            ColumnSchema::new("ids", V::Array(Box::new(V::Uuid)), "uuid[]"),
            ColumnSchema::new("at", V::Array(Box::new(V::Time)), "time[]"),
        ],
        vec!["id".into()],
    )
    .unwrap();
    let mut tl = TableLog::new(t);
    let row = Row(vec![
        ("id".into(), C::Int64(1)),
        (
            "ids".into(),
            C::Array {
                element_type: V::Uuid,
                values: vec![C::Uuid(uuid::Uuid::from_u128(1)), C::Null],
            },
        ),
        (
            "at".into(),
            C::Array {
                element_type: V::Time,
                values: vec![C::Time(-3_020_399_000_000)],
            },
        ),
    ]);
    let mut e = event(Op::Insert, None, Some(row), 10);
    e.table = TableRef::new("public", "lists");
    tl.apply(&e).unwrap();
    tl.commit_txn(
        &SourcePosition::Pg(Lsn(1000)),
        &SourcePosition::Pg(Lsn(1001)),
        true,
    );
    let range = PositionRange {
        start: SourcePosition::Pg(Lsn(1)),
        end: SourcePosition::Pg(Lsn(2000)),
        last_change: SourcePosition::Pg(Lsn(1001)),
    };
    let lineage = Lineage {
        source_db: "shop".into(),
        pipeline: "p1".into(),
    };
    let l = tl.flush(&lineage, range, None);
    let bytes = bytes::Bytes::from(encode(&l, Encoding::Parquet).unwrap());
    let b = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let ids = b.column_by_name("ids").unwrap().as_list::<i32>().value(0);
    let ids = ids.as_string::<i32>();
    assert_eq!(ids.value(0), "00000000-0000-0000-0000-000000000001");
    assert!(ids.is_null(1));
    let at = b.column_by_name("at").unwrap().as_list::<i32>().value(0);
    assert_eq!(at.as_string::<i32>().value(0), "-838:59:59.000000");
}

#[test]
fn a_log_is_split_by_the_utc_day_of_its_commit_time() {
    // Insert 1 on 2023-12-07 at 23:59:59.999999 UTC, insert 2 on 2023-12-08, insert 3 back on
    // 2023-12-07 (a later run of the first day), in one transaction each.
    let day = 19_700_i64; // 2023-12-08
    let midnight = day * 86_400_000_000;
    let mut tl = TableLog::new(table());
    for (n, (id, ts)) in [(1, midnight - 1), (2, midnight), (3, midnight - 2)]
        .into_iter()
        .enumerate()
    {
        let mut e = event(Op::Insert, None, Some(row(typical(id))), 10 + n as u64);
        e.commit_ts_micros = ts;
        e.source_pos = SourcePosition::Pg(Lsn(1000 + n as u64));
        tl.apply(&e).unwrap();
        let at = SourcePosition::Pg(Lsn(1000 + n as u64));
        tl.commit_txn(&at, &SourcePosition::Pg(Lsn(1001 + n as u64)), true);
    }
    let range = PositionRange {
        start: SourcePosition::Pg(Lsn(1)),
        end: SourcePosition::Pg(Lsn(2000)),
        last_change: SourcePosition::Pg(Lsn(1003)),
    };
    let lineage = Lineage {
        source_db: "shop".into(),
        pipeline: "p1".into(),
    };
    let l = tl.flush(&lineage, range, None);
    let files = encode_days(&l, Encoding::Jsonl).unwrap();
    let days: Vec<i64> = files.iter().map(|(d, _)| *d).collect();
    assert_eq!(days, [day - 1, day]);
    let ids = |bytes: &[u8]| -> Vec<i64> {
        json_lines(bytes)
            .iter()
            .map(|v| v["id"].as_i64().unwrap())
            .collect()
    };
    assert_eq!(ids(&files[0].1), [1, 3]);
    assert_eq!(ids(&files[1].1), [2]);
    assert!(encode_days(&empty(), Encoding::Parquet).unwrap().is_empty());
}

/// Equal values: a struct's children compared one by one, without their fields' metadata (the
/// Parquet file's carry the format's own `uuid` and `json` types).
fn same(a: &arrow_array::ArrayRef, b: &arrow_array::ArrayRef) -> bool {
    match (a.as_struct_opt(), b.as_struct_opt()) {
        (Some(x), Some(y)) => {
            x.null_count() == y.null_count()
                && (0..x.len()).all(|i| x.is_null(i) == y.is_null(i))
                && x.columns().len() == y.columns().len()
                && x.columns().iter().zip(y.columns()).all(|(c, d)| same(c, d))
        }
        _ => a == b,
    }
}

#[test]
fn a_log_without_events_is_an_empty_file() {
    let l = empty();
    assert_eq!(encode(&l, Encoding::Jsonl).unwrap(), b"");
    assert_eq!(encode(&l, Encoding::Jsona).unwrap(), b"[]");
    assert_eq!(encode(&l, Encoding::Cbor).unwrap(), b"");
    let csv = String::from_utf8(encode(&l, Encoding::Csv).unwrap()).unwrap();
    assert_eq!(csv.lines().count(), 1);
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
fn odd_column_names_are_escaped_in_json_and_csv() {
    let t = TableSchema::new(
        TableRef::new("public", "odd"),
        vec![
            ColumnSchema::new("id", V::Int64, "bigint").not_null(),
            ColumnSchema::new("say \"hi\", ok", V::Text, "text"),
        ],
        vec!["id".into()],
    )
    .unwrap();
    let mut log = TableLog::new(t);
    let row = Row(vec![
        ("id".into(), C::Int64(1)),
        ("say \"hi\", ok".into(), C::Text("v".into())),
    ]);
    log.apply(&CdcEvent {
        table: TableRef::new("public", "odd"),
        ..event(Op::Insert, None, Some(row), 1)
    })
    .unwrap();
    log.commit_txn(
        &SourcePosition::Pg(Lsn(1000)),
        &SourcePosition::Pg(Lsn(1001)),
        true,
    );
    let range = PositionRange {
        start: SourcePosition::Pg(Lsn(1)),
        end: SourcePosition::Pg(Lsn(2000)),
        last_change: SourcePosition::Pg(Lsn(1001)),
    };
    let lineage = Lineage {
        source_db: "shop".into(),
        pipeline: "p1".into(),
    };
    let l = log.flush(&lineage, range, None);
    let events = json_lines(&encode(&l, Encoding::Jsonl).unwrap());
    assert_eq!(events[0]["say \"hi\", ok"], "v");
    let bytes = encode(&l, Encoding::Csv).unwrap();
    let mut r = csv::Reader::from_reader(bytes.as_slice());
    assert_eq!(&r.headers().unwrap()[1], "say \"hi\", ok");
    assert_eq!(&r.records().next().unwrap().unwrap()[1], "v");
}

#[test]
fn a_log_of_several_batches_keeps_their_order() {
    let mut l = log();
    let first = l.events[0].clone();
    l.events.push(first);
    let ids = |e: &[serde_json::Value]| -> Vec<serde_json::Value> {
        e.iter().map(|v| v["id"].clone()).collect()
    };
    let events = json_lines(&encode(&l, Encoding::Jsonl).unwrap());
    assert_eq!(
        ids(&events),
        serde_json::json!([1, 2, 1, 2, null, 1, 2, 1, 2, null])
            .as_array()
            .unwrap()
            .clone()
    );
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

#[test]
fn a_full_before_image_is_written_in_every_encoding() {
    use arrow_avro::reader::ReaderBuilder;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let mut log = TableLog::new(table());
    let mut after = typical(1);
    after[1] = C::Bool(false);
    log.apply(&event(
        Op::Update,
        Some(row(typical(1))),
        Some(row(after)),
        10,
    ))
    .unwrap();
    log.commit_txn(
        &SourcePosition::Pg(Lsn(1000)),
        &SourcePosition::Pg(Lsn(1001)),
        true,
    );
    let range = PositionRange {
        start: SourcePosition::Pg(Lsn(1)),
        end: SourcePosition::Pg(Lsn(2000)),
        last_change: SourcePosition::Pg(Lsn(1001)),
    };
    let lineage = Lineage {
        source_db: "shop".into(),
        pipeline: "p1".into(),
    };
    let l = log.flush(&lineage, range, None);
    let before_col = "__data_avalanche_before";

    let jsonl = json_lines(&encode(&l, Encoding::Jsonl).unwrap());
    assert_eq!(jsonl.len(), 1);
    assert_eq!(jsonl[0][before_col]["money"], "-12.30");
    assert_eq!(
        jsonl[0][before_col]["uuid"],
        "01234567-89ab-cdef-0123-456789abcdef"
    );
    assert_eq!(jsonl[0][before_col]["flag"], true);
    assert_eq!(jsonl[0]["flag"], false);
    let array: serde_json::Value =
        serde_json::from_slice(&encode(&l, Encoding::Jsona).unwrap()).unwrap();
    assert_eq!(array[0][before_col]["money"], "-12.30");

    let bytes = encode(&l, Encoding::Parquet).unwrap();
    let got: Vec<RecordBatch> = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .unwrap()
        .build()
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let before = got[0].column_by_name(before_col).unwrap().as_struct();
    assert!(before.is_valid(0));
    let text = |name: &str| {
        before
            .column_by_name(name)
            .unwrap()
            .as_string::<i32>()
            .value(0)
            .to_owned()
    };
    assert_eq!(text("uuid"), "01234567-89ab-cdef-0123-456789abcdef");
    assert_eq!(text("clock"), "12:34:56.000001");
    let flag = before.column_by_name("flag").unwrap().as_boolean();
    assert!(flag.value(0));

    let avro: Vec<RecordBatch> = ReaderBuilder::new()
        .build(Cursor::new(encode(&l, Encoding::Avro).unwrap()))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(avro.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert!(
        avro[0]
            .column_by_name(before_col)
            .unwrap()
            .as_struct()
            .is_valid(0)
    );

    let bytes = encode(&l, Encoding::Cbor).unwrap();
    let mut cursor = Cursor::new(bytes.as_slice());
    let Value::Map(m) = ciborium::from_reader::<Value, _>(&mut cursor).unwrap() else {
        panic!("an event is a map");
    };
    assert_eq!(cursor.position() as usize, bytes.len(), "one event");
    let before = &m
        .iter()
        .find(|(k, _)| k.as_text() == Some(before_col))
        .unwrap()
        .1;
    assert!(matches!(before, Value::Map(f) if !f.is_empty()));

    let bytes = encode(&l, Encoding::Csv).unwrap();
    let mut r = csv::Reader::from_reader(bytes.as_slice());
    let at = r
        .headers()
        .unwrap()
        .iter()
        .position(|h| h == before_col)
        .unwrap();
    let rec = r.records().next().unwrap().unwrap();
    let before: serde_json::Value = serde_json::from_str(&rec[at]).unwrap();
    assert!(before.is_object());
    assert_eq!(before["money"], "-12.30");
}
