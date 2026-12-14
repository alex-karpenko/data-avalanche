//! O2 (Sources_and_Sinks_Expansion.md §11): every Arrow type the pipeline builds
//! (`data-avalanche-core` `columnar.rs`) through the writers the codec crate would use, on the
//! workspace's arrow line (59): Parquet, arrow-json (lines and array), arrow-avro (container file
//! and Confluent-framed rows), and CBOR (ciborium) for the binary JSON encoding.
//!
//! Each writer writes one batch: a row of ordinary values, a row of edge values (`u64::MAX` as
//! `decimal(20,0)`, 38-digit decimals, NaN and infinities, the epoch's extremes) and a row of
//! nulls. The batch is read back with the same schema and compared column by column. The verdict
//! table is printed; the assertions pin what was measured, so a crate update that changes a
//! verdict fails here.

#![cfg(feature = "o2")]

use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::builder::{Int64Builder, ListBuilder, StringBuilder};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray,
    Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};

const ROWS: usize = 3;

fn schema() -> SchemaRef {
    let list_i64 = DataType::List(Arc::new(Field::new("element", DataType::Int64, true)));
    let list_list_text = DataType::List(Arc::new(Field::new(
        "element",
        DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
        true,
    )));
    Arc::new(Schema::new(vec![
        Field::new("bool", DataType::Boolean, true),
        Field::new("int16", DataType::Int16, true),
        Field::new("int32", DataType::Int32, true),
        Field::new("int64", DataType::Int64, true),
        Field::new("float32", DataType::Float32, true),
        Field::new("float64", DataType::Float64, true),
        Field::new("decimal_10_2", DataType::Decimal128(10, 2), true),
        Field::new("uint64_as_decimal_20_0", DataType::Decimal128(20, 0), true),
        Field::new("decimal_38_10", DataType::Decimal128(38, 10), true),
        Field::new("text", DataType::Utf8, true),
        Field::new("bytes", DataType::Binary, true),
        Field::new("uuid_fixed16", DataType::FixedSizeBinary(16), true),
        Field::new("date", DataType::Date32, true),
        Field::new("time_us", DataType::Time64(TimeUnit::Microsecond), true),
        Field::new(
            "timestamp_ntz_us",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new(
            "timestamp_utc_us",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("list_int64", list_i64, true),
        Field::new("list_list_text", list_list_text, true),
    ]))
}

fn batch() -> RecordBatch {
    let uuid = [
        0x12, 0x3e, 0x45, 0x67, 0xe8, 0x9b, 0x12, 0xd3, 0xa4, 0x56, 0x42, 0x66, 0x14, 0x17, 0x40,
        0x00,
    ];
    let max38 = 10i128.pow(38) - 1;
    // The element field is named as the core names it (`columnar.rs` `LIST_ELEMENT`).
    let text_list = DataType::List(Arc::new(Field::new("element", DataType::Utf8, true)));
    let mut nested = ListBuilder::new(
        ListBuilder::new(StringBuilder::new()).with_field(Arc::new(Field::new(
            "element",
            DataType::Utf8,
            true,
        ))),
    )
    .with_field(Arc::new(Field::new("element", text_list, true)));
    let mut ints = ListBuilder::new(Int64Builder::new()).with_field(Arc::new(Field::new(
        "element",
        DataType::Int64,
        true,
    )));
    ints.values().append_value(1);
    ints.values().append_null();
    ints.values().append_value(3);
    ints.append(true);
    ints.append(true);
    ints.append(false);
    nested.values().values().append_value("a");
    nested.values().values().append_null();
    nested.values().append(true);
    nested.values().append(true); // an empty inner list
    nested.append(true);
    nested.values().values().append_value("ü→😀");
    nested.values().append(true);
    nested.append(true);
    nested.append(false);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
        Arc::new(Int16Array::from(vec![Some(1), Some(i16::MIN), None])),
        Arc::new(Int32Array::from(vec![Some(1), Some(i32::MIN), None])),
        Arc::new(Int64Array::from(vec![Some(1), Some(i64::MIN), None])),
        Arc::new(Float32Array::from(vec![Some(1.5), Some(f32::NAN), None])),
        Arc::new(Float64Array::from(vec![
            Some(f64::INFINITY),
            Some(f64::NAN),
            None,
        ])),
        Arc::new(
            Decimal128Array::from(vec![Some(12345), Some(-9_999_999_999), None])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        ),
        Arc::new(
            Decimal128Array::from(vec![Some(1), Some(u64::MAX as i128), None])
                .with_precision_and_scale(20, 0)
                .unwrap(),
        ),
        Arc::new(
            Decimal128Array::from(vec![Some(1), Some(-max38), None])
                .with_precision_and_scale(38, 10)
                .unwrap(),
        ),
        Arc::new(StringArray::from(vec![
            Some("plain"),
            Some("quote \" \\ \n ü"),
            None,
        ])),
        Arc::new(BinaryArray::from(vec![
            Some(&b"\x00\xff"[..]),
            Some(&b""[..]),
            None,
        ])),
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                vec![Some(uuid), Some([0u8; 16]), None].into_iter(),
                16,
            )
            .unwrap(),
        ),
        Arc::new(Date32Array::from(vec![Some(0), Some(-719_162), None])), // 0001-01-01
        Arc::new(Time64MicrosecondArray::from(vec![
            Some(0),
            Some(86_399_999_999),
            None,
        ])),
        Arc::new(TimestampMicrosecondArray::from(vec![
            Some(1_765_000_000_123_456),
            Some(-62_135_596_800_000_000), // 0001-01-01T00:00:00
            None,
        ])),
        Arc::new(
            TimestampMicrosecondArray::from(vec![
                Some(1_765_000_000_123_456),
                Some(253_402_300_799_999_999), // 9999-12-31T23:59:59.999999
                None,
            ])
            .with_timezone("UTC"),
        ),
        Arc::new(ints.finish()),
        Arc::new(nested.finish()),
    ];
    RecordBatch::try_new(schema(), columns).unwrap()
}

/// Per column: `ok`, or what differs. NaN compares equal to NaN here (bit-for-bit is too strict
/// for a format that can't keep a payload).
fn compare(expected: &RecordBatch, got: &RecordBatch) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for (i, field) in expected.schema().fields().iter().enumerate() {
        let name = field.name().clone();
        let Some(actual) = got.column_by_name(&name) else {
            out.insert(name, "column missing".into());
            continue;
        };
        let want = expected.column(i);
        let verdict = if actual.data_type() != want.data_type() {
            let values = if shown(want) == shown(actual) {
                "values equal"
            } else {
                "VALUES DIFFER"
            };
            format!(
                "type {} read back as {}; {values}",
                want.data_type(),
                actual.data_type()
            )
        } else if same(want, actual) {
            "ok".into()
        } else {
            format!("values differ: {:?} vs {:?}", debug(want), debug(actual))
        };
        out.insert(name, verdict);
    }
    out
}

fn same(a: &ArrayRef, b: &ArrayRef) -> bool {
    if a.len() != b.len() {
        return false;
    }
    (0..a.len()).all(|r| {
        if a.is_null(r) || b.is_null(r) {
            return a.is_null(r) == b.is_null(r);
        }
        match a.data_type() {
            DataType::Float32 => {
                let (x, y) = (
                    a.as_any().downcast_ref::<Float32Array>().unwrap().value(r),
                    b.as_any().downcast_ref::<Float32Array>().unwrap().value(r),
                );
                x == y || (x.is_nan() && y.is_nan())
            }
            DataType::Float64 => {
                let (x, y) = (
                    a.as_any().downcast_ref::<Float64Array>().unwrap().value(r),
                    b.as_any().downcast_ref::<Float64Array>().unwrap().value(r),
                );
                x == y || (x.is_nan() && y.is_nan())
            }
            _ => a.slice(r, 1).to_data() == b.slice(r, 1).to_data(),
        }
    })
}

/// The values as text, whatever the type: compares a value read back under a wider type.
fn shown(a: &ArrayRef) -> Vec<String> {
    let f = arrow_cast::display::ArrayFormatter::try_new(a.as_ref(), &Default::default()).unwrap();
    (0..a.len()).map(|r| f.value(r).to_string()).collect()
}

fn debug(a: &ArrayRef) -> String {
    let s = format!("{a:?}");
    s.chars().filter(|c| !c.is_whitespace()).take(160).collect()
}

fn print(writer: &str, verdicts: &BTreeMap<String, String>) {
    println!("\n== {writer}");
    for (column, verdict) in verdicts {
        println!("  {column:<24} {verdict}");
    }
}

fn not_ok(verdicts: &BTreeMap<String, String>) -> Vec<&str> {
    verdicts
        .iter()
        .filter(|(_, v)| v.as_str() != "ok")
        .map(|(c, _)| c.as_str())
        .collect()
}

#[test]
fn o2_parquet_round_trips_every_type() {
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::basic::{Compression, ZstdLevel};
    use parquet::file::properties::WriterProperties;

    let b = batch();
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut file = Vec::new();
    let mut w = ArrowWriter::try_new(&mut file, b.schema(), Some(props)).unwrap();
    w.write(&b).unwrap();
    w.close().unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(file))
        .unwrap()
        .build()
        .unwrap();
    let got: Vec<RecordBatch> = reader.map(Result::unwrap).collect();
    assert_eq!(got.len(), 1);
    let verdicts = compare(&b, &got[0]);
    print("parquet (zstd)", &verdicts);
    assert!(
        not_ok(&verdicts).is_empty(),
        "parquet loses {:?}",
        not_ok(&verdicts)
    );
}

fn json_text<F: arrow_json::writer::JsonFormat>(b: &RecordBatch) -> String {
    let mut out = Vec::new();
    let mut w = arrow_json::WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, F>(&mut out);
    w.write(b).unwrap();
    w.finish().unwrap();
    drop(w);
    String::from_utf8(out).unwrap()
}

fn json_read(text: &str, schema: SchemaRef) -> Result<RecordBatch, String> {
    let mut r = arrow_json::ReaderBuilder::new(schema)
        .build(Cursor::new(text.as_bytes()))
        .map_err(|e| e.to_string())?;
    match r.next() {
        Some(b) => b.map_err(|e| e.to_string()),
        None => Err("no batch".into()),
    }
}

#[test]
fn o2_arrow_json_lines_how_each_type_is_written() {
    let b = batch();
    let text = json_text::<arrow_json::writer::LineDelimited>(&b);
    println!(
        "\n== arrow-json, lines: the edge-value row\n{}",
        text.lines().nth(1).unwrap()
    );
    let verdicts = match json_read(&text, b.schema()) {
        Ok(got) => compare(&b, &got),
        Err(e) => {
            println!("\n== arrow-json, lines: read back as a whole fails: {e}");
            per_column_json(&b)
        }
    };
    print("arrow-json lines (per column)", &verdicts);
    // Measured: NaN and the infinities are written as null, silently.
    assert_eq!(not_ok(&verdicts), ["float32", "float64"]);
    let edge = text.lines().nth(1).unwrap();
    // Decimals and u64::MAX are written as bare JSON numbers: exact for arrow-json reading them
    // back with the schema, rounded by any reader that parses numbers as doubles (JavaScript, jq).
    assert!(
        edge.contains("\"uint64_as_decimal_20_0\":18446744073709551615,"),
        "{edge}"
    );
    assert!(
        edge.contains("\"decimal_38_10\":-9999999999999999999999999999.9999999999,"),
        "{edge}"
    );
    // Bytes and a 16-byte fixed binary are hex text, the uuid without its dashes.
    assert!(
        edge.contains("\"uuid_fixed16\":\"00000000000000000000000000000000\""),
        "{edge}"
    );
    // timestamp without a zone: no suffix; with UTC: `Z`.
    assert!(
        edge.contains("\"timestamp_ntz_us\":\"0001-01-01T00:00:00\""),
        "{edge}"
    );
    assert!(
        edge.contains("\"timestamp_utc_us\":\"9999-12-31T23:59:59.999999Z\""),
        "{edge}"
    );
}

/// Each column alone, so one unreadable column doesn't hide the others' verdicts.
fn per_column_json(b: &RecordBatch) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for (i, f) in b.schema().fields().iter().enumerate() {
        let s = Arc::new(Schema::new(vec![f.as_ref().clone()]));
        let one = RecordBatch::try_new(s.clone(), vec![b.column(i).clone()]).unwrap();
        let text = json_text::<arrow_json::writer::LineDelimited>(&one);
        let v = match json_read(&text, s) {
            Ok(got) => compare(&one, &got).into_values().next().unwrap(),
            Err(e) => format!(
                "read back fails: {e}; written: {}",
                text.replace('\n', " | ")
            ),
        };
        out.insert(f.name().clone(), v);
    }
    out
}

#[test]
fn o2_arrow_json_array_is_one_document() {
    let b = batch();
    let text = json_text::<arrow_json::writer::JsonArray>(&b);
    assert!(
        text.starts_with('[') && text.trim_end().ends_with(']'),
        "{text}"
    );
    println!("\n== arrow-json, array: {} bytes, one document", text.len());
}

#[test]
fn o2_avro_container_file_round_trip() {
    use arrow_avro::reader::ReaderBuilder;
    use arrow_avro::writer::AvroWriter;

    let b = batch();
    let verdicts = per_column(&b, |one| {
        let mut w = AvroWriter::new(Vec::<u8>::new(), one.schema().as_ref().clone())
            .map_err(|e| format!("writer refuses: {e}"))?;
        w.write(one).map_err(|e| format!("write fails: {e}"))?;
        w.finish().map_err(|e| format!("finish fails: {e}"))?;
        let file = w.into_inner();
        let mut r = ReaderBuilder::new()
            .build(Cursor::new(file))
            .map_err(|e| format!("reader refuses: {e}"))?;
        r.next()
            .ok_or("no batch")?
            .map_err(|e| format!("read fails: {e}"))
    });
    print("arrow-avro container file (per column)", &verdicts);
    // Measured: every value survives. Four columns come back under Avro's own type model: int16
    // as int (Avro has no 16-bit int), list elements unnamed ("item"), and UTC as "+00:00".
    assert_eq!(
        not_ok(&verdicts),
        ["int16", "list_int64", "list_list_text", "timestamp_utc_us"]
    );
    for c in not_ok(&verdicts) {
        assert!(
            verdicts[c].ends_with("; values equal"),
            "{c}: {}",
            verdicts[c]
        );
    }
}

fn per_column(
    b: &RecordBatch,
    round_trip: impl Fn(&RecordBatch) -> Result<RecordBatch, String>,
) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for (i, f) in b.schema().fields().iter().enumerate() {
        let s = Arc::new(Schema::new(vec![f.as_ref().clone()]));
        let one = RecordBatch::try_new(s, vec![b.column(i).clone()]).unwrap();
        let v = match round_trip(&one) {
            Ok(got) => compare(&one, &got).into_values().next().unwrap(),
            Err(e) => e,
        };
        out.insert(f.name().clone(), v);
    }
    out
}

#[test]
fn o2_avro_confluent_framed_rows() {
    use arrow_avro::schema::FingerprintStrategy;
    use arrow_avro::writer::WriterBuilder;
    use arrow_avro::writer::format::AvroSoeFormat;

    // The columns the container file accepts (see the test above); a Kafka message is one row.
    let b = batch();
    let keep: Vec<usize> = (0..b.num_columns())
        .filter(|&i| {
            let f = b.schema().field(i).clone();
            let s = Schema::new(vec![f]);
            WriterBuilder::new(s)
                .with_fingerprint_strategy(FingerprintStrategy::Id(42))
                .build_encoder::<AvroSoeFormat>()
                .is_ok()
        })
        .collect();
    let b = b.project(&keep).unwrap();
    let mut enc = WriterBuilder::new(b.schema().as_ref().clone())
        .with_fingerprint_strategy(FingerprintStrategy::Id(42))
        .build_encoder::<AvroSoeFormat>()
        .unwrap();
    enc.encode(&b).unwrap();
    let rows = enc.flush();
    assert_eq!(rows.len(), ROWS);
    for row in rows.iter() {
        assert_eq!(
            &row[..5],
            &[0x00, 0, 0, 0, 42],
            "Confluent framing: magic 0, BE schema id"
        );
    }
    println!(
        "\n== arrow-avro Confluent rows: {} of {} columns encodable, rows of {:?} bytes",
        keep.len(),
        batch().num_columns(),
        rows.iter().map(|r| r.len()).collect::<Vec<_>>()
    );
}

#[test]
fn o2_cbor_keeps_what_json_cannot() {
    use ciborium::value::{Integer, Value};

    let max38: i128 = 10i128.pow(38) - 1;
    // RFC 8949 §3.4.4: a decimal fraction is tag 4 over [exponent, mantissa]; a mantissa past
    // 64 bits is a bignum (tag 2 / tag 3 for negatives, §3.4.3).
    let bignum = |v: i128| {
        let (tag, n) = if v < 0 {
            (3, (-1 - v) as u128)
        } else {
            (2, v as u128)
        };
        let bytes = n.to_be_bytes();
        let first = bytes.iter().position(|&b| b != 0).unwrap_or(15);
        Value::Tag(tag, Box::new(Value::Bytes(bytes[first..].to_vec())))
    };
    let doc = Value::Map(vec![
        (
            Value::Text("u64_max".into()),
            Value::Integer(Integer::from(u64::MAX)),
        ),
        (
            Value::Text("decimal_38_10".into()),
            Value::Tag(
                4,
                Box::new(Value::Array(vec![
                    Value::Integer((-10).into()),
                    bignum(-max38),
                ])),
            ),
        ),
        (Value::Text("nan".into()), Value::Float(f64::NAN)),
        (Value::Text("inf".into()), Value::Float(f64::INFINITY)),
        (Value::Text("bytes".into()), Value::Bytes(vec![0, 255])),
        (
            Value::Text("ts_rfc3339".into()),
            Value::Tag(
                0,
                Box::new(Value::Text("9999-12-31T23:59:59.999999Z".into())),
            ),
        ),
        (
            Value::Text("ts_epoch_micros".into()),
            Value::Integer(Integer::from(253_402_300_799_999_999i64)),
        ),
        (Value::Text("null".into()), Value::Null),
    ]);
    let mut out = Vec::new();
    ciborium::into_writer(&doc, &mut out).unwrap();
    let back: Value = ciborium::from_reader(out.as_slice()).unwrap();
    let Value::Map(entries) = back else {
        panic!("not a map")
    };
    let get = |k: &str| {
        entries
            .iter()
            .find(|(n, _)| n.as_text() == Some(k))
            .unwrap()
            .1
            .clone()
    };
    assert_eq!(get("u64_max"), Value::Integer(Integer::from(u64::MAX)));
    assert!(matches!(get("decimal_38_10"), Value::Tag(4, _)));
    assert!(matches!(get("nan"), Value::Float(f) if f.is_nan()));
    assert!(matches!(get("inf"), Value::Float(f) if f.is_infinite()));
    assert_eq!(get("bytes"), Value::Bytes(vec![0, 255]));
    assert!(matches!(get("ts_rfc3339"), Value::Tag(0, _)));
    println!(
        "\n== cbor (ciborium): one document of {} bytes; tags 0, 2/3, 4 and NaN/inf kept",
        out.len()
    );
}
