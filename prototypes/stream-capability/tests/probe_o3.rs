//! O3 (`doc/research/Sources_and_Sinks_Expansion.md` §6 O-P4, §11; `Type_Mapping.md` Hop 3c's
//! reader caveat): do the common readers read what `data-avalanche-codec` writes?
//!
//! The probe writes the row envelope with the codec, in the object-store sink's Hive layout
//! (`<encoding>/app/<table>/dt=<day>/part-<n>.<ext>`), into `target/o3/data`:
//! - `orders`: two files, the second after a column was added (`note`), with `uuid`, `json`,
//!   `numeric`, the time types, an update with its before-image and a delete;
//! - one table per edge value, a row each: MySQL's `time` at ±838:59:59, PostgreSQL's clamped
//!   `±infinity` dates (`i32` days) and timestamps (`i64` µs, with and without a zone).
//!
//! It then runs the readers in containers, the directory mounted read-only, and prints what each
//! read: DuckDB 2.0.1 (`duckdb/duckdb:2.0.1`; `union_by_name`, `hive_partitioning`, the `avro`
//! extension installed at run time) and Spark 4.3.0 (`apache/spark:4.3.0-python3`;
//! `mergeSchema`, `spark-avro` fetched from Maven Central at run time), `o3/read_spark.py`.
#![cfg(feature = "o3")]

use std::path::{Path, PathBuf};
use std::process::Command;

use data_avalanche_codec::{Encoding, encode};
use data_avalanche_core::position::Lsn;
use data_avalanche_core::{
    CdcEvent, ColumnSchema, ColumnValue as C, ColumnValueType as V, Decimal, Op, PositionRange,
    Row, SourcePosition, SourceSeq, TableChangeLog, TableRef, TableSchema,
};
use data_avalanche_pipeline::{Lineage, TableLog};

const DUCKDB: &str = "duckdb/duckdb:2.0.1";
const SPARK: &str = "apache/spark:4.3.0-python3";
const SPARK_AVRO: &str = "org.apache.spark:spark-avro_2.13:4.3.0";

/// 2026-12-17 and 2026-12-18, as days and as 10:00 UTC in microseconds.
const DAY_1: i64 = 20_804;
const DAY_2: i64 = 20_805;
fn ten_am(day: i64) -> i64 {
    day * 86_400_000_000 + 10 * 3_600_000_000
}

const ENCODINGS: [(Encoding, &str); 4] = [
    (Encoding::Parquet, "parquet"),
    (Encoding::Jsonl, "jsonl"),
    (Encoding::Csv, "csv"),
    (Encoding::Avro, "avro"),
];

fn orders_columns(with_note: bool) -> Vec<ColumnSchema> {
    let mut c = vec![
        ColumnSchema::new("id", V::Int64, "bigint").not_null(),
        ColumnSchema::new("name", V::Text, "text"),
        ColumnSchema::new("uid", V::Uuid, "uuid"),
        ColumnSchema::new("doc", V::Json, "jsonb"),
        ColumnSchema::new(
            "amount",
            V::Numeric {
                precision: 10,
                scale: 2,
            },
            "numeric(10,2)",
        ),
        ColumnSchema::new("at", V::Timestamp { with_tz: true }, "timestamptz"),
        ColumnSchema::new("day", V::Date, "date"),
        ColumnSchema::new("clock", V::Time, "time"),
    ];
    if with_note {
        c.push(ColumnSchema::new("note", V::Text, "text"));
    }
    c
}

fn orders_row(id: i64, name: &str, note: Option<&str>) -> Row {
    let mut values = vec![
        C::Int64(id),
        C::Text(name.into()),
        C::Uuid(uuid::Uuid::from_u128(
            0x0123_4567_89ab_cdef_0000_0000_0000_0000 + id as u128,
        )),
        C::Json(serde_json::json!({"id": id, "tags": ["a", "b"]})),
        C::Numeric(Decimal::new(1234 + id as i128, 2)),
        C::Timestamp {
            micros: 1_702_000_000_123_456,
            with_tz: true,
        },
        C::Date(19_699),
        C::Time(45_296_000_001),
    ];
    let mut names: Vec<String> = orders_columns(note.is_some())
        .into_iter()
        .map(|c| c.name)
        .collect();
    if let Some(n) = note {
        values.push(C::Text(n.into()));
    } else {
        names.truncate(values.len());
    }
    Row(names.into_iter().zip(values).collect())
}

/// `orders` without its `uuid` and `time` columns, which some readers refuse outright: the
/// added column is then the only thing a reader has to get right.
const BASIC_DROPS: [&str; 2] = ["uid", "clock"];

fn basic_columns(with_note: bool) -> Vec<ColumnSchema> {
    orders_columns(with_note)
        .into_iter()
        .filter(|c| !BASIC_DROPS.contains(&c.name.as_str()))
        .collect()
}

fn basic_row(id: i64, name: &str, note: Option<&str>) -> Row {
    Row(orders_row(id, name, note)
        .0
        .into_iter()
        .filter(|(n, _)| !BASIC_DROPS.contains(&n.as_str()))
        .collect())
}

fn key(id: i64) -> Row {
    Row(vec![("id".into(), C::Int64(id))])
}

fn table(name: &str, columns: Vec<ColumnSchema>) -> TableSchema {
    TableSchema::new(TableRef::new("app", name), columns, vec!["id".into()]).unwrap()
}

/// One transaction of `events` (op, before, after) at `lsn`, committed at `ts`, as the codec's
/// input.
fn log(
    schema: TableSchema,
    events: Vec<(Op, Option<Row>, Option<Row>)>,
    lsn: u64,
    ts: i64,
) -> TableChangeLog {
    let t = schema.table().clone();
    let mut log = TableLog::new(schema);
    for (n, (op, before, after)) in events.into_iter().enumerate() {
        log.apply(&CdcEvent {
            op,
            table: t.clone(),
            before,
            after,
            source_pos: SourcePosition::Pg(Lsn(lsn)),
            change_seq: SourceSeq::Pg(Lsn(lsn + n as u64)),
            xid: lsn,
            commit_ts_micros: ts,
        })
        .unwrap();
    }
    let at = SourcePosition::Pg(Lsn(lsn));
    log.commit_txn(&at, &SourcePosition::Pg(Lsn(lsn + 100)), true);
    let lineage = Lineage {
        source_db: "shop".into(),
        pipeline: "o3".into(),
    };
    let range = PositionRange {
        start: SourcePosition::Pg(Lsn(lsn - 1)),
        end: SourcePosition::Pg(Lsn(lsn + 100)),
        last_change: SourcePosition::Pg(Lsn(lsn + 100)),
    };
    log.flush(&lineage, range, None)
}

/// The edge tables: a name, the column's type, the value.
fn edges() -> Vec<(&'static str, V, C)> {
    let ts = |micros, with_tz| C::Timestamp { micros, with_tz };
    let tz = V::Timestamp { with_tz: true };
    let ntz = V::Timestamp { with_tz: false };
    let h838 = (838 * 3600 + 59 * 60 + 59) * 1_000_000;
    vec![
        ("time_plus_838h", V::Time, C::Time(h838)),
        ("time_minus_838h", V::Time, C::Time(-h838)),
        ("date_plus_infinity", V::Date, C::Date(i32::MAX)),
        ("date_minus_infinity", V::Date, C::Date(i32::MIN)),
        ("timestamptz_plus_infinity", tz.clone(), ts(i64::MAX, true)),
        ("timestamptz_minus_infinity", tz, ts(i64::MIN, true)),
        ("timestamp_plus_infinity", ntz.clone(), ts(i64::MAX, false)),
        ("timestamp_minus_infinity", ntz, ts(i64::MIN, false)),
        // Controls: an ordinary value of each type, so a failure above is the value's.
        ("time_control", V::Time, C::Time(45_296_000_001)),
        ("date_control", V::Date, C::Date(19_699)),
        (
            "timestamptz_control",
            V::Timestamp { with_tz: true },
            ts(1_702_000_000_123_456, true),
        ),
        (
            "timestamp_control",
            V::Timestamp { with_tz: false },
            ts(1_702_000_000_123_456, false),
        ),
    ]
}

fn write(root: &Path, enc: &str, table: &str, day: i64, part: u32, bytes: &[u8]) {
    let (y, m, d) = data_avalanche_core::civil_from_days(day);
    let dir = root.join(format!("{enc}/app/{table}/dt={y:04}-{m:02}-{d:02}"));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(format!("part-{part:05}.{enc}")), bytes).unwrap();
}

fn write_files(root: &Path) {
    let _ = std::fs::remove_dir_all(root);
    write_orders(root, "orders", orders_columns, orders_row);
    write_orders(root, "orders_basic", basic_columns, basic_row);
    write_edges(root);
}

/// Two files of one table: three events, then three more after `note` was added.
fn write_orders(
    root: &Path,
    name: &str,
    columns: fn(bool) -> Vec<ColumnSchema>,
    orders_row: fn(i64, &str, Option<&str>) -> Row,
) {
    let v1 = table(name, columns(false));
    let v2 = table(name, columns(true));
    let first = log(
        v1,
        vec![
            (Op::Insert, None, Some(orders_row(1, "one", None))),
            (Op::Insert, None, Some(orders_row(2, "two", None))),
            (
                Op::Update,
                Some(orders_row(1, "one", None)),
                Some(orders_row(1, "uno", None)),
            ),
        ],
        1000,
        ten_am(DAY_1),
    );
    let second = log(
        v2,
        vec![
            (
                Op::Insert,
                None,
                Some(orders_row(3, "three", Some("added"))),
            ),
            (Op::Update, None, Some(orders_row(2, "dos", Some("n2")))),
            (Op::Delete, Some(key(1)), None),
        ],
        2000,
        ten_am(DAY_2),
    );
    for (enc, ext) in ENCODINGS {
        write(root, ext, name, DAY_1, 1, &encode(&first, enc).unwrap());
        write(root, ext, name, DAY_2, 2, &encode(&second, enc).unwrap());
    }
}

fn write_edges(root: &Path) {
    for (name, ty, value) in edges() {
        let schema = table(
            name,
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("v", ty, "edge"),
            ],
        );
        let row = Row(vec![("id".into(), C::Int64(1)), ("v".into(), value)]);
        let l = log(
            schema,
            vec![(Op::Insert, None, Some(row))],
            3000,
            ten_am(DAY_2),
        );
        for (enc, ext) in [(Encoding::Parquet, "parquet"), (Encoding::Avro, "avro")] {
            write(root, ext, name, DAY_2, 1, &encode(&l, enc).unwrap());
        }
    }
}

fn target() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/o3")
}

fn docker(args: &[&str]) -> (bool, String) {
    let out = Command::new("docker").args(args).output().expect("docker");
    let mut text = String::from_utf8_lossy(&out.stdout).into_owned();
    let err = String::from_utf8_lossy(&out.stderr);
    if !out.status.success() {
        text.push_str(&err);
    }
    (out.status.success(), text)
}

/// One DuckDB statement over the mounted files; the avro extension is installed once into
/// `target/o3/duckdb-ext` and loaded from there.
fn duckdb(sql: &str) -> (bool, String) {
    let t = target();
    let data = format!("{}:/data:ro", t.join("data").display());
    let ext = format!("{}:/ext", t.join("duckdb-ext").display());
    let script = format!("SET extension_directory='/ext'; INSTALL avro; LOAD avro; {sql}");
    docker(&[
        "run", "--rm", "-v", &data, "-v", &ext, DUCKDB, "/duckdb", "-json", "-c", &script,
    ])
}

/// The JSON results in DuckDB's output (`-json` prints one array per statement), without the
/// CLI's warnings.
fn json_only(s: &str) -> String {
    let s: String = s
        .split('\u{1b}')
        .map(|p| p.split_once('m').map_or(p, |(_, r)| r))
        .collect();
    s.lines()
        .filter(|l| l.trim_start().starts_with('[') || l.trim_start().starts_with('{'))
        .collect::<Vec<_>>()
        .join(" ")
}

fn first_line(s: &str) -> String {
    s.lines()
        .find(|l| l.contains("Error") || l.contains("error"))
        .unwrap_or_else(|| s.lines().next().unwrap_or(""))
        .chars()
        .take(300)
        .collect()
}

#[test]
fn o3_readers_read_the_codec_files() {
    let t = target();
    write_files(&t.join("data"));
    std::fs::create_dir_all(t.join("duckdb-ext")).unwrap();
    std::fs::create_dir_all(t.join("ivy")).unwrap();

    println!("== DuckDB 2.0.1: orders and orders_basic, across the added column");
    for table in ["orders", "orders_basic"] {
        let readers = [
            (
                "parquet",
                format!(
                    "read_parquet('/data/parquet/app/{table}/*/*.parquet', union_by_name=true, hive_partitioning=true)"
                ),
            ),
            (
                "jsonl",
                format!(
                    "read_json('/data/jsonl/app/{table}/*/*.jsonl', format='newline_delimited', union_by_name=true, hive_partitioning=true)"
                ),
            ),
            (
                "csv",
                format!(
                    "read_csv('/data/csv/app/{table}/*/*.csv', union_by_name=true, hive_partitioning=true)"
                ),
            ),
            (
                "avro",
                format!(
                    "read_avro('/data/avro/app/{table}/*/*.avro', union_by_name=true, hive_partitioning=true)"
                ),
            ),
        ];
        let wanted = [
            "id", "_op", "name", "note", "dt", "uid", "doc", "amount", "clock", "day", "at",
        ];
        for (enc, from) in readers {
            let cols: Vec<String> = wanted
                .iter()
                .filter(|c| table == "orders" || !BASIC_DROPS.contains(c))
                .map(|c| format!("CAST(\"{c}\" AS VARCHAR) AS \"{c}\""))
                .collect();
            let (ok, out) = duckdb(&format!(
                "SELECT string_agg(column_name || ':' || column_type, ', ') AS types \
                 FROM (DESCRIBE SELECT * FROM {from}) WHERE column_name NOT LIKE '\\_%' ESCAPE '\\'; \
                 SELECT {} FROM {from} ORDER BY _seq;",
                cols.join(", ")
            ));
            let shown = if ok {
                json_only(&out)
            } else {
                first_line(&out)
            };
            println!("O3 duckdb {enc} {table}: ok={ok} {shown}");
            // By name, across the added column: the new rows carry `note`, the old ones NULL.
            assert!(ok, "DuckDB {enc} {table}");
            assert!(
                shown.contains(r#""name":"three","note":"added""#),
                "DuckDB {enc} {table}"
            );
            assert!(
                shown.contains(r#""name":"one","note":null"#),
                "DuckDB {enc} {table}"
            );
        }
    }

    println!("== DuckDB 2.0.1: edge values");
    for (name, _, _) in edges() {
        for (enc, f) in [("parquet", "read_parquet"), ("avro", "read_avro")] {
            let (ok, out) = duckdb(&format!(
                "SELECT typeof(v) AS t, CAST(v AS VARCHAR) AS v FROM {f}('/data/{enc}/app/{name}/*/*.{enc}');"
            ));
            let shown = if ok {
                json_only(&out)
            } else {
                first_line(&out)
            };
            println!("O3 duckdb {enc} {name}: ok={ok} {shown}");
        }
    }

    if std::env::var("O3_SKIP_SPARK").is_ok_and(|v| v == "1") {
        return;
    }
    println!("== Spark 4.3.0");
    let data = format!("{}:/data:ro", t.join("data").display());
    let probe = format!(
        "{}:/probe:ro",
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("o3")
            .display()
    );
    let ivy = format!("{}:/ivy", t.join("ivy").display());
    for (pass, time_type) in [("default", "false"), ("timeType", "true")] {
        let conf = format!("spark.sql.timeType.enabled={time_type}");
        let (ok, out) = docker(&[
            "run",
            "--rm",
            "-v",
            &data,
            "-v",
            &probe,
            "-v",
            &ivy,
            SPARK,
            "/opt/spark/bin/spark-submit",
            "--conf",
            "spark.jars.ivy=/ivy",
            "--conf",
            "spark.driver.extraJavaOptions=-Duser.timezone=UTC",
            "--conf",
            &conf,
            "--packages",
            SPARK_AVRO,
            "/probe/read_spark.py",
            pass,
        ]);
        for line in out.lines().filter(|l| l.starts_with("O3 ")) {
            println!("{line}");
        }
        if !ok {
            println!("spark-submit failed: {}", first_line(&out));
        }
        assert!(ok, "spark-submit failed");
    }
}
