//! `reference/type-mapping.md`: how each source type becomes a logical type (Hop 1), and how each
//! sink stores each logical type (Hop 3). The planners can't list their own inputs (PostgreSQL's
//! built-ins are a `match` on OIDs), so the source types are listed here (D-M21f.5); what each one
//! becomes is the planners' answer, and each sink column is the sink's own mapper's or writer's.

use std::collections::BTreeMap;
use std::fmt::{self, Write};

use arrow_schema::DataType;
use data_avalanche_codec::{
    ConnectField, ConnectSchema, ConnectType, Connector, DebeziumSource, DecodeError,
    DecodeOptions, Encoding, Envelope, NumericOverflow, debezium_avro_schemas,
    debezium_protobuf_schemas, decode,
};
use data_avalanche_config::NumericOverflowAction;
use data_avalanche_core::{
    ColumnSchema, ColumnValueType as V, HaltReason, LogicalType, SourcePosition, TableChangeLog,
    TableRef, TableSchema, arrow_type, upsert_schema,
};
use data_avalanche_sink_delta::{NtzAs, delta_type};
use data_avalanche_source_mysql::CatalogColumn;
use data_avalanche_source_pg::{TypeCatalog, TypeInfo};
use parquet::basic::{LogicalType as ParquetLogical, TimeUnit, Type as Physical};
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde_json::Value;

use crate::{BASE, cell, header};

/// What a source type becomes: a logical type, or the halt code planning refuses it with.
#[derive(Debug, Clone, PartialEq)]
enum Target {
    /// `as_text`: the column keeps its source text, as no closer mapping fits.
    Logical {
        logical: LogicalType,
        as_text: bool,
    },
    Halt(&'static str),
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Logical {
                logical,
                as_text: false,
            } => write!(f, "{logical}"),
            Self::Logical {
                logical,
                as_text: true,
            } => write!(f, "{logical} (kept as its text)"),
            Self::Halt(code) => f.write_str(code),
        }
    }
}

impl Target {
    fn logical(logical: LogicalType, as_text: bool) -> Self {
        Self::Logical { logical, as_text }
    }

    fn halt(reason: &HaltReason) -> Self {
        Self::Halt(reason.code())
    }

    /// The table cell: the type in code, or a halt linked to its code on the halt-code page.
    fn cell(&self) -> String {
        match self {
            Self::Logical { logical, as_text } => cell(&format!(
                "`{logical}`{}",
                if *as_text { " (kept as its text)" } else { "" }
            )),
            Self::Halt(code) => format!("halts: {}", halt_link(code)),
        }
    }
}

/// A halt code, linked to its section of the halt-code page.
fn halt_link(code: &str) -> String {
    format!(
        "[`{code}`]({BASE}/reference/halt-codes/#{})",
        code.to_lowercase()
    )
}

/// One row of a source's table: the type as a user writes it, the case it stands for (a setting,
/// a server or a kind of type; empty for none), and what it becomes.
#[derive(Debug, Clone)]
struct Row {
    written: &'static str,
    when: &'static str,
    target: Target,
}

impl Row {
    fn cell(&self) -> String {
        let written = cell(&format!("`{}`", self.written));
        if self.when.is_empty() {
            written
        } else {
            format!("{written} ({})", cell(self.when))
        }
    }
}

/// `numeric_overflow_action: error`, the case of the rows planned under it.
const UNDER_ERROR: &str = "`numeric_overflow_action: error`";

// PostgreSQL ------------------------------------------------------------------------------------

/// A PostgreSQL column type: its OID and `atttypmod`.
struct Pg {
    written: &'static str,
    when: &'static str,
    oid: u32,
    typmod: i32,
}

const fn pg(written: &'static str, oid: u32) -> Pg {
    Pg {
        written,
        when: "",
        oid,
        typmod: -1,
    }
}

/// `numeric(P,S)`'s typmod.
const fn numeric(precision: i32, scale: i32) -> i32 {
    ((precision << 16) | scale) + 4
}

/// The user-defined and extension types' OIDs (the catalog rows [`pg_catalog`] gives).
const MOOD: u32 = 16_385;
const POSITIVE: u32 = 16_386;
const ADDRESS: u32 = 16_387;
const HSTORE: u32 = 16_388;
const GEOMETRY: u32 = 16_389;
const GEOGRAPHY: u32 = 16_390;
const CITEXT: u32 = 16_391;
const LTREE: u32 = 16_392;
const LQUERY: u32 = 16_393;
const LTXTQUERY: u32 = 16_394;
const CUBE: u32 = 16_395;

/// Every built-in type the planner names (`source-pg/src/types.rs`, `builtin` and `TEXT_OIDS`),
/// then an array, an enum, a domain, a composite and the extension types it knows by name.
#[rustfmt::skip]
const PG: &[Pg] = &[
    pg("boolean", 16),
    pg("smallint", 21),
    pg("integer", 23),
    pg("bigint", 20),
    pg("oid", 26),
    Pg { when: "PostgreSQL 19 and later", ..pg("oid8", 6437) },
    pg("real", 700),
    pg("double precision", 701),
    Pg { typmod: numeric(10, 2), ..pg("numeric(10,2)", 1700) },
    Pg { typmod: numeric(50, 10), ..pg("numeric(50,10)", 1700) },
    pg("numeric", 1700),
    pg("money", 790),
    pg("text", 25),
    Pg { typmod: 259, ..pg("varchar(n)", 1043) },
    Pg { typmod: 14, ..pg("char(n)", 1042) },
    pg("\"char\"", 18),
    pg("name", 19),
    pg("bytea", 17),
    Pg { typmod: 8, ..pg("bit(n)", 1560) },
    Pg { typmod: 8, ..pg("bit varying(n)", 1562) },
    pg("date", 1082),
    pg("time", 1083),
    pg("timestamp", 1114),
    pg("timestamptz", 1184),
    pg("timetz", 1266),
    pg("interval", 1186),
    pg("uuid", 2950),
    pg("json", 114),
    pg("jsonb", 3802),
    pg("jsonpath", 4072),
    pg("xml", 142),
    pg("inet", 869),
    pg("cidr", 650),
    pg("macaddr", 829),
    pg("macaddr8", 774),
    pg("point", 600),
    pg("lseg", 601),
    pg("path", 602),
    pg("box", 603),
    pg("polygon", 604),
    pg("line", 628),
    pg("circle", 718),
    pg("tsvector", 3614),
    pg("tsquery", 3615),
    pg("int4range", 3904),
    pg("int8range", 3926),
    pg("numrange", 3906),
    pg("tsrange", 3908),
    pg("tstzrange", 3910),
    pg("daterange", 3912),
    pg("int4multirange", 4451),
    pg("int8multirange", 4536),
    pg("nummultirange", 4532),
    pg("tsmultirange", 4533),
    pg("tstzmultirange", 4534),
    pg("datemultirange", 4535),
    pg("xid", 28),
    pg("xid8", 5069),
    pg("cid", 29),
    pg("tid", 27),
    pg("pg_lsn", 3220),
    pg("txid_snapshot", 2970),
    pg("pg_snapshot", 5038),
    pg("regproc", 24),
    pg("regprocedure", 2202),
    pg("regoper", 2203),
    pg("regoperator", 2204),
    pg("regclass", 2205),
    pg("regtype", 2206),
    pg("regrole", 4096),
    pg("regnamespace", 4089),
    pg("regconfig", 3734),
    pg("regdictionary", 3769),
    pg("regcollation", 4191),
    Pg { when: "PostgreSQL 19 and later", ..pg("regdatabase", 6490) },
    pg("aclitem", 1033),
    pg("int2vector", 22),
    pg("oidvector", 30),
    pg("integer[]", 1007),
    pg("text[]", 1009),
    Pg { when: "an enum", ..pg("mood", MOOD) },
    Pg { when: "a domain over `integer`", ..pg("positive", POSITIVE) },
    Pg { when: "a composite type", ..pg("address", ADDRESS) },
    Pg { when: "extension", ..pg("hstore", HSTORE) },
    Pg { when: "PostGIS", ..pg("geometry", GEOMETRY) },
    Pg { when: "PostGIS", ..pg("geography", GEOGRAPHY) },
    Pg { when: "extension", ..pg("citext", CITEXT) },
    Pg { when: "extension", ..pg("ltree", LTREE) },
    Pg { when: "extension", ..pg("lquery", LQUERY) },
    Pg { when: "extension", ..pg("ltxtquery", LTXTQUERY) },
    Pg { when: "any other extension type", ..pg("cube", CUBE) },
];

/// The types also planned under `numeric_overflow_action: error`.
const PG_UNDER_ERROR: &[&str] = &["numeric(50,10)", "numeric"];

/// The `pg_type` rows the source would read for [`PG`]'s types that aren't built in: the arrays
/// and their elements, the user-defined types and the extension types.
fn pg_catalog() -> TypeCatalog {
    let row = |oid, name: &str, schema: &str, kind, category, element, base| TypeInfo {
        oid,
        name: name.to_owned(),
        schema: schema.to_owned(),
        kind,
        category,
        element,
        base,
        base_typmod: -1,
        delimiter: b',',
    };
    let catalog = "pg_catalog";
    [
        row(23, "int4", catalog, b'b', b'N', 0, 0),
        row(25, "text", catalog, b'b', b'S', 0, 0),
        row(1007, "_int4", catalog, b'b', b'A', 23, 0),
        row(1009, "_text", catalog, b'b', b'A', 25, 0),
        row(MOOD, "mood", "public", b'e', b'E', 0, 0),
        row(POSITIVE, "positive", "public", b'd', b'N', 0, 23),
        row(ADDRESS, "address", "public", b'c', b'C', 0, 0),
        row(HSTORE, "hstore", "public", b'b', b'U', 0, 0),
        row(GEOMETRY, "geometry", "public", b'b', b'U', 0, 0),
        row(GEOGRAPHY, "geography", "public", b'b', b'U', 0, 0),
        row(CITEXT, "citext", "public", b'b', b'S', 0, 0),
        row(LTREE, "ltree", "public", b'b', b'U', 0, 0),
        row(LQUERY, "lquery", "public", b'b', b'U', 0, 0),
        row(LTXTQUERY, "ltxtquery", "public", b'b', b'U', 0, 0),
        row(CUBE, "cube", "public", b'b', b'U', 0, 0),
    ]
    .into_iter()
    .map(|t| (t.oid, t))
    .collect()
}

fn pg_target(t: &Pg, types: &TypeCatalog, action: NumericOverflowAction) -> Target {
    match data_avalanche_source_pg::types::plan_column("c", t.oid, t.typmod, types, action, None) {
        Ok(p) => Target::logical(p.logical, p.read_as_text.is_some()),
        Err(halt) => Target::halt(&halt),
    }
}

fn postgres() -> Vec<Row> {
    let types = pg_catalog();
    let mut rows = vec![];
    for t in PG {
        rows.push(Row {
            written: t.written,
            when: t.when,
            target: pg_target(t, &types, NumericOverflowAction::String),
        });
        if PG_UNDER_ERROR.contains(&t.written) {
            rows.push(Row {
                written: t.written,
                when: UNDER_ERROR,
                target: pg_target(t, &types, NumericOverflowAction::Error),
            });
        }
    }
    rows
}

// MySQL and MariaDB -----------------------------------------------------------------------------

/// A MySQL or MariaDB column: its `COLUMN_TYPE`, and the settings it is planned with.
struct My {
    written: &'static str,
    when: &'static str,
    /// The `COLUMN_TYPE` the catalog reports, when it isn't the type as written.
    reported: Option<&'static str>,
    charset: Option<&'static str>,
    tinyint1_as_bool: bool,
    action: NumericOverflowAction,
}

const fn my(written: &'static str) -> My {
    My {
        written,
        when: "",
        reported: None,
        charset: None,
        tinyint1_as_bool: true,
        action: NumericOverflowAction::String,
    }
}

/// A character column in `utf8mb4`.
const fn text(written: &'static str) -> My {
    My {
        charset: Some("utf8mb4"),
        ..my(written)
    }
}

/// Every `DATA_TYPE` the planner names (`source-mysql/src/types.rs`, `plan`), MariaDB's
/// included.
#[rustfmt::skip]
const MYSQL: &[My] = &[
    my("tinyint(1)"),
    My { when: "`tinyint1_as_bool: false`", tinyint1_as_bool: false, ..my("tinyint(1)") },
    my("tinyint"),
    my("tinyint unsigned"),
    my("smallint"),
    my("smallint unsigned"),
    my("mediumint"),
    my("mediumint unsigned"),
    my("int"),
    my("integer"),
    my("int unsigned"),
    my("bigint"),
    my("bigint unsigned"),
    my("float"),
    my("double"),
    my("real"),
    my("decimal(10,2)"),
    my("numeric(10,2)"),
    my("decimal(65,30)"),
    My { when: UNDER_ERROR, action: NumericOverflowAction::Error, ..my("decimal(65,30)") },
    text("char(10)"),
    text("varchar(255)"),
    text("tinytext"),
    text("text"),
    text("mediumtext"),
    text("longtext"),
    My { when: "character set `latin1`", charset: Some("latin1"), ..my("varchar(255)") },
    My { when: "character set `binary`", charset: Some("binary"), ..my("varchar(255)") },
    My {
        when: "another character set, such as `ucs2`",
        charset: Some("ucs2"),
        ..my("varchar(255)")
    },
    my("binary(16)"),
    my("varbinary(255)"),
    my("tinyblob"),
    my("blob"),
    my("mediumblob"),
    my("longblob"),
    my("bit(3)"),
    my("vector(3)"),
    my("geometry"),
    my("point"),
    my("linestring"),
    my("polygon"),
    my("multipoint"),
    my("multilinestring"),
    my("multipolygon"),
    my("geometrycollection"),
    my("geomcollection"),
    my("date"),
    my("time(6)"),
    my("datetime(6)"),
    my("timestamp(6)"),
    my("year"),
    My { when: "MySQL", ..my("json") },
    My { when: "MariaDB, where it is a `longtext`", reported: Some("longtext"), ..text("json") },
    text("enum('a','b')"),
    text("set('a','b')"),
    My { when: "MariaDB", ..my("uuid") },
    My { when: "MariaDB", ..my("inet4") },
    My { when: "MariaDB", ..my("inet6") },
];

/// `t` as `information_schema.COLUMNS` would describe it.
fn my_column(t: &My) -> CatalogColumn {
    CatalogColumn {
        charset: t.charset.map(str::to_owned),
        ..CatalogColumn::from_schema(&ColumnSchema::new(
            "c",
            V::Text,
            t.reported.unwrap_or(t.written),
        ))
    }
}

fn my_target(t: &My) -> Target {
    match data_avalanche_source_mysql::plan_column(
        &my_column(t),
        t.tinyint1_as_bool,
        t.action,
        None,
        false,
    ) {
        Ok(p) => Target::logical(p.logical, p.read_as_text.is_some()),
        Err(halt) => Target::halt(&halt),
    }
}

fn mysql() -> Vec<Row> {
    MYSQL
        .iter()
        .map(|t| Row {
            written: t.written,
            when: t.when,
            target: my_target(t),
        })
        .collect()
}

// Kafka -----------------------------------------------------------------------------------------

fn connect(kind: ConnectType, name: Option<&str>, parameters: &[(&str, &str)]) -> ConnectSchema {
    ConnectSchema {
        name: name.map(str::to_owned),
        parameters: parameters
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect::<BTreeMap<_, _>>(),
        ..ConnectSchema::new(kind)
    }
}

fn field(name: &str, schema: ConnectSchema) -> ConnectField {
    ConnectField {
        name: name.to_owned(),
        schema,
    }
}

/// A Kafka Connect field type: what the writer's schema says, and the overflow action.
struct Kf {
    written: &'static str,
    when: &'static str,
    schema: ConnectSchema,
    action: NumericOverflow,
}

/// Every primitive Connect type and every semantic name the reader matches
/// (`codec/src/decode/connect.rs`, `column_type`), then the containers.
fn kafka_types() -> Vec<Kf> {
    use ConnectType as C;
    let kf = |written, schema| Kf {
        written,
        when: "",
        schema,
        action: NumericOverflow::String,
    };
    let named = |written: &'static str, kind| {
        let name = written.split_once(' ').map(|(_, n)| n);
        kf(written, connect(kind, name, &[]))
    };
    let plain = |written, kind| kf(written, ConnectSchema::new(kind));
    let decimal = "bytes org.apache.kafka.connect.data.Decimal";
    let decimal_of = |parameters: &[(&str, &str)]| {
        connect(
            C::Bytes,
            Some("org.apache.kafka.connect.data.Decimal"),
            parameters,
        )
    };
    let int32 = || ConnectSchema::new(C::Int32);
    vec![
        plain("int8", C::Int8),
        plain("int16", C::Int16),
        plain("int32", C::Int32),
        plain("int64", C::Int64),
        plain("float32", C::Float32),
        plain("float64", C::Float64),
        plain("boolean", C::Boolean),
        plain("string", C::String),
        plain("bytes", C::Bytes),
        Kf {
            when: "`connect.decimal.precision` 10, `scale` 2",
            ..kf(
                decimal,
                decimal_of(&[("connect.decimal.precision", "10"), ("scale", "2")]),
            )
        },
        Kf {
            when: "`scale` 2, no precision",
            ..kf(decimal, decimal_of(&[("scale", "2")]))
        },
        Kf {
            when: "`connect.decimal.precision` 50, `scale` 2",
            ..kf(
                decimal,
                decimal_of(&[("connect.decimal.precision", "50"), ("scale", "2")]),
            )
        },
        Kf {
            when: "`connect.decimal.precision` 50, `scale` 2, `numeric_overflow_action: error`",
            action: NumericOverflow::Error,
            ..kf(
                decimal,
                decimal_of(&[("connect.decimal.precision", "50"), ("scale", "2")]),
            )
        },
        kf(
            "struct io.debezium.data.VariableScaleDecimal",
            connect(
                C::Struct(vec![
                    field("scale", int32()),
                    field("value", ConnectSchema::new(C::Bytes)),
                ]),
                Some("io.debezium.data.VariableScaleDecimal"),
                &[],
            ),
        ),
        named("int32 io.debezium.time.Date", C::Int32),
        named("int32 org.apache.kafka.connect.data.Date", C::Int32),
        named("int32 io.debezium.time.Time", C::Int32),
        named("int32 org.apache.kafka.connect.data.Time", C::Int32),
        named("int64 io.debezium.time.MicroTime", C::Int64),
        named("int64 io.debezium.time.NanoTime", C::Int64),
        named("int64 io.debezium.time.Timestamp", C::Int64),
        named("int64 org.apache.kafka.connect.data.Timestamp", C::Int64),
        named("int64 io.debezium.time.MicroTimestamp", C::Int64),
        named("int64 io.debezium.time.NanoTimestamp", C::Int64),
        named("string io.debezium.time.ZonedTimestamp", C::String),
        named("string io.debezium.data.Uuid", C::String),
        named("string io.debezium.data.Json", C::String),
        Kf {
            when: "any other name reads as its type",
            ..named("string io.debezium.data.Enum", C::String)
        },
        plain("array<int32>", C::Array(Box::new(int32()))),
        plain(
            "array<array<int32>>",
            C::Array(Box::new(ConnectSchema::new(C::Array(Box::new(int32()))))),
        ),
        plain(
            "map<string, int32>",
            C::Map(Box::new(ConnectSchema::new(C::String)), Box::new(int32())),
        ),
        plain("struct", C::Struct(vec![field("a", int32())])),
    ]
}

fn kafka_target(t: &Kf) -> Target {
    let row = ConnectSchema::new(ConnectType::Struct(vec![field("c", t.schema.clone())]));
    let opts = DecodeOptions {
        envelope: Envelope::Upsert,
        numeric_overflow: t.action,
        ..DecodeOptions::default()
    };
    match decode::row_columns(&row, &opts) {
        Ok(columns) => {
            let [c] = columns.as_slice() else {
                panic!("{}: one field, {} columns", t.written, columns.len());
            };
            Target::logical(c.logical.clone(), false)
        }
        // The Kafka source's own reading of the error (`kafka_decoder.rs`, `halt`).
        Err(DecodeError::Overflow { column }) => {
            Target::halt(&HaltReason::NumericOverflow { column })
        }
        Err(e) => panic!("{}: {e}", t.written),
    }
}

fn kafka() -> Vec<Row> {
    kafka_types()
        .iter()
        .map(|t| Row {
            written: t.written,
            when: t.when,
            target: kafka_target(t),
        })
        .collect()
}

// The sinks -------------------------------------------------------------------------------------

/// A logical type's column in each sink.
#[derive(Debug, Clone)]
struct SinkRow {
    logical: LogicalType,
    /// The Arrow type it is accumulated as.
    arrow: String,
    /// The Delta type of a new table's column, `timestamp_ntz_as` at its default.
    delta: String,
    /// The change files' Parquet column: physical type, then logical type.
    parquet: String,
    /// The Kafka sink's Avro type, with its `logicalType`.
    avro: String,
    /// Its Kafka Connect type and semantic name, as the JSON messages' schemas carry them.
    connect: String,
    /// Its Protobuf field type, as the Kafka sink's `.proto` declares it (`optional` left out).
    protobuf: String,
}

/// The value type a source decodes a column of logical type `logical` as, when no override
/// applies: the inverse of `canonical_logical`, one arm per logical type.
fn value_type(logical: &LogicalType) -> V {
    use LogicalType as L;
    match logical {
        L::Bool => V::Bool,
        L::Int16 => V::Int16,
        L::Int32 => V::Int32,
        L::Int64 => V::Int64,
        L::Float32 => V::Float32,
        L::Float64 => V::Float64,
        L::Decimal { precision, scale } => V::Numeric {
            precision: *precision,
            scale: *scale,
        },
        L::String => V::Text,
        L::Binary => V::Bytes,
        L::Date => V::Date,
        L::Time => V::Time,
        L::TimestampTz => V::Timestamp { with_tz: true },
        L::TimestampNtz => V::Timestamp { with_tz: false },
        L::Uuid => V::Uuid,
        L::Json => V::Json,
        L::List(e) => V::Array(Box::new(value_type(e))),
    }
}

/// The logical types of the sinks' table: each scalar, decimals on each side of the precisions
/// where the Parquet writer's physical type changes, and a list standing for every `list<…>`.
fn logical_types() -> Vec<LogicalType> {
    use LogicalType as L;
    vec![
        L::Bool,
        L::Int16,
        L::Int32,
        L::Int64,
        L::Float32,
        L::Float64,
        L::Decimal {
            precision: 1,
            scale: 0,
        },
        L::Decimal {
            precision: 2,
            scale: 0,
        },
        L::Decimal {
            precision: 9,
            scale: 2,
        },
        L::Decimal {
            precision: 10,
            scale: 2,
        },
        L::Decimal {
            precision: 18,
            scale: 2,
        },
        L::Decimal {
            precision: 19,
            scale: 2,
        },
        L::Decimal {
            precision: 38,
            scale: 10,
        },
        L::String,
        L::Binary,
        L::Date,
        L::Time,
        L::TimestampTz,
        L::TimestampNtz,
        L::Uuid,
        L::Json,
        L::List(Box::new(L::Int32)),
    ]
}

/// A table of an identifier `id` and one column `c` of type `logical`, as a log without events:
/// enough for the sinks' schemas and for an empty change file.
fn log_of(logical: &LogicalType) -> TableChangeLog {
    let id = ColumnSchema::new("id", V::Int64, "bigint").not_null();
    let c = ColumnSchema {
        logical: logical.clone(),
        ..ColumnSchema::new("c", value_type(logical), "c")
    };
    let table = TableRef::new("s", "t");
    let schema =
        TableSchema::new(table.clone(), vec![id, c], vec!["id".into()]).expect("a valid table");
    TableChangeLog::marker_only(
        table,
        upsert_schema(&schema),
        vec!["id".into()],
        SourcePosition::parse_tagged("pg:0/0").expect("a position"),
        false,
    )
}

/// A nullable union's other member; any other node itself.
fn non_null(node: &Value) -> &Value {
    match node {
        Value::Array(union) => union
            .iter()
            .find(|m| m.as_str() != Some("null"))
            .expect("a union with a type"),
        other => other,
    }
}

/// The Avro type of a schema node, with its `logicalType`; an array's with its items'.
fn avro_type(node: &Value) -> String {
    match non_null(node) {
        Value::String(s) => s.clone(),
        Value::Object(o) => {
            let t = o.get("type").and_then(Value::as_str).unwrap_or_default();
            match (t, o.get("logicalType").and_then(Value::as_str)) {
                ("array", _) => format!("array<{}>", avro_type(&o["items"])),
                (t, Some(logical)) => format!("{t} ({logical})"),
                (t, None) => t.to_owned(),
            }
        }
        other => panic!("an Avro schema node {other}"),
    }
}

/// The Kafka Connect type of an Avro primitive without a `connect.type`.
fn connect_of(avro: &str) -> &str {
    match avro {
        "int" => "int32",
        "long" => "int64",
        "float" => "float32",
        "double" => "float64",
        other => other,
    }
}

/// The Kafka Connect type of a schema node (its `connect.type`, else its Avro type's), then its
/// `connect.name`; an array's with its items'.
fn connect_type(node: &Value) -> String {
    match non_null(node) {
        Value::String(s) => connect_of(s).to_owned(),
        Value::Object(o) => {
            let t = o.get("type").and_then(Value::as_str).unwrap_or_default();
            if t == "array" {
                return format!("array<{}>", connect_type(&o["items"]));
            }
            let base = o
                .get("connect.type")
                .and_then(Value::as_str)
                .unwrap_or(connect_of(t));
            match o.get("connect.name").and_then(Value::as_str) {
                Some(name) => format!("{base} {name}"),
                None => base.to_owned(),
            }
        }
        other => panic!("an Avro schema node {other}"),
    }
}

/// The Debezium source block the Kafka sink's schemas carry; it doesn't change a column's type.
fn debezium_source() -> DebeziumSource {
    DebeziumSource {
        connector: Connector::Postgresql,
        name: "p".into(),
        version: "0".into(),
        server_id: None,
        binlog_base: None,
        topics: None,
    }
}

/// Column `c` in the Kafka sink's Avro value schema (`before`, a nullable record).
fn avro_column(log: &TableChangeLog) -> Value {
    let schemas = debezium_avro_schemas(log, &debezium_source(), false).expect("an Avro schema");
    let value: Value = serde_json::from_str(&schemas.value).expect("JSON");
    let before = value["fields"]
        .as_array()
        .and_then(|f| f.iter().find(|f| f["name"] == "before"))
        .expect("a before field");
    let record = before["type"]
        .as_array()
        .and_then(|u| u.iter().find(|m| m.is_object()))
        .expect("a nullable record");
    record["fields"]
        .as_array()
        .and_then(|f| f.iter().find(|f| f["name"] == "c"))
        .expect("column c")["type"]
        .clone()
}

/// Column `c`'s field type in the Kafka sink's Protobuf value schema: `repeated` kept,
/// `optional` (every nullable column) left out.
fn protobuf_column(log: &TableChangeLog) -> String {
    let schemas =
        debezium_protobuf_schemas(log, &debezium_source(), false).expect("a Protobuf schema");
    schemas
        .value
        .lines()
        .find_map(|line| {
            let words: Vec<&str> = line.split_whitespace().collect();
            let at = words.windows(2).position(|w| w == ["c", "="])?;
            let ty = words[..at].last()?;
            Some(if words[0] == "repeated" {
                format!("repeated {ty}")
            } else {
                (*ty).to_owned()
            })
        })
        .expect("field c")
}

/// An Arrow type as its `Display` writes it, a list without its element field's name.
fn arrow_text(t: &DataType) -> String {
    match t {
        DataType::List(element) => format!("List({})", arrow_text(element.data_type())),
        other => other.to_string(),
    }
}

fn time_unit(unit: &TimeUnit) -> &'static str {
    match unit {
        TimeUnit::MILLIS => "MILLIS",
        TimeUnit::MICROS => "MICROS",
        TimeUnit::NANOS => "NANOS",
    }
}

/// A Parquet logical type in the format's own words.
fn parquet_logical(logical: &ParquetLogical) -> String {
    let utc = |adjusted: bool| if adjusted { ", UTC" } else { "" };
    match logical {
        ParquetLogical::Integer(i) => format!(
            "INT({}, {})",
            i.bit_width,
            if i.is_signed { "signed" } else { "unsigned" }
        ),
        ParquetLogical::Decimal(d) => format!("DECIMAL({},{})", d.precision, d.scale),
        ParquetLogical::Time(t) => format!(
            "TIME({}{})",
            time_unit(&t.unit),
            utc(t.is_adjusted_to_u_t_c)
        ),
        ParquetLogical::Timestamp(t) => format!(
            "TIMESTAMP({}{})",
            time_unit(&t.unit),
            utc(t.is_adjusted_to_u_t_c)
        ),
        ParquetLogical::String => "STRING".into(),
        ParquetLogical::Json => "JSON".into(),
        ParquetLogical::Uuid => "UUID".into(),
        ParquetLogical::Date => "DATE".into(),
        ParquetLogical::List => "LIST".into(),
        other => format!("{other:?}").to_uppercase(),
    }
}

/// Column `c` of the change file `codec::encode` writes in Parquet: its leaf's physical and
/// logical type, under `LIST of` for a list.
fn parquet_column(log: &TableChangeLog) -> String {
    let file = data_avalanche_codec::encode(log, Encoding::Parquet).expect("a Parquet file");
    let reader = SerializedFileReader::new(bytes::Bytes::from(file)).expect("a Parquet reader");
    let schema = reader.metadata().file_metadata().schema_descr();
    let leaf = schema
        .columns()
        .iter()
        .find(|c| c.path().parts()[0] == "c")
        .expect("column c");
    let physical = match leaf.physical_type() {
        Physical::FIXED_LEN_BYTE_ARRAY => format!("FIXED_LEN_BYTE_ARRAY({})", leaf.type_length()),
        p => p.to_string(),
    };
    let text = match leaf.logical_type_ref() {
        Some(l) => format!("{physical}, {}", parquet_logical(l)),
        None => physical,
    };
    let top = schema
        .root_schema()
        .get_fields()
        .iter()
        .find(|f| f.name() == "c")
        .expect("field c");
    match top.get_basic_info().logical_type_ref() {
        Some(ParquetLogical::List) => format!("LIST of {text}"),
        _ => text,
    }
}

fn sink_row(logical: LogicalType) -> SinkRow {
    let log = log_of(&logical);
    let avro = avro_column(&log);
    SinkRow {
        arrow: arrow_text(&arrow_type(&logical)),
        delta: delta_type(&logical, NtzAs::default())
            .expect("a Delta type")
            .to_string(),
        parquet: parquet_column(&log),
        connect: connect_type(&avro),
        avro: avro_type(&avro),
        protobuf: protobuf_column(&log),
        logical,
    }
}

fn sinks() -> Vec<SinkRow> {
    logical_types().into_iter().map(sink_row).collect()
}

// The page --------------------------------------------------------------------------------------

fn source_table(out: &mut String, rows: &[Row], header: &str) {
    let _ = writeln!(out, "| {header} | Logical type |\n|---|---|");
    for r in rows {
        let _ = writeln!(out, "| {} | {} |", r.cell(), r.target.cell());
    }
    out.push('\n');
}

/// The configuration reference's section of a key.
fn key(section: &str) -> String {
    format!("{BASE}/reference/configuration/#{section}")
}

pub(crate) fn page() -> String {
    let mut out = header(
        "Type mapping",
        "What each source type becomes, and how each sink stores it.",
        6,
        "the sources' type planners and the sinks' type mappers, over the source types xtask lists",
    );
    let mismatch = halt_link(
        HaltReason::SchemaMismatch {
            column: String::new(),
            detail: String::new(),
        }
        .code(),
    );
    let overflow = halt_link(
        HaltReason::NumericOverflow {
            column: String::new(),
        }
        .code(),
    );
    let rejected = halt_link(
        HaltReason::SinkRejected {
            detail: String::new(),
        }
        .code(),
    );
    let tables = key("pipelinesnametables");
    let _ = write!(
        out,
        "A column's type travels in two steps. The source maps its type to a **logical type**, \
         the same for every source; the sink then stores the logical type in its own type. The \
         tables below are what the code returns for each type.\n\n\
         A [`tables.column_type_overrides`]({tables}) entry sets a column's logical type in place \
         of the tables' (`int64`, `decimal(38,10)`, `string`, `timestamp_tz`, `list<int32>`…). It \
         must be one of:\n\n\
         - the column's own type;\n\
         - `string`, the value's text (a MySQL, MariaDB or Kafka byte column has none);\n\
         - a `decimal(P,S)` on a decimal column: on PostgreSQL, MySQL and MariaDB whatever its \
         declared precision, on Kafka one of at most 38 digits (a wider one arrives as a \
         `string` under the default `numeric_overflow_action`);\n\
         - a lossless conversion (`int32` to `int64`, `timestamp_ntz` to `timestamp_tz`, …).\n\n\
         Any other halts the table with {mismatch}. A key that names no column of its table \
         changes nothing and warns ([V-127]({BASE}/reference/validation-rules/#v-127)).\n\n\
         [`tables.numeric_overflow_action`]({tables}) decides a decimal wider than 38 digits: \
         `string` (the default) keeps its text, `error` halts the table with {overflow}. Under \
         `error`, a PostgreSQL `numeric` declared without a precision is a `decimal(38,18)`. The \
         tables show both.\n\n\
         A PostgreSQL or MySQL type *kept as its text* has no closer mapping: the source warns \
         about each such column when it resolves its tables.\n\n"
    );

    out.push_str(
        "## PostgreSQL\n\nThe built-in types, then the kinds of type a database defines and the \
         extension types the source knows by name.\n\n",
    );
    source_table(&mut out, &postgres(), "PostgreSQL type");

    let unknown = match my_target(&my("no_such_type")) {
        Target::Halt(code) => halt_link(code),
        other => panic!("an unknown MySQL type plans as {other}"),
    };
    let mysql_key = key("pipelinesnamesourcemysql");
    let _ = write!(
        out,
        "## MySQL and MariaDB\n\n`tinyint(1)` is a boolean while \
         [`source.mysql.tinyint1_as_bool`]({mysql_key}) is `true` (the default) and \
         `tinyint1_detection` is `information_schema`. A character column reads as text in the \
         UTF-8 family or `latin1`, and as bytes in `binary`. A type not listed here halts its \
         table with {unknown}.\n\n"
    );
    source_table(&mut out, &mysql(), "MySQL or MariaDB type");

    let kafka_key = key("pipelinesnamesourcekafka");
    let _ = write!(
        out,
        "## Kafka source\n\nA column's type is its field's in the writer's schema: the Kafka \
         Connect type, and its semantic name when it has one (Debezium's, or Kafka Connect's \
         logical types). An array of an array, a map and a struct are kept as JSON. A decimal \
         wider than 38 digits arrives as a `string`, its text, without a warning, under the \
         default `numeric_overflow_action` (`error` halts the table with {overflow}): the \
         writer's schema says what the column is.\n\n\
         **Protobuf loses the semantic names** ([`source.kafka.encoding`]({kafka_key}) \
         `protobuf`): Confluent's converter keeps only `int8`, `int16` and a decimal's precision \
         and scale, so a date arrives as an `int32`, a timestamp as an `int64`, and a \
         `ZonedTimestamp`, a `Uuid` and a `Json` as a `string`. The columns take those types \
         ([Kafka source]({BASE}/configuration/kafka-source/)).\n\n"
    );
    source_table(&mut out, &kafka(), "Kafka Connect type");

    let delta_key = key("pipelinesnamesinkdelta");
    let sink_key = key("pipelinesnamesink");
    let _ = write!(
        out,
        "## In the sinks\n\nEach logical type as each sink stores it. A `decimal(P,S)` is stored \
         with its own precision and scale; the decimal rows are those on each side of the \
         precisions where the Parquet physical type changes. `list<int32>` stands for every \
         `list<…>`.\n\n\
         - **Arrow** is the in-memory type every sink is handed.\n\
         - **Delta** is a new table's column type. A column also records its logical type in \
         its metadata. [`sink.delta.timestamp_ntz_as`]({delta_key}) makes a `timestamp_ntz` \
         column a `timestamp` (as a UTC instant) or a `string` instead; an existing column keeps \
         its type. Dates and timestamps outside 0001-01-01 … 9999-12-31 23:59:59.999999 (with \
         PostgreSQL's `±infinity`) are clamped to that range. In `mirror` mode an identifier \
         value outside it halts the table with {rejected}, since clamped keys would merge; in \
         `changelog` mode it is clamped like any other value \
         ([`sink.write_mode`]({sink_key})).\n\
         - **Parquet** is the column of an `object_store` sink's Parquet change files: physical \
         type, then logical type. A decimal's physical type follows its precision: `INT32` from 2 \
         to 9 digits, `INT64` at 1 digit and from 10 to 18, then a `FIXED_LEN_BYTE_ARRAY` as \
         long as the precision needs.\n\
         - **Kafka** is the Kafka sink's column in each encoding: the Avro type; the Kafka \
         Connect type and semantic name, which the JSON messages' schemas carry and the Avro \
         schema records; and the Protobuf field type, as Confluent's converter declares it. In \
         Protobuf a nullable column is an `optional` field, a Connect `int16` keeps its type only \
         in the field's `confluent.field_meta`, and the semantic names are lost.\n\n"
    );
    out.push_str(
        "| Logical type | Arrow | Delta | Parquet | Kafka Avro | Kafka Connect | Kafka Protobuf |\n\
         |---|---|---|---|---|---|---|\n",
    );
    let code = |text: &str| cell(&format!("`{text}`"));
    for r in sinks() {
        let _ = writeln!(
            out,
            "| `{}` | {} | {} | {} | {} | {} | {} |",
            r.logical,
            code(&r.arrow),
            code(&r.delta),
            code(&r.parquet),
            code(&r.avro),
            code(&r.connect),
            code(&r.protobuf),
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use data_avalanche_source_pg::PlanError;

    use super::*;

    /// A logical type's kind: `decimal` for every `decimal(P,S)`, `list` for every `list<…>`.
    fn kind(logical: &LogicalType) -> String {
        match logical {
            LogicalType::Decimal { .. } => "decimal".into(),
            LogicalType::List(_) => "list".into(),
            other => other.to_string(),
        }
    }

    /// The target of the first row of `written`: its default settings, where it has others.
    fn target(rows: &[Row], written: &str) -> String {
        rows.iter()
            .find(|r| r.written == written)
            .unwrap_or_else(|| panic!("no row {written:?}"))
            .target
            .to_string()
    }

    #[test]
    fn postgres_types_plan_as_listed() {
        let rows = postgres();
        assert_eq!(target(&rows, "numeric"), "string (kept as its text)");
        assert_eq!(target(&rows, "money"), "decimal(19,2)");
        assert_eq!(target(&rows, "numeric(10,2)"), "decimal(10,2)");
        assert_eq!(target(&rows, "time"), "time");
        assert_eq!(target(&rows, "bit(n)"), "binary");
        assert_eq!(target(&rows, "integer[]"), "list<int32>");
        assert_eq!(target(&rows, "text[]"), "list<string>");
    }

    #[test]
    fn mysql_types_plan_as_listed() {
        let rows = mysql();
        assert_eq!(target(&rows, "tinyint(1)"), "bool");
        assert_eq!(target(&rows, "bigint unsigned"), "decimal(20,0)");
        assert_eq!(target(&rows, "datetime(6)"), "timestamp_ntz");
        assert_eq!(target(&rows, "timestamp(6)"), "timestamp_tz");
        assert_eq!(target(&rows, "enum('a','b')"), "string");
        assert_eq!(target(&rows, "set('a','b')"), "list<string>");
        assert_eq!(target(&rows, "json"), "json");
        assert_eq!(target(&rows, "year"), "int32");
        assert_eq!(target(&rows, "bit(3)"), "binary");
        assert_eq!(target(&rows, "uuid"), "uuid");
    }

    #[test]
    fn kafka_types_read_as_listed() {
        let rows = kafka();
        assert_eq!(
            target(&rows, "int64 io.debezium.time.MicroTimestamp"),
            "timestamp_ntz"
        );
        assert_eq!(
            target(&rows, "string io.debezium.time.ZonedTimestamp"),
            "timestamp_tz"
        );
        assert_eq!(target(&rows, "array<int32>"), "list<int32>");
        assert_eq!(target(&rows, "int8"), "int16");
    }

    #[test]
    fn a_refusal_shows_its_halt_code() {
        let rows = postgres();
        let overflow = rows
            .iter()
            .find(|r| r.written == "numeric(50,10)" && !r.when.is_empty())
            .expect("numeric(50,10) under error");
        assert_eq!(overflow.target.to_string(), "NUMERIC_OVERFLOW");
    }

    #[test]
    fn a_type_halts_only_under_the_settings_listed() {
        let refusal = |when: &str| {
            when.contains("numeric_overflow_action: error")
                || when.contains("another character set")
        };
        for r in [postgres(), mysql(), kafka()].concat() {
            if matches!(r.target, Target::Halt(_)) {
                assert!(
                    refusal(r.when),
                    "{} ({}) halts: {}",
                    r.written,
                    r.when,
                    r.target
                );
            }
        }
    }

    #[test]
    fn every_builtin_oid_is_listed() {
        let listed: Vec<u32> = PG.iter().map(|t| t.oid).collect();
        for oid in 0..20_000 {
            let planned = data_avalanche_source_pg::types::plan(
                oid,
                -1,
                &TypeCatalog::new(),
                NumericOverflowAction::String,
            );
            if !matches!(planned, Err(PlanError::Missing(_))) {
                assert!(listed.contains(&oid), "built-in OID {oid} isn't listed");
            }
        }
    }

    #[test]
    fn every_logical_type_has_a_sink_row() {
        let rows = sinks();
        let mut kinds: Vec<String> = rows.iter().map(|r| kind(&r.logical)).collect();
        kinds.sort();
        kinds.dedup();
        assert_eq!(kinds.len(), 16, "15 scalar kinds and a list: {kinds:?}");
        assert_eq!(kinds.iter().filter(|k| *k == "list").count(), 1);
        let row = |l: &str| {
            rows.iter()
                .find(|r| r.logical.to_string() == l)
                .unwrap_or_else(|| panic!("no row {l}"))
        };
        let uuid = row("uuid");
        assert_eq!(uuid.delta, "string");
        assert_eq!(
            (uuid.avro.as_str(), uuid.connect.as_str()),
            ("string", "string io.debezium.data.Uuid")
        );
        assert_eq!(row("timestamp_tz").parquet, "INT64, TIMESTAMP(MICROS, UTC)");
        assert_eq!(row("int16").connect, "int16");
        assert_eq!(row("int16").avro, "int");
        assert_eq!(row("list<int32>").arrow, "List(Int32)");
        assert_eq!(row("list<int32>").protobuf, "repeated int32");
        assert_eq!(row("int16").protobuf, "int32");
    }

    #[test]
    fn the_decimal_rows_show_where_the_parquet_type_changes() {
        let rows = sinks();
        let parquet = |l: &str| {
            rows.iter()
                .find(|r| r.logical.to_string() == l)
                .unwrap_or_else(|| panic!("no row {l}"))
                .parquet
                .clone()
        };
        assert_eq!(parquet("decimal(1,0)"), "INT64, DECIMAL(1,0)");
        assert_eq!(parquet("decimal(2,0)"), "INT32, DECIMAL(2,0)");
        assert_eq!(parquet("decimal(9,2)"), "INT32, DECIMAL(9,2)");
        assert_eq!(parquet("decimal(10,2)"), "INT64, DECIMAL(10,2)");
        assert_eq!(parquet("decimal(18,2)"), "INT64, DECIMAL(18,2)");
        assert!(parquet("decimal(19,2)").starts_with("FIXED_LEN_BYTE_ARRAY("));
        assert!(parquet("decimal(38,10)").starts_with("FIXED_LEN_BYTE_ARRAY("));
    }

    /// The logical types the sources' rows produce.
    fn produced() -> Vec<LogicalType> {
        [postgres(), mysql(), kafka()]
            .concat()
            .into_iter()
            .filter_map(|r| match r.target {
                Target::Logical { logical, .. } => Some(logical),
                Target::Halt(_) => None,
            })
            .collect()
    }

    #[test]
    fn every_logical_type_comes_from_a_source() {
        let sources: Vec<String> = produced().iter().map(kind).collect();
        for r in sinks() {
            assert!(
                sources.contains(&kind(&r.logical)),
                "{} comes from no source",
                r.logical
            );
        }
    }

    #[test]
    fn every_source_type_has_a_sink_row() {
        let sinks: Vec<String> = sinks().iter().map(|r| kind(&r.logical)).collect();
        for l in produced() {
            assert!(sinks.contains(&kind(&l)), "{l} has no sink row");
        }
    }

    #[test]
    fn mariadb_json_is_text() {
        let rows = mysql();
        let maria = rows
            .iter()
            .find(|r| r.written == "json" && r.when.contains("MariaDB"))
            .expect("MariaDB's json");
        assert_eq!(maria.target.to_string(), "string");
    }

    #[test]
    fn the_prose_links_every_halt_code() {
        let page = page();
        for code in ["SCHEMA_MISMATCH", "NUMERIC_OVERFLOW", "SINK_REJECTED"] {
            let named = page.matches(&format!("`{code}`")).count();
            let linked = page.matches(&format!("[`{code}`]")).count();
            assert!(named > 0, "{code}");
            assert_eq!(named, linked, "{code} is named without a link");
        }
    }

    #[test]
    fn the_clamped_identifier_halts_only_in_mirror_mode() {
        let page = page();
        assert!(page.contains("In `mirror` mode an identifier value outside it halts"));
        assert!(page.contains("in `changelog` mode it is clamped"));
    }
}
