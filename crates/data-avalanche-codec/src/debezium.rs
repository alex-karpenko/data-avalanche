//! The `debezium` envelope's shared parts (DA-SINK-19, D-M20b.3–9): what a log's events become
//! in Debezium 3.8's change events, whatever the encoding. Each event is a key (the identifier's
//! columns) and a value, the envelope `{before, after, source, transaction, op, ts_ms, ts_us,
//! ts_ns}`; both are described by Kafka Connect schemas with Debezium's names. The JSON writer
//! (`debezium_json`) and the Avro writer (`debezium_avro`) serialize them.

use std::fmt;

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, TimeUnit};
use data_avalanche_core::{
    BEFORE_IMAGE_COLUMN, LINEAGE_COLUMNS, LOGICAL_TAG, LogTxn, SourcePosition, SourceSeq,
    TRUNCATE_OP, TableChangeLog, TableRef, UNCHANGED_MASK_PREFIX, timestamp_text,
};

use crate::CodecError;
use crate::cell::{Cell, cell};

/// The connector an event's `source` block names (`source.connector`): the Debezium connector
/// whose events the envelope emulates, or ours for a source Debezium has none for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Connector {
    Postgresql,
    Mysql,
    Mariadb,
    /// A Kafka source (M21h).
    Kafka,
}

impl Connector {
    /// `postgresql`, `mysql`, `mariadb` or `kafka`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Postgresql => "postgresql",
            Self::Mysql => "mysql",
            Self::Mariadb => "mariadb",
            Self::Kafka => "kafka",
        }
    }

    fn source_schema_name(self) -> &'static str {
        match self {
            Self::Postgresql => "io.debezium.connector.postgresql.Source",
            Self::Mysql => "io.debezium.connector.mysql.Source",
            Self::Mariadb => "io.debezium.connector.mariadb.Source",
            Self::Kafka => "io.data_avalanche.connector.kafka.Source",
        }
    }
}

impl fmt::Display for Connector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The `source` block's facts the log doesn't carry (Q-M20b-1, decided B): per source, not per
/// event. `name` is Debezium's topic prefix (`topic.prefix`), so the topic is
/// `<name>.<schema>.<table>`; `version` is the Debezium version the events claim, but for a
/// Kafka source the data-avalanche version that wrote them (no Debezium connector does). MySQL
/// and MariaDB need `server_id` (`@@server_id`) and `binlog_base` (the binlog files' base name,
/// `mysql-bin`); a Kafka source needs `topics`, its topic template with `{prefix}` filled
/// (`shop.{schema}.{table}`), which names the topic each event was read from; PostgreSQL needs
/// none of these.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DebeziumSource {
    pub connector: Connector,
    pub name: String,
    pub version: String,
    pub server_id: Option<u64>,
    pub binlog_base: Option<String>,
    pub topics: Option<String>,
}

/// A table's Debezium topic, `<name>.<schema>.<table>` (MySQL and MariaDB:
/// `<name>.<database>.<table>`, the database being the table's schema): what its events are
/// produced to, and what its schemas are named after (`<topic>.Key`, `<topic>.Envelope`; in a
/// registry, the subjects `<topic>-key` and `<topic>-value`).
pub fn debezium_topic(table: &TableRef, source: &DebeziumSource) -> String {
    format!("{}.{}.{}", source.name, table.schema, table.name)
}

/// The key field that names an event's table when tables share a topic: the one Debezium's
/// topic router (`ByLogicalTableRouter`, `key.enforce.uniqueness`) adds, valued with the table's
/// own topic.
pub const TABLE_KEY_FIELD: &str = "__dbz__physicalTableIdentifier";

/// One Kafka message: its key and value bytes. `key: None` is a null key (a keyless table, a
/// truncate); `value: None` is a tombstone.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct KafkaMessage {
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
}

/// An event's message, then its tombstone (the key, a null value) when `tombstones` and the
/// event is a delete of a keyed table (D-M20b.7): what both writers push per event.
pub(crate) fn push_event(
    messages: &mut Vec<KafkaMessage>,
    op: Op,
    key: Option<Vec<u8>>,
    value: Vec<u8>,
    tombstones: bool,
) {
    let tombstone = tombstones && op == Op::Delete && key.is_some();
    messages.push(KafkaMessage {
        key: key.clone(),
        value: Some(value),
    });
    if tombstone {
        messages.push(KafkaMessage { key, value: None });
    }
}

/// The envelope's `ts_ms`, `ts_us` and `ts_ns`, in the value schema's order: the encode time
/// (D-M20b.8), `now_micros` microseconds since the Unix epoch.
pub(crate) fn encode_times(now_micros: i64) -> [(&'static str, i64); 3] {
    [
        ("ts_ms", now_micros.div_euclid(1000)),
        ("ts_us", now_micros),
        ("ts_ns", now_micros.saturating_mul(1000)),
    ]
}

/// Debezium's default `unavailable.value.placeholder`, what an unchanged (TOAST) column is
/// written as (D-M20b.4, measured by K7): see [`unavailable`].
pub(crate) const UNAVAILABLE: &str = "__debezium_unavailable_value";

/// A Kafka Connect schema type; an `array`'s element and a `struct`'s fields with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Kind {
    Boolean,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    String,
    Bytes,
    Array(Box<ConnectSchema>),
    /// The fields, in order.
    Struct(Vec<(String, ConnectSchema)>),
}

impl Kind {
    /// The type's name in Connect's JSON schema: `boolean`, `int16`, …, `float`, `double`.
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Boolean => "boolean",
            Self::Int16 => "int16",
            Self::Int32 => "int32",
            Self::Int64 => "int64",
            Self::Float32 => "float",
            Self::Float64 => "double",
            Self::String => "string",
            Self::Bytes => "bytes",
            Self::Array(_) => "array",
            Self::Struct(_) => "struct",
        }
    }
}

/// A Kafka Connect schema, as `JsonConverter` writes it (and Debezium names it).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ConnectSchema {
    pub kind: Kind,
    pub optional: bool,
    pub name: Option<String>,
    pub version: Option<u32>,
    pub parameters: Vec<(&'static str, String)>,
    pub default: Option<&'static str>,
}

impl ConnectSchema {
    fn of(kind: Kind, optional: bool) -> Self {
        Self {
            kind,
            optional,
            name: None,
            version: None,
            parameters: Vec::new(),
            default: None,
        }
    }

    /// A Debezium or Connect semantic type: `name`, version 1.
    fn named(kind: Kind, optional: bool, name: &str) -> Self {
        Self {
            name: Some(name.to_string()),
            version: Some(1),
            ..Self::of(kind, optional)
        }
    }

    fn structure(
        fields: Vec<(String, ConnectSchema)>,
        optional: bool,
        name: String,
        version: Option<u32>,
    ) -> Self {
        Self {
            name: Some(name),
            version,
            ..Self::of(Kind::Struct(fields), optional)
        }
    }
}

/// The Connect schema of a source column (D-M20b.3), by its Arrow type and logical tag
/// (D-M19d.9): Debezium's defaults (`decimal.handling.mode=precise`,
/// `binary.handling.mode=bytes`, the micro time types) where the log's type says what the
/// column is. `column` names the top-level column in errors.
pub(crate) fn connect_schema(
    field: &Field,
    optional: bool,
    column: &str,
) -> Result<ConnectSchema, CodecError> {
    let tag = field.metadata().get(LOGICAL_TAG).map(String::as_str);
    let of = |kind| ConnectSchema::of(kind, optional);
    let named = |kind, name| ConnectSchema::named(kind, optional, name);
    Ok(match field.data_type() {
        DataType::Boolean => of(Kind::Boolean),
        DataType::Int16 => of(Kind::Int16),
        DataType::Int32 => of(Kind::Int32),
        DataType::Int64 => of(Kind::Int64),
        DataType::Float32 => of(Kind::Float32),
        DataType::Float64 => of(Kind::Float64),
        // `uint64` too: its decimal(20,0) keeps u64::MAX (D-M20b.3's first divergence).
        DataType::Decimal128(precision, scale) => ConnectSchema {
            parameters: vec![
                ("scale", scale.to_string()),
                ("connect.decimal.precision", precision.to_string()),
            ],
            ..named(Kind::Bytes, "org.apache.kafka.connect.data.Decimal")
        },
        DataType::Utf8 if tag == Some("json") => named(Kind::String, "io.debezium.data.Json"),
        DataType::Utf8 => of(Kind::String),
        DataType::Binary => of(Kind::Bytes),
        DataType::FixedSizeBinary(16) => named(Kind::String, "io.debezium.data.Uuid"),
        DataType::Date32 => named(Kind::Int32, "io.debezium.time.Date"),
        // Micro at every precision: the log doesn't carry it (D-M20b.3's second divergence).
        DataType::Time64(TimeUnit::Microsecond) => named(Kind::Int64, "io.debezium.time.MicroTime"),
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            named(Kind::Int64, "io.debezium.time.MicroTimestamp")
        }
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            named(Kind::String, "io.debezium.time.ZonedTimestamp")
        }
        DataType::List(element) => of(Kind::Array(Box::new(connect_schema(
            element,
            element.is_nullable(),
            column,
        )?))),
        other => {
            return Err(CodecError::Value {
                column: column.to_string(),
                detail: format!("Arrow type {other} has no Debezium type"),
            });
        }
    })
}

/// Debezium's `op`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    Create,
    Update,
    Delete,
    Read,
    Truncate,
}

impl Op {
    /// `c`, `u`, `d`, `r` or `t`, from our `_op` `I`, `U`, `D`, `r` or `T`.
    pub fn code(self) -> &'static str {
        match self {
            Self::Create => "c",
            Self::Update => "u",
            Self::Delete => "d",
            Self::Read => "r",
            Self::Truncate => "t",
        }
    }

    fn from_lineage(op: &str) -> Option<Self> {
        Some(match op {
            "I" => Self::Create,
            "U" => Self::Update,
            "D" => Self::Delete,
            "r" => Self::Read,
            _ if op == TRUNCATE_OP => Self::Truncate,
            _ => return None,
        })
    }
}

/// A scalar of the `source` block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Scalar {
    Null,
    Text(String),
    Int(i64),
}

/// Where in the source's log an event is: PostgreSQL's change LSN, MySQL's binlog place, or
/// the Kafka message it was read from.
#[derive(Debug, Clone, PartialEq, Eq)]
enum At {
    Pg {
        lsn: u64,
    },
    Binlog {
        server_id: u64,
        /// The transaction's GTID (`LogTxn::txn` in GTID mode); `None` in file/position mode.
        gtid: Option<String>,
        file: String,
        /// The event's `end_log_pos`, not Debezium's `pos` (normalized, D-M20b.9).
        pos: u64,
        row: u32,
    },
    Kafka {
        topic: String,
        /// The message's partition and offset; `None` for a snapshot job's truncate, which no
        /// message carried (D-M21h.7).
        message: Option<(u32, u64)>,
    },
}

/// One event's `source` facts (Q-M20b-1, decided B).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SourceFacts {
    /// The commit time (`_ts`), microseconds since the Unix epoch.
    ts_micros: i64,
    /// A snapshot row (`r`): `"incremental"` (D-M20b.5); otherwise `"false"`.
    snapshot: bool,
    db: String,
    at: At,
}

/// One Debezium change event (one message, before its tombstone): its key's and images' values
/// in the order of [`Envelope::key_columns`] and [`Envelope::value_columns`].
#[derive(Debug, Clone)]
pub(crate) struct Event<'a> {
    pub op: Op,
    /// `None` for a keyless table and a truncate.
    pub key: Option<Vec<Cell<'a>>>,
    pub before: Option<Vec<Cell<'a>>>,
    pub after: Option<Vec<Cell<'a>>>,
    pub source: SourceFacts,
}

/// A log in Debezium's terms: its names, its columns and its events.
#[derive(Debug)]
pub(crate) struct Envelope<'a> {
    pub connector: Connector,
    /// `<name>.<schema>.<table>` (MySQL: `<name>.<database>.<table>`).
    pub topic: String,
    /// The identifier's fields of the upsert schema; empty for a keyless table.
    pub key_columns: Vec<&'a Field>,
    /// The source columns of the upsert schema.
    pub value_columns: Vec<&'a Field>,
    /// Debezium's events of the log's, in source order: one each, but two for an update that
    /// changes the key (a delete under the old key, then a create under the new).
    pub events: Vec<Event<'a>>,
    source: &'a DebeziumSource,
    table: &'a str,
    schema: &'a str,
}

const OP_COLUMN: &str = LINEAGE_COLUMNS[0];
const TS_COLUMN: &str = LINEAGE_COLUMNS[1];
const SEQ_COLUMN: &str = LINEAGE_COLUMNS[3];
const SOURCE_DB_COLUMN: &str = LINEAGE_COLUMNS[4];

/// The log's events as Debezium's, in source order.
pub(crate) fn envelope<'a>(
    log: &'a TableChangeLog,
    source: &'a DebeziumSource,
) -> Result<Envelope<'a>, CodecError> {
    let value_columns: Vec<&Field> = log
        .schema
        .fields()
        .iter()
        .map(AsRef::as_ref)
        .filter(|f| !LINEAGE_COLUMNS.contains(&f.name().as_str()))
        .collect();
    let key_at = log
        .identifier
        .iter()
        .map(|id| {
            value_columns
                .iter()
                .position(|f| f.name() == id)
                .ok_or_else(|| {
                    CodecError::Shape(format!("the identifier column {id:?} isn't in the schema"))
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut txns = Txns {
        txns: log.txns.iter(),
        current: None,
        left: 0,
    };
    let mut events = Vec::new();
    for b in &log.events {
        let columns = Columns {
            values: &value_columns,
            key_at: &key_at,
        };
        batch_events(log, source, b, columns, &mut txns, &mut events)?;
    }
    Ok(Envelope {
        connector: source.connector,
        topic: debezium_topic(&log.table, source),
        key_columns: key_at.iter().map(|&i| value_columns[i]).collect(),
        value_columns,
        events,
        source,
        table: &log.table.name,
        schema: &log.table.schema,
    })
}

/// Each event's transaction, in order: the transactions' events add up to the rows; an event
/// past them (a snapshot log has none) has none.
struct Txns<'a> {
    txns: std::slice::Iter<'a, LogTxn>,
    current: Option<&'a LogTxn>,
    /// The current transaction's events still to come.
    left: u64,
}

impl<'a> Txns<'a> {
    fn next_event(&mut self) -> Option<&'a LogTxn> {
        while self.left == 0 {
            let t = self.txns.next()?;
            self.current = Some(t);
            self.left = t.events;
        }
        self.left -= 1;
        self.current
    }
}

/// The source columns, and the identifier's places among them.
#[derive(Clone, Copy)]
struct Columns<'c, 'a> {
    values: &'c [&'a Field],
    key_at: &'c [usize],
}

fn column<'b>(b: &'b RecordBatch, name: &str) -> Result<&'b ArrayRef, CodecError> {
    b.column_by_name(name)
        .ok_or_else(|| CodecError::Shape(format!("an event batch without {name}")))
}

fn text_column<'b>(
    b: &'b RecordBatch,
    name: &str,
) -> Result<&'b arrow_array::StringArray, CodecError> {
    column(b, name)?
        .as_string_opt::<i32>()
        .ok_or_else(|| CodecError::Shape(format!("{name} isn't text")))
}

fn batch_events<'a>(
    log: &'a TableChangeLog,
    source: &DebeziumSource,
    b: &'a RecordBatch,
    columns: Columns<'_, '_>,
    txns: &mut Txns<'_>,
    events: &mut Vec<Event<'a>>,
) -> Result<(), CodecError> {
    let ops = text_column(b, OP_COLUMN)?;
    let seqs = text_column(b, SEQ_COLUMN)?;
    let dbs = text_column(b, SOURCE_DB_COLUMN)?;
    let ts = column(b, TS_COLUMN)?
        .as_primitive_opt::<TimestampMicrosecondType>()
        .ok_or_else(|| CodecError::Shape(format!("no {TS_COLUMN} column of microseconds")))?;
    let before = column(b, BEFORE_IMAGE_COLUMN)?;
    let before_field = b
        .schema_ref()
        .field_with_name(BEFORE_IMAGE_COLUMN)
        .map_err(|e| CodecError::Shape(e.to_string()))?;
    let values: Vec<(&ArrayRef, &Field, Option<&arrow_array::BooleanArray>)> = columns
        .values
        .iter()
        .map(|f| {
            let mask = b
                .column_by_name(&format!("{UNCHANGED_MASK_PREFIX}{}", f.name()))
                .and_then(|m| m.as_boolean_opt());
            Ok((column(b, f.name())?, *f, mask))
        })
        .collect::<Result<_, CodecError>>()?;
    // The identifier's values of an image; `None` for a keyless table.
    let key_of = |cells: &[Cell<'a>]| -> Option<Vec<Cell<'a>>> {
        if columns.key_at.is_empty() {
            return None;
        }
        columns
            .key_at
            .iter()
            .map(|&i| cells.get(i).cloned())
            .collect()
    };
    for row in 0..b.num_rows() {
        if ops.is_null(row) || ts.is_null(row) || seqs.is_null(row) {
            return Err(CodecError::Shape("an event without its lineage".into()));
        }
        let op = Op::from_lineage(ops.value(row)).ok_or_else(|| CodecError::Value {
            column: OP_COLUMN.to_string(),
            detail: format!("an _op {:?} has no Debezium op", ops.value(row)),
        })?;
        let masked: Vec<bool> = values
            .iter()
            .map(|(_, _, mask)| mask.is_some_and(|m| m.is_valid(row) && m.value(row)))
            .collect();
        let row_values = values
            .iter()
            .zip(&masked)
            .map(|((a, f, _), masked)| match masked {
                true => Ok(unavailable(f)),
                false => cell(a, f, row, f.name()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let before_image: Option<Vec<Cell<'a>>> = match op {
            Op::Update | Op::Delete => {
                match cell(before, before_field, row, BEFORE_IMAGE_COLUMN)? {
                    Cell::Struct(fields) => Some(fields.into_iter().map(|(_, c)| c).collect()),
                    _ => None,
                }
            }
            _ => None,
        };
        // A key column the source didn't send (unchanged TOAST) takes the before-image's value:
        // the placeholder isn't the key. Without that value the key isn't known, and a message
        // keyed by the placeholder would be another row's: the log is refused.
        let mut key = match op {
            Op::Truncate => None,
            _ => key_of(&row_values),
        };
        for (cell, &i) in key.iter_mut().flatten().zip(columns.key_at) {
            if !masked[i] {
                continue;
            }
            match before_image.as_deref().and_then(|b| b.get(i)) {
                Some(old) if *old != Cell::Null => *cell = old.clone(),
                _ => {
                    return Err(CodecError::Value {
                        column: values[i].1.name().clone(),
                        detail: "a key column the source didn't send (an unchanged large value), \
                                 and its before-image doesn't hold it"
                            .into(),
                    });
                }
            }
        }
        let after = matches!(op, Op::Create | Op::Update | Op::Read).then_some(row_values);
        let txn = txns.next_event();
        // Only a job's truncate is in a snapshot log: a replayed chunk holds rows alone.
        let made = log.snapshot && op == Op::Truncate;
        let facts = SourceFacts {
            ts_micros: ts.value(row),
            snapshot: op == Op::Read,
            db: match source.connector {
                // A Kafka source's is `broker/prefix`.
                Connector::Postgresql | Connector::Kafka => {
                    let db = dbs.value(row);
                    db.split_once('/').map_or(db, |(_, name)| name).to_string()
                }
                Connector::Mysql | Connector::Mariadb => log.table.schema.clone(),
            },
            at: at(source, &log.table, seqs.value(row), txn, made)?,
        };
        // An update that changes the key is, as Debezium writes it (measured, K7), a delete
        // under the old key (its tombstone after it), then a create under the new.
        let old_key = before_image
            .as_deref()
            .filter(|_| op == Op::Update)
            .and_then(key_of)
            .filter(|old| old.iter().all(|c| *c != Cell::Null) && Some(old) != key.as_ref());
        match old_key {
            Some(old) => {
                events.push(Event {
                    op: Op::Delete,
                    key: Some(old),
                    before: before_image,
                    after: None,
                    source: facts.clone(),
                });
                events.push(Event {
                    op: Op::Create,
                    key,
                    before: None,
                    after,
                    source: facts,
                });
            }
            None => events.push(Event {
                op,
                key,
                before: before_image,
                after,
                source: facts,
            }),
        }
    }
    Ok(())
}

/// The placeholder in a `uuid` array, `b68a35a7-17ad-35b3-af2a-ae46edb4545a`: Java's
/// `UUID.nameUUIDFromBytes` of its bytes.
pub(crate) const UNAVAILABLE_UUID: [u8; 16] =
    0xb68a_35a7_17ad_35b3_af2a_ae46_edb4_545a_u128.to_be_bytes();

/// An unchanged (TOAST) column's value, as Debezium 3.8 writes its placeholder (measured, K7):
/// the text in a string or `json` column, its UTF-8 bytes in a binary one, the list of the text
/// in a list of strings, its bytes in a list of binaries, its UUID in a list of uuids, and the
/// bytes as numbers in a list of 32- or 64-bit integers or of dates (its day numbers). Every other
/// type is null, as Debezium writes each one measured (lists of `smallint`, `numeric`, floats,
/// `boolean`, times and timestamps); the column is optional in the value's schema.
pub(crate) fn unavailable(field: &Field) -> Cell<'static> {
    match field.data_type() {
        DataType::Utf8 => Cell::Text(UNAVAILABLE),
        DataType::Binary => Cell::Bytes(UNAVAILABLE.as_bytes()),
        DataType::List(element) => match element.data_type() {
            DataType::Utf8 => Cell::List(vec![Cell::Text(UNAVAILABLE)]),
            DataType::Binary => Cell::List(vec![Cell::Bytes(UNAVAILABLE.as_bytes())]),
            DataType::FixedSizeBinary(16) => Cell::List(vec![Cell::Uuid(&UNAVAILABLE_UUID)]),
            DataType::Int32 | DataType::Int64 | DataType::Date32 => Cell::List(
                UNAVAILABLE
                    .bytes()
                    .map(|b| Cell::Int(i64::from(b)))
                    .collect(),
            ),
            _ => Cell::Null,
        },
        _ => Cell::Null,
    }
}

/// The event's place, from its `_seq` and its transaction. `made`: the pipeline made the event (a
/// snapshot job's truncate), whose Kafka `_seq` is then the last message's committed for any table,
/// not its own.
fn at(
    source: &DebeziumSource,
    table: &TableRef,
    seq: &str,
    txn: Option<&LogTxn>,
    made: bool,
) -> Result<At, CodecError> {
    let seq = SourceSeq::parse_lineage(seq).map_err(|e| CodecError::Value {
        column: SEQ_COLUMN.to_string(),
        detail: e.to_string(),
    })?;
    match (source.connector, seq) {
        (Connector::Postgresql, SourceSeq::Pg(lsn)) => Ok(At::Pg { lsn: lsn.0 }),
        (
            Connector::Mysql | Connector::Mariadb,
            SourceSeq::Binlog {
                file_index,
                end_log_pos,
                index,
            },
        ) => {
            let missing = |what: &str| {
                CodecError::Source(format!("a {} source needs its {what}", source.connector))
            };
            let server_id = source.server_id.ok_or_else(|| missing("server_id"))?;
            let base = source
                .binlog_base
                .as_deref()
                .ok_or_else(|| missing("binlog_base"))?;
            let gtid = txn.and_then(|t| match &t.txn {
                SourcePosition::MySqlGtid(set) => Some(set.to_string()),
                SourcePosition::MariaDbGtid(state) => Some(state.to_string()),
                SourcePosition::Pg(_)
                | SourcePosition::BinlogFile(_)
                | SourcePosition::Kafka(_) => None,
            });
            Ok(At::Binlog {
                server_id,
                gtid,
                file: format!("{base}.{file_index:06}"),
                pos: end_log_pos,
                row: index,
            })
        }
        (Connector::Kafka, SourceSeq::Kafka { partition, offset }) => {
            let topics = source.topics.as_deref().ok_or_else(|| {
                CodecError::Source("a kafka source needs its topic template".into())
            })?;
            Ok(At::Kafka {
                topic: topics
                    .replace("{schema}", &table.schema)
                    .replace("{table}", &table.name),
                message: (!made).then_some((partition, offset)),
            })
        }
        (connector, seq) => Err(CodecError::Source(format!(
            "a {connector} source with a _seq of another dialect ({seq})"
        ))),
    }
}

impl Envelope<'_> {
    /// The key's schema, `<topic>.Key`; `None` for a keyless table. With `table_in_key` (a
    /// shared topic), [`TABLE_KEY_FIELD`] follows the key's columns, a required string, as
    /// Debezium's topic router adds it.
    ///
    /// # Errors
    /// [`CodecError::Shape`] when a key column is named [`TABLE_KEY_FIELD`] in a shared topic.
    pub fn key_schema(&self, table_in_key: bool) -> Result<Option<ConnectSchema>, CodecError> {
        key_schema(&self.key_columns, &self.topic, table_in_key)
    }

    /// The value's schema, `<topic>.Envelope` version 2, its fields in Debezium 3.8's order. In
    /// the images only the identifier's columns are required: our log doesn't keep a source
    /// column's `NOT NULL` (an image may hold a null where Debezium writes a fallback, K7).
    pub fn value_schema(&self) -> Result<ConnectSchema, CodecError> {
        let image = image_schema(&self.value_columns, &self.key_columns, &self.topic, true)?;
        let transaction = ConnectSchema::structure(
            vec![
                ("id".into(), ConnectSchema::of(Kind::String, false)),
                ("total_order".into(), ConnectSchema::of(Kind::Int64, false)),
                (
                    "data_collection_order".into(),
                    ConnectSchema::of(Kind::Int64, false),
                ),
            ],
            true,
            "event.block".into(),
            Some(1),
        );
        let fields = vec![
            ("before".into(), image.clone()),
            ("after".into(), image),
            ("source".into(), source_schema(self.connector)),
            ("transaction".into(), transaction),
            ("op".into(), ConnectSchema::of(Kind::String, false)),
            ("ts_ms".into(), ConnectSchema::of(Kind::Int64, true)),
            ("ts_us".into(), ConnectSchema::of(Kind::Int64, true)),
            ("ts_ns".into(), ConnectSchema::of(Kind::Int64, true)),
        ];
        Ok(ConnectSchema::structure(
            fields,
            false,
            format!("{}.Envelope", self.topic),
            Some(2),
        ))
    }

    /// An event's `source` block, in its schema's order (D-M20b.8: `ts_ms` and `ts_us` are the
    /// commit time, `ts_ns` the same × 1000).
    pub fn source_values(&self, facts: &SourceFacts) -> Vec<(&'static str, Scalar)> {
        let text = |s: &str| Scalar::Text(s.to_string());
        let ts = facts.ts_micros;
        source_table(self.connector)
            .map(|f| {
                let v = match (f.fact, &facts.at) {
                    (Fact::Version, _) => text(&self.source.version),
                    (Fact::Connector, _) => text(self.connector.as_str()),
                    (Fact::Name, _) => text(&self.source.name),
                    (Fact::TsMs, _) => Scalar::Int(ts.div_euclid(1000)),
                    (Fact::Snapshot, _) => text(if facts.snapshot {
                        "incremental"
                    } else {
                        "false"
                    }),
                    (Fact::Db, _) => text(&facts.db),
                    (Fact::TsUs, _) => Scalar::Int(ts),
                    (Fact::TsNs, _) => Scalar::Int(ts.saturating_mul(1000)),
                    (Fact::Schema, _) => text(self.schema),
                    (Fact::Table, _) => text(self.table),
                    (Fact::Lsn, At::Pg { lsn }) => Scalar::Int(*lsn as i64),
                    (Fact::ServerId, At::Binlog { server_id, .. }) => {
                        Scalar::Int(*server_id as i64)
                    }
                    (Fact::Gtid, At::Binlog { gtid: Some(g), .. }) => text(g),
                    (Fact::File, At::Binlog { file, .. }) => text(file),
                    (Fact::Pos, At::Binlog { pos, .. }) => Scalar::Int(*pos as i64),
                    (Fact::Row, At::Binlog { row, .. }) => Scalar::Int(i64::from(*row)),
                    (Fact::Topic, At::Kafka { topic, .. }) => text(topic),
                    (
                        Fact::Partition,
                        At::Kafka {
                            message: Some((partition, _)),
                            ..
                        },
                    ) => Scalar::Int(i64::from(*partition)),
                    (
                        Fact::Offset,
                        At::Kafka {
                            message: Some((_, offset)),
                            ..
                        },
                    ) => Scalar::Int(*offset as i64),
                    _ => Scalar::Null,
                };
                (f.name, v)
            })
            .collect()
    }
}

/// The key's schema of a table whose identifier is `key_columns`, `<topic>.Key`; `None` for a
/// keyless table. With `table_in_key` (a shared topic), [`TABLE_KEY_FIELD`] follows the key's
/// columns, a required string, as Debezium's topic router adds it.
pub(crate) fn key_schema(
    key_columns: &[&Field],
    topic: &str,
    table_in_key: bool,
) -> Result<Option<ConnectSchema>, CodecError> {
    if key_columns.is_empty() {
        return Ok(None);
    }
    let mut fields = key_columns
        .iter()
        .map(|f| Ok((f.name().clone(), connect_schema(f, false, f.name())?)))
        .collect::<Result<Vec<_>, CodecError>>()?;
    if table_in_key {
        if fields.iter().any(|(name, _)| name == TABLE_KEY_FIELD) {
            return Err(CodecError::Shape(format!(
                "topic {topic}: a key column is named {TABLE_KEY_FIELD}, the field a shared \
                 topic's key names its table with"
            )));
        }
        fields.push((
            TABLE_KEY_FIELD.to_string(),
            ConnectSchema::of(Kind::String, false),
        ));
    }
    Ok(Some(ConnectSchema::structure(
        fields,
        false,
        format!("{topic}.Key"),
        None,
    )))
}

/// An image's schema, `<topic>.Value`: the source columns, only the identifier's required (our
/// log doesn't keep a source column's `NOT NULL`, K7). Optional in the envelope's `before` and
/// `after`; required as an upsert topic's value (D-M20f.1, K13).
pub(crate) fn image_schema(
    value_columns: &[&Field],
    key_columns: &[&Field],
    topic: &str,
    optional: bool,
) -> Result<ConnectSchema, CodecError> {
    let is_key = |f: &Field| key_columns.iter().any(|k| k.name() == f.name());
    let fields = value_columns
        .iter()
        .map(|f| Ok((f.name().clone(), connect_schema(f, !is_key(f), f.name())?)))
        .collect::<Result<_, CodecError>>()?;
    Ok(ConnectSchema::structure(
        fields,
        optional,
        format!("{topic}.Value"),
        None,
    ))
}

/// What a `source` field holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fact {
    Version,
    Connector,
    Name,
    TsMs,
    Snapshot,
    Db,
    TsUs,
    TsNs,
    Schema,
    Table,
    Lsn,
    ServerId,
    Gtid,
    File,
    Pos,
    Row,
    Topic,
    Partition,
    Offset,
    /// Optional, and not in the log (Q-M20b-1): `sequence`, `txId`, `xmin`, `origin`,
    /// `origin_lsn`, `thread`, `query`.
    Absent,
}

/// One field of the `source` block: its schema and its value come from the same row.
struct SourceField {
    name: &'static str,
    kind: Kind,
    optional: bool,
    fact: Fact,
}

const fn field(name: &'static str, kind: Kind, optional: bool, fact: Fact) -> SourceField {
    SourceField {
        name,
        kind,
        optional,
        fact,
    }
}

/// The fields every connector's `source` block starts with, as Debezium 3.8 declares them (the
/// golden's schemas).
static SOURCE_HEAD: [SourceField; 9] = [
    field("version", Kind::String, false, Fact::Version),
    field("connector", Kind::String, false, Fact::Connector),
    field("name", Kind::String, false, Fact::Name),
    field("ts_ms", Kind::Int64, false, Fact::TsMs),
    field("snapshot", Kind::String, true, Fact::Snapshot),
    field("db", Kind::String, false, Fact::Db),
    field("sequence", Kind::String, true, Fact::Absent),
    field("ts_us", Kind::Int64, true, Fact::TsUs),
    field("ts_ns", Kind::Int64, true, Fact::TsNs),
];

static PG_SOURCE_TAIL: [SourceField; 7] = [
    field("schema", Kind::String, false, Fact::Schema),
    field("table", Kind::String, false, Fact::Table),
    field("txId", Kind::Int64, true, Fact::Absent),
    field("lsn", Kind::Int64, true, Fact::Lsn),
    field("xmin", Kind::Int64, true, Fact::Absent),
    field("origin", Kind::String, true, Fact::Absent),
    field("origin_lsn", Kind::Int64, true, Fact::Absent),
];

static BINLOG_SOURCE_TAIL: [SourceField; 8] = [
    field("table", Kind::String, true, Fact::Table),
    field("server_id", Kind::Int64, false, Fact::ServerId),
    field("gtid", Kind::String, true, Fact::Gtid),
    field("file", Kind::String, false, Fact::File),
    field("pos", Kind::Int64, false, Fact::Pos),
    field("row", Kind::Int32, false, Fact::Row),
    field("thread", Kind::Int64, true, Fact::Absent),
    field("query", Kind::String, true, Fact::Absent),
];

/// A Kafka source's (ours, M21h): the table, then the message the event was read from. No message
/// carried a snapshot job's truncate, so its `partition` and `offset` are null (D-M21h.7).
static KAFKA_SOURCE_TAIL: [SourceField; 5] = [
    field("schema", Kind::String, false, Fact::Schema),
    field("table", Kind::String, false, Fact::Table),
    field("topic", Kind::String, false, Fact::Topic),
    field("partition", Kind::Int32, true, Fact::Partition),
    field("offset", Kind::Int64, true, Fact::Offset),
];

fn source_table(connector: Connector) -> impl Iterator<Item = &'static SourceField> {
    let tail: &'static [SourceField] = match connector {
        Connector::Postgresql => &PG_SOURCE_TAIL,
        Connector::Mysql | Connector::Mariadb => &BINLOG_SOURCE_TAIL,
        Connector::Kafka => &KAFKA_SOURCE_TAIL,
    };
    SOURCE_HEAD.iter().chain(tail)
}

/// The `source` block's schema, `io.debezium.connector.<connector>.Source` version 1 (a Kafka
/// source's, ours: `io.data_avalanche.connector.kafka.Source`).
fn source_schema(connector: Connector) -> ConnectSchema {
    let fields = source_table(connector)
        .map(|f| {
            let schema = match f.fact {
                Fact::Snapshot => ConnectSchema {
                    parameters: vec![(
                        "allowed",
                        "true,first,first_in_data_collection,last_in_data_collection,last,false,\
                         incremental"
                            .into(),
                    )],
                    default: Some("false"),
                    ..ConnectSchema::named(f.kind.clone(), f.optional, "io.debezium.data.Enum")
                },
                _ => ConnectSchema::of(f.kind.clone(), f.optional),
            };
            (f.name.to_string(), schema)
        })
        .collect();
    ConnectSchema::structure(
        fields,
        false,
        connector.source_schema_name().to_string(),
        Some(1),
    )
}

/// A uuid's text, hyphenated (`io.debezium.data.Uuid`). A `Cell::Uuid` comes from a
/// FixedSizeBinary(16) column: always 16 bytes.
pub(crate) fn uuid_text(b: &[u8]) -> String {
    uuid::Uuid::from_slice(b)
        .expect("16 bytes")
        .hyphenated()
        .to_string()
}

/// A UTC instant's ISO text with `Z` (`io.debezium.time.ZonedTimestamp`).
pub(crate) fn zoned_text(micros: i64) -> String {
    format!("{}Z", timestamp_text(micros, 'T'))
}

/// `v` as the big-endian two's complement bytes Java's `BigInteger.toByteArray` gives: the
/// fewest that keep the sign (Connect's `Decimal`).
pub(crate) fn twos_complement(v: i128) -> Vec<u8> {
    let bytes = v.to_be_bytes();
    let mut start = 0;
    while start < bytes.len() - 1 {
        let (b, next) = (bytes[start], bytes[start + 1]);
        if (b == 0x00 && next & 0x80 == 0) || (b == 0xFF && next & 0x80 != 0) {
            start += 1;
        } else {
            break;
        }
    }
    bytes[start..].to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debezium_topic_is_name_schema_table() {
        let source = |connector, server_id: Option<u64>| DebeziumSource {
            connector,
            name: "dbserver1".into(),
            version: "3.8.0.Final".into(),
            server_id,
            binlog_base: server_id.map(|_| "mysql-bin".into()),
            topics: None,
        };
        // PostgreSQL: `<name>.<schema>.<table>`.
        assert_eq!(
            debezium_topic(
                &TableRef::new("public", "orders"),
                &source(Connector::Postgresql, None)
            ),
            "dbserver1.public.orders"
        );
        // MySQL and MariaDB: `<name>.<database>.<table>`, the database being the table's schema.
        for connector in [Connector::Mysql, Connector::Mariadb] {
            assert_eq!(
                debezium_topic(
                    &TableRef::new("inventory", "orders"),
                    &source(connector, Some(1))
                ),
                "dbserver1.inventory.orders"
            );
        }
    }

    #[test]
    fn twos_complement_is_minimal() {
        assert_eq!(twos_complement(0), [0x00]);
        assert_eq!(twos_complement(127), [0x7F]);
        assert_eq!(twos_complement(128), [0x00, 0x80]);
        assert_eq!(twos_complement(-1), [0xFF]);
        assert_eq!(twos_complement(-128), [0x80]);
        assert_eq!(twos_complement(-129), [0xFF, 0x7F]);
        assert_eq!(
            twos_complement(i128::from(u64::MAX)),
            [0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]
        );
        // -98765.432 at scale 3, Debezium's "+hz1iA==".
        assert_eq!(twos_complement(-98_765_432), [0xFA, 0x1C, 0xF5, 0x88]);
    }
}
