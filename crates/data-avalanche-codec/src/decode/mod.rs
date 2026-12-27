//! Change messages read back (1.5.0 M21c, the Kafka source; `Type_Mapping.md` Hop 1 for a Kafka
//! source, the inverse of Hop 3c): a topic's messages, Debezium's change events or an upsert
//! topic's rows, in JSON (`JsonConverter` with its schemas), Avro or Protobuf (Confluent's wire
//! format, the writer's schema from the registry), become a table's changes and the columns the
//! writer's schema gives them. Each converter's schema is read into one model,
//! [`ConnectSchema`]; the values into a [`Datum`]; and one layer gives both their meaning.

mod avro;
mod connect;
mod json;
mod protobuf;

pub use avro::{AvroSchema, avro_message, framed};
pub use connect::{ConnectField, ConnectSchema, ConnectType, Datum, UNAVAILABLE};
pub use json::{json_key_schema, json_message, json_schema};
pub use protobuf::{ProtobufSchema, protobuf_message};

use std::collections::BTreeMap;

use data_avalanche_core::{ColumnSchema, ColumnValue, LogicalType, Op, Row};

use connect::{Conv, column, convert};

/// The key field Debezium's topic router adds on a shared topic: not a column.
pub const PHYSICAL_TABLE_FIELD: &str = "__dbz__physicalTableIdentifier";

/// The field `ExtractNewRecordState`'s `rewrite` delete handling adds to an upsert topic's row:
/// `"true"` for a delete. Not a column.
pub const DELETED_FIELD: &str = "__deleted";

/// Which shape a topic's messages have.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Envelope {
    /// Debezium's change event: `before`, `after`, `source`, `op`, `ts_ms`.
    #[default]
    Debezium,
    /// An upsert topic's row, as Debezium's `ExtractNewRecordState` writes it: the row alone, a
    /// tombstone for a delete.
    Upsert,
}

/// `tables.numeric_overflow_action`: a decimal beyond 38 digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NumericOverflow {
    /// Its text.
    #[default]
    String,
    /// The table halts (`NUMERIC_OVERFLOW`).
    Error,
}

/// How messages are read.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DecodeOptions {
    pub envelope: Envelope,
    pub numeric_overflow: NumericOverflow,
    /// The table's `tables.column_type_overrides`, by column name.
    pub column_types: BTreeMap<String, LogicalType>,
    /// The table's identifier column when it is one column: an upsert topic's tombstone whose
    /// key is a scalar (it names no field) is a delete of this column, the key its value.
    pub scalar_key: Option<String>,
}

/// Why a message can't be read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    /// The bytes aren't the topic's format or envelope.
    #[error("{0}")]
    Malformed(String),
    /// A value doesn't fit its column.
    #[error("column {column:?}: {detail}")]
    Value { column: String, detail: String },
    /// A decimal beyond 38 digits under `numeric_overflow_action: error`.
    #[error("column {column:?}: a decimal beyond 38 digits")]
    Overflow { column: String },
}

/// A message read back.
#[derive(Debug, Clone, PartialEq)]
pub struct ChangeMessage {
    pub body: Body,
    /// The row's columns, as the writer's schema gives them; `None` when the message has no row
    /// schema (a tombstone, an upsert topic's delete).
    pub columns: Option<Vec<ColumnSchema>>,
    /// The key's fields, as the writer's key schema names them; `None` without a key schema
    /// (a keyless table, a truncate).
    pub key: Option<Vec<String>>,
    /// The source's commit time (`source.ts_us`, else `source.ts_ms`), microseconds.
    pub commit_ts_micros: Option<i64>,
}

/// What a message says.
#[derive(Debug, Clone, PartialEq)]
pub enum Body {
    /// A row change.
    Change {
        op: Op,
        before: Option<Row>,
        after: Option<Row>,
    },
    /// Every row of the table removed (op `t`).
    Truncate,
    /// A Debezium envelope's tombstone, after a delete: nothing for the table.
    Tombstone,
}

/// The columns a writer's value schema gives its table: Debezium's `after` (else `before`), or an
/// upsert topic's row.
///
/// # Errors
/// [`DecodeError::Malformed`] for a schema that isn't the envelope's; [`DecodeError::Overflow`]
/// for a decimal beyond 38 digits under `numeric_overflow_action: error`.
pub fn row_columns(
    value: &ConnectSchema,
    opts: &DecodeOptions,
) -> Result<Vec<ColumnSchema>, DecodeError> {
    let row = match opts.envelope {
        Envelope::Debezium => value
            .field("after")
            .or_else(|| value.field("before"))
            .map(|(_, f)| &f.schema)
            .ok_or_else(|| malformed("a Debezium value schema without before and after"))?,
        Envelope::Upsert => value,
    };
    let upsert = opts.envelope == Envelope::Upsert;
    Ok(columns(row, opts)?
        .into_iter()
        .map(|(c, _)| c)
        .filter(|c| !(upsert && c.name == DELETED_FIELD))
        .collect())
}

/// The key schema's fields: the table's identifier (without the topic router's
/// [`PHYSICAL_TABLE_FIELD`]).
pub fn key_fields(key: &ConnectSchema) -> Vec<String> {
    key.fields()
        .iter()
        .filter(|f| f.name != PHYSICAL_TABLE_FIELD)
        .map(|f| f.name.clone())
        .collect()
}

/// One side of a message: its schema and its value, `None` for a null.
pub(crate) type Side = Option<(ConnectSchema, Datum)>;

/// A message whose key and value have been read: its meaning in `opts.envelope`.
pub(crate) fn message(
    key: Side,
    value: Side,
    opts: &DecodeOptions,
) -> Result<ChangeMessage, DecodeError> {
    // A key that isn't a struct (a scalar key) names no fields: the `primary_key` override decides.
    let key_fields = key
        .as_ref()
        .filter(|(s, _)| matches!(s.kind, ConnectType::Struct(_)))
        .map(|(s, _)| self::key_fields(s));
    match opts.envelope {
        Envelope::Debezium => debezium(key_fields, value, opts),
        Envelope::Upsert => upsert(key, key_fields, value, opts),
    }
}

fn debezium(
    key: Option<Vec<String>>,
    value: Side,
    opts: &DecodeOptions,
) -> Result<ChangeMessage, DecodeError> {
    let (schema, mut values) = match value {
        None => {
            return Ok(ChangeMessage {
                body: Body::Tombstone,
                columns: None,
                key,
                commit_ts_micros: None,
            });
        }
        Some((schema, Datum::Struct(values))) => (schema, values),
        Some(_) => return Err(malformed("a Debezium value isn't a change event")),
    };
    fn field<'a>(
        schema: &'a ConnectSchema,
        values: &'a [Datum],
        name: &str,
    ) -> Option<(&'a ConnectField, &'a Datum)> {
        schema.field(name).map(|(i, f)| (f, &values[i]))
    }
    let op = match field(&schema, &values, "op") {
        Some((_, Datum::String(op))) => op.clone(),
        _ => return Err(malformed("a Debezium change event without its op")),
    };
    let commit_ts_micros =
        field(&schema, &values, "source").and_then(|(f, d)| source_time(&f.schema, d));
    let row_schema = field(&schema, &values, "after")
        .or_else(|| field(&schema, &values, "before"))
        .map(|(f, _)| f.schema.clone());
    let op = match op.as_str() {
        "c" => Op::Insert,
        "u" => Op::Update,
        "d" => Op::Delete,
        "r" => Op::Snapshot,
        "t" => {
            let columns = match &row_schema {
                Some(s) => Some(columns(s, opts)?.into_iter().map(|(c, _)| c).collect()),
                None => None,
            };
            return Ok(ChangeMessage {
                body: Body::Truncate,
                columns,
                key,
                commit_ts_micros,
            });
        }
        other => return Err(malformed(&format!("a Debezium op {other:?}"))),
    };
    let Some(row_schema) = row_schema else {
        return Err(malformed(
            "a Debezium change event without before and after",
        ));
    };
    let columns = columns(&row_schema, opts)?;
    let mut image = |name: &str| -> Result<Option<Row>, DecodeError> {
        let Some((i, _)) = schema.field(name) else {
            return Ok(None);
        };
        match std::mem::replace(&mut values[i], Datum::Null) {
            Datum::Null => Ok(None),
            Datum::Struct(v) => row(&columns, v).map(Some),
            _ => Err(malformed(&format!("{name} isn't a row"))),
        }
    };
    let (before, after) = (image("before")?, image("after")?);
    Ok(ChangeMessage {
        body: Body::Change { op, before, after },
        columns: Some(columns.into_iter().map(|(c, _)| c).collect()),
        key,
        commit_ts_micros,
    })
}

fn upsert(
    key: Side,
    key_fields: Option<Vec<String>>,
    value: Side,
    opts: &DecodeOptions,
) -> Result<ChangeMessage, DecodeError> {
    match value {
        Some((schema, Datum::Struct(mut values))) => {
            // `rewrite`'s marker: read, then left out of the row.
            let deleted = match schema.field(DELETED_FIELD) {
                Some((i, _)) => {
                    let d = values.remove(i);
                    let mut s = schema.clone();
                    if let ConnectType::Struct(fields) = &mut s.kind {
                        fields.remove(i);
                    }
                    (d == Datum::String("true".into()), s)
                }
                None => (false, schema),
            };
            let (deleted, schema) = deleted;
            let columns = columns(&schema, opts)?;
            let image = row(&columns, values)?;
            let (op, before, after) = if deleted {
                (Op::Delete, Some(image), None)
            } else {
                (Op::Update, None, Some(image))
            };
            Ok(ChangeMessage {
                body: Body::Change { op, before, after },
                columns: Some(columns.into_iter().map(|(c, _)| c).collect()),
                key: key_fields,
                commit_ts_micros: None,
            })
        }
        Some(_) => Err(malformed("an upsert topic's value isn't a row")),
        None => {
            let (schema, values) = match key {
                Some((schema, Datum::Struct(values))) => (schema, values),
                Some((schema, d)) => return scalar_tombstone(&schema, d, opts),
                None => return Err(malformed("a tombstone without a key")),
            };
            let pairs: Vec<_> = schema
                .fields()
                .iter()
                .zip(values)
                .filter(|(f, _)| f.name != PHYSICAL_TABLE_FIELD)
                .collect();
            let mut out = Vec::with_capacity(pairs.len());
            for (f, d) in pairs {
                let (_, conv) = column(&f.name, &f.schema, opts)?;
                out.push((f.name.clone(), convert(&f.name, &conv, d)?));
            }
            Ok(ChangeMessage {
                body: Body::Change {
                    op: Op::Delete,
                    before: Some(Row(out)),
                    after: None,
                },
                columns: None,
                key: key_fields,
                commit_ts_micros: None,
            })
        }
    }
}

/// An upsert topic's tombstone whose key `d` is a scalar (of schema `schema`): a delete of
/// `opts.scalar_key`, the key its value as that column's type reads it.
fn scalar_tombstone(
    schema: &ConnectSchema,
    d: Datum,
    opts: &DecodeOptions,
) -> Result<ChangeMessage, DecodeError> {
    let Some(name) = &opts.scalar_key else {
        return Err(malformed(
            "a tombstone whose key is a scalar, which names no column: tables.primary_key must \
             name its one column",
        ));
    };
    let (_, conv) = column(name, schema, opts)?;
    Ok(ChangeMessage {
        body: Body::Change {
            op: Op::Delete,
            before: Some(Row(vec![(name.clone(), convert(name, &conv, d)?)])),
            after: None,
        },
        columns: None,
        key: None,
        commit_ts_micros: None,
    })
}

fn columns(
    row: &ConnectSchema,
    opts: &DecodeOptions,
) -> Result<Vec<(ColumnSchema, Conv)>, DecodeError> {
    let ConnectType::Struct(fields) = &row.kind else {
        return Err(malformed("a row schema that isn't a struct"));
    };
    fields
        .iter()
        .map(|f| column(&f.name, &f.schema, opts))
        .collect()
}

fn row(columns: &[(ColumnSchema, Conv)], values: Vec<Datum>) -> Result<Row, DecodeError> {
    if values.len() != columns.len() {
        return Err(malformed(
            "a row with another number of fields than its schema",
        ));
    }
    columns
        .iter()
        .zip(values)
        .map(|((c, conv), d)| Ok((c.name.clone(), convert(&c.name, conv, d)?)))
        .collect::<Result<Vec<(String, ColumnValue)>, _>>()
        .map(Row)
}

/// `source.ts_us`, else `source.ts_ms` × 1000.
fn source_time(s: &ConnectSchema, d: &Datum) -> Option<i64> {
    let Datum::Struct(values) = d else {
        return None;
    };
    let at = |name: &str| match s.field(name).map(|(i, _)| &values[i]) {
        Some(Datum::Int(v)) => Some(*v),
        _ => None,
    };
    at("ts_us").or_else(|| at("ts_ms").and_then(|ms| ms.checked_mul(1000)))
}

/// Why a zigzag varint can't be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Varint {
    /// The bytes end inside it.
    CutShort,
    /// Its tenth byte holds more than the 64th bit.
    TooLong,
}

/// A zigzag varint of at most 64 bits taken from the front of `b`: Avro's `int` and `long`, and
/// Confluent's Protobuf message indexes.
pub(crate) fn zigzag(b: &mut &[u8]) -> Result<i64, Varint> {
    let mut v: u64 = 0;
    for shift in (0..64).step_by(7) {
        let (&x, rest) = b.split_first().ok_or(Varint::CutShort)?;
        *b = rest;
        if shift == 63 && x > 1 {
            return Err(Varint::TooLong);
        }
        v |= u64::from(x & 0x7F) << shift;
        if x & 0x80 == 0 {
            #[expect(clippy::cast_possible_wrap, reason = "zigzag decoding")]
            return Ok(((v >> 1) as i64) ^ -((v & 1) as i64));
        }
    }
    Err(Varint::TooLong)
}

pub(crate) fn malformed(what: &str) -> DecodeError {
    DecodeError::Malformed(what.to_owned())
}

/// The most Kafka Connect types a writer's schema expands to: a named type is expanded at each
/// use, so a small text can stand for an exponential tree.
pub(crate) const MAX_SCHEMA_NODES: usize = 100_000;

/// The deepest a writer's schema's types nest (a struct, a list or a map in another).
pub(crate) const MAX_SCHEMA_DEPTH: usize = 64;

/// A schema (`a_format`: "an Avro", "a Protobuf") expanding past [`MAX_SCHEMA_NODES`].
pub(crate) fn too_large(a_format: &str) -> DecodeError {
    DecodeError::Malformed(format!(
        "{a_format} schema that expands to more than {MAX_SCHEMA_NODES} Kafka Connect types"
    ))
}

/// A schema (`a_format`) nesting past [`MAX_SCHEMA_DEPTH`].
pub(crate) fn too_deep(a_format: &str) -> DecodeError {
    DecodeError::Malformed(format!(
        "{a_format} schema whose types nest more than {MAX_SCHEMA_DEPTH} levels deep"
    ))
}
