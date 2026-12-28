//! The `debezium` envelope in Avro (DA-SINK-19, D-M20b.3–9): each event as Debezium 3.8 writes
//! it through Confluent's `AvroConverter`, in Confluent's wire format (`0x00`, the 4-byte
//! big-endian schema id, the datum). The key's and the value's Avro schemas are the ones the
//! converter derives from Debezium's Connect schemas ([`debezium_avro_schemas`]): records named
//! after the Connect structs, an optional field a `["null", T]` union with a null default, and
//! the Connect type in the `connect.*` properties. The datums are written by `arrow-avro`'s
//! encoder from Arrow arrays of the envelope's values, with our schema's text as its writer
//! schema.

use std::collections::BTreeSet;
use std::io::Write;
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Decimal128Builder, Float32Builder, Float64Builder, Int32Builder,
    Int64Builder, StringBuilder,
};
use arrow_array::{ArrayRef, ListArray, RecordBatch, StructArray};
use arrow_avro::schema::{FingerprintStrategy, SCHEMA_METADATA_KEY};
use arrow_avro::writer::WriterBuilder;
use arrow_avro::writer::format::AvroSoeFormat;
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema};
use data_avalanche_core::{TableChangeLog, TableChangeSet};

use crate::avro::avro_name;
use crate::cell::Cell;
use crate::debezium::{
    ConnectSchema, DebeziumSource, Envelope, KafkaMessage, Kind, Scalar, encode_times, envelope,
    push_event, uuid_text, zoned_text,
};
use crate::debezium_upsert::{Upserts, upserts};
use crate::json::{Obj, string};
use crate::{CodecError, Encoding};

/// How [`debezium_avro`] writes the messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DebeziumAvro {
    /// A tombstone (the key, a null value) after each delete of a keyed table (D-M20b.7).
    pub tombstones: bool,
    /// The encode time, microseconds since the Unix epoch: the envelope's `ts_ms`, `ts_us` and
    /// `ts_ns` (D-M20b.8).
    pub now_micros: i64,
    /// The id of the key's subject's schema ([`AvroSchemas::key`]; the subject depends on the
    /// registry's strategy), framed into every key.
    pub key_schema_id: u32,
    /// The id of the value's subject's schema ([`AvroSchemas::value`]), framed into every value.
    pub value_schema_id: u32,
    /// Tables share the topic: each key also carries the field Debezium's topic router adds,
    /// [`TABLE_KEY_FIELD`](crate::TABLE_KEY_FIELD), valued with the table's own topic
    /// (`<prefix>.<schema>.<table>`), as in [`DebeziumJson`](crate::DebeziumJson).
    pub table_in_key: bool,
}

/// A log's Avro schemas, as JSON text: the key's (`<topic>.Key`; `None` for a keyless table) and
/// the value's (`<topic>.Envelope`), to register under `<topic>-key` and `<topic>-value` (the
/// topic strategy), or under their records' full names (the record strategies).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvroSchemas {
    pub key: Option<String>,
    pub value: String,
    /// The key record's full name, `<prefix>.<schema>.<table>.Key`; `None` for a keyless table.
    pub key_name: Option<String>,
    /// The value record's full name, `<prefix>.<schema>.<table>.Envelope`.
    pub value_name: String,
}

fn writer_error(e: impl std::fmt::Display) -> CodecError {
    CodecError::Writer {
        encoding: Encoding::Avro,
        detail: e.to_string(),
    }
}

/// The log's key and value schemas, as Confluent's converter derives them from Debezium's
/// Connect schemas; with `table_in_key` (a shared topic) the key's ends with
/// [`TABLE_KEY_FIELD`](crate::TABLE_KEY_FIELD). A column, or a segment of the topic, that isn't
/// an Avro name (`[A-Za-z_][A-Za-z0-9_]*`) is refused, naming it.
pub fn debezium_avro_schemas(
    log: &TableChangeLog,
    source: &DebeziumSource,
    table_in_key: bool,
) -> Result<AvroSchemas, CodecError> {
    let env = envelope(log, source)?;
    schemas(&env, table_in_key)
}

fn schemas(env: &Envelope<'_>, table_in_key: bool) -> Result<AvroSchemas, CodecError> {
    let key_schema = env.key_schema(table_in_key)?;
    let key = key_schema.as_ref().map(schema_text).transpose()?;
    let key_name = key_schema.and_then(|s| s.name);
    let value_schema = env.value_schema()?;
    let value = schema_text(&value_schema)?;
    let value_name = value_schema
        .name
        .ok_or_else(|| CodecError::Shape("the value schema has no name".into()))?;
    Ok(AvroSchemas {
        key,
        value,
        key_name,
        value_name,
    })
}

/// The log's events as Debezium's Avro messages, in source order, framed with the given schema
/// ids: one per event, and a tombstone after each delete when `opts.tombstones` (a keyless
/// table's deletes have none). An update that changes the key is a delete under the old key (and
/// its tombstone), then a create under the new, as in [`debezium_json`](crate::debezium_json);
/// Debezium's headers aren't written. A keyless table's messages and a truncate's have no key.
pub fn debezium_avro(
    log: &TableChangeLog,
    source: &DebeziumSource,
    opts: &DebeziumAvro,
) -> Result<Vec<KafkaMessage>, CodecError> {
    let env = envelope(log, source)?;
    let texts = schemas(&env, opts.table_in_key)?;
    if env.events.is_empty() {
        return Ok(Vec::new());
    }
    let value_schema = env.value_schema()?;
    let values = encode(
        &value_schema,
        &texts.value,
        opts.value_schema_id,
        envelope_columns(&env, &value_schema, opts.now_micros)?,
    )?;
    let mut keys = match (env.key_schema(opts.table_in_key)?, &texts.key) {
        (Some(schema), Some(text)) => {
            let Kind::Struct(fields) = &schema.kind else {
                unreachable!("a key schema is a struct")
            };
            // A shared topic's key ends with the table's own topic (`TABLE_KEY_FIELD`).
            let table = opts.table_in_key.then(|| Cell::Text(&env.topic));
            let rows: Vec<Vec<Cell<'_>>> = env
                .events
                .iter()
                .filter_map(|e| e.key.as_deref())
                .map(|k| k.iter().cloned().chain(table.clone()).collect())
                .collect();
            let rows: Vec<&[Cell<'_>]> = rows.iter().map(Vec::as_slice).collect();
            let columns = struct_columns(fields, &rows)?;
            encode(&schema, text, opts.key_schema_id, columns)?
        }
        _ => Vec::new(),
    }
    .into_iter();
    let mut messages = Vec::with_capacity(env.events.len());
    for (e, value) in env.events.iter().zip(values) {
        let key = match e.key {
            Some(_) => Some(
                keys.next()
                    .ok_or_else(|| CodecError::Shape("a key without its datum".into()))?,
            ),
            None => None,
        };
        push_event(&mut messages, e.op, key, value, opts.tombstones);
    }
    Ok(messages)
}

/// How [`upsert_avro`] writes an upsert topic's messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpsertAvro {
    /// The id of the key's subject's schema ([`AvroSchemas::key`]), framed into every key.
    pub key_schema_id: u32,
    /// The id of the value's subject's schema ([`AvroSchemas::value`]), framed into every value.
    pub value_schema_id: u32,
    /// The table shares its topic: each key also carries
    /// [`TABLE_KEY_FIELD`](crate::TABLE_KEY_FIELD), as in [`DebeziumAvro`].
    pub table_in_key: bool,
}

/// An upsert topic's Avro schemas (D-M20f.1, probe K13): the key's, as the `debezium`
/// envelope's, and the value's, the record `Value` in namespace `<topic>`; `key` and `key_name`
/// are always present.
///
/// # Errors
/// As [`upsert_avro`]; a name that isn't an Avro name, as [`debezium_avro_schemas`].
pub fn upsert_avro_schemas(
    cs: &TableChangeSet,
    source: &DebeziumSource,
    table_in_key: bool,
) -> Result<AvroSchemas, CodecError> {
    upsert_schemas(&upserts(cs, source)?, table_in_key).map(|(texts, ..)| texts)
}

fn upsert_schemas(
    u: &Upserts<'_>,
    table_in_key: bool,
) -> Result<(AvroSchemas, ConnectSchema, ConnectSchema), CodecError> {
    let key = u.key_schema(table_in_key)?;
    let value = u.value_schema()?;
    let texts = AvroSchemas {
        key: Some(schema_text(&key)?),
        value: schema_text(&value)?,
        key_name: key.name.clone(),
        value_name: value
            .name
            .clone()
            .ok_or_else(|| CodecError::Shape("the value schema has no name".into()))?,
    };
    Ok((texts, key, value))
}

/// A mirror's change set as an upsert topic's Avro messages, framed with the given schema ids:
/// each delete a tombstone, then each upsert the row alone, in the set's columns.
///
/// # Errors
/// The set has no key; a name that isn't an Avro name; a cell's errors otherwise.
pub fn upsert_avro(
    cs: &TableChangeSet,
    source: &DebeziumSource,
    opts: &UpsertAvro,
) -> Result<Vec<KafkaMessage>, CodecError> {
    let u = upserts(cs, source)?;
    let (texts, key_schema, value_schema) = upsert_schemas(&u, opts.table_in_key)?;
    if u.messages.is_empty() {
        return Ok(Vec::new());
    }
    let (Kind::Struct(key_fields), Kind::Struct(value_fields), Some(key_text)) =
        (&key_schema.kind, &value_schema.kind, texts.key.as_deref())
    else {
        return Err(CodecError::Shape(
            "a key or value schema isn't a struct".into(),
        ));
    };
    let shared = opts.table_in_key.then(|| Cell::Text(&u.topic));
    let keys: Vec<Vec<Cell<'_>>> = u
        .messages
        .iter()
        .map(|m| m.key.iter().cloned().chain(shared.clone()).collect())
        .collect();
    let keys: Vec<&[Cell<'_>]> = keys.iter().map(Vec::as_slice).collect();
    let keys = encode(
        &key_schema,
        key_text,
        opts.key_schema_id,
        struct_columns(key_fields, &keys)?,
    )?;
    let rows: Vec<&[Cell<'_>]> = u.messages.iter().filter_map(|m| m.row.as_deref()).collect();
    let mut values = if rows.is_empty() {
        Vec::new()
    } else {
        encode(
            &value_schema,
            &texts.value,
            opts.value_schema_id,
            struct_columns(value_fields, &rows)?,
        )?
    }
    .into_iter();
    u.messages
        .iter()
        .zip(keys)
        .map(|(m, key)| {
            let value = match m.row {
                Some(_) => Some(
                    values
                        .next()
                        .ok_or_else(|| CodecError::Shape("a row without its datum".into()))?,
                ),
                None => None,
            };
            Ok(KafkaMessage {
                key: Some(key),
                value,
            })
        })
        .collect()
}

/// Each row of `columns` (a record of `schema`) as one framed datum, through `arrow-avro`'s
/// encoder with `text` as its writer schema.
fn encode(
    schema: &ConnectSchema,
    text: &str,
    id: u32,
    columns: Vec<ArrayRef>,
) -> Result<Vec<Vec<u8>>, CodecError> {
    let Kind::Struct(fields) = &schema.kind else {
        unreachable!("a key or value schema is a struct")
    };
    let metadata = [(SCHEMA_METADATA_KEY.to_string(), text.to_string())].into();
    let arrow = Arc::new(Schema::new_with_metadata(arrow_fields(fields)?, metadata));
    let batch = RecordBatch::try_new(arrow.clone(), columns).map_err(writer_error)?;
    let mut encoder = WriterBuilder::new(arrow.as_ref().clone())
        .with_fingerprint_strategy(FingerprintStrategy::Id(id))
        .build_encoder::<AvroSoeFormat>()
        .map_err(writer_error)?;
    encoder.encode(&batch).map_err(writer_error)?;
    Ok(encoder.flush().iter().map(|row| row.to_vec()).collect())
}

/// The envelope's columns, one row per event, in the value schema's field order: the images, the
/// `source` block, a null `transaction`, `op` and the encode times.
fn envelope_columns(
    env: &Envelope<'_>,
    schema: &ConnectSchema,
    now_micros: i64,
) -> Result<Vec<ArrayRef>, CodecError> {
    let Kind::Struct(fields) = &schema.kind else {
        unreachable!("the value schema is a struct")
    };
    let sources: Vec<Vec<(&str, Scalar)>> = env
        .events
        .iter()
        .map(|e| env.source_values(&e.source))
        .collect();
    let source_cells: Vec<Vec<Cell<'_>>> = sources
        .iter()
        .map(|values| {
            values
                .iter()
                .map(|(_, v)| match v {
                    Scalar::Null => Cell::Null,
                    Scalar::Int(i) => Cell::Int(*i),
                    Scalar::Text(t) => Cell::Text(t),
                })
                .collect()
        })
        .collect();
    let n = env.events.len();
    let times = encode_times(now_micros);
    fields
        .iter()
        .map(|(name, f)| {
            let rows: Vec<Option<&[Cell<'_>]>> = match name.as_str() {
                "before" => env.events.iter().map(|e| e.before.as_deref()).collect(),
                "after" => env.events.iter().map(|e| e.after.as_deref()).collect(),
                "source" => source_cells.iter().map(|c| Some(c.as_slice())).collect(),
                "transaction" => vec![None; n],
                "op" => {
                    let ops: Vec<Cell<'_>> =
                        env.events.iter().map(|e| Cell::Text(e.op.code())).collect();
                    return array(f, &ops.iter().collect::<Vec<_>>(), name);
                }
                "ts_ms" | "ts_us" | "ts_ns" => {
                    let (_, at) = times
                        .iter()
                        .find(|(t, _)| t == name)
                        .ok_or_else(|| CodecError::Shape(format!("no encode time for {name}")))?;
                    let ts = Cell::Int(*at);
                    return array(f, &vec![&ts; n], name);
                }
                other => {
                    return Err(CodecError::Shape(format!(
                        "an unknown envelope field {other}"
                    )));
                }
            };
            let Kind::Struct(children) = &f.kind else {
                return Err(CodecError::Shape(format!("{name} isn't a struct")));
            };
            Ok(Arc::new(struct_array(children, &rows, name)?) as ArrayRef)
        })
        .collect()
}

/// The columns of a record whose rows are all present (a key).
fn struct_columns(
    fields: &[(String, ConnectSchema)],
    rows: &[&[Cell<'_>]],
) -> Result<Vec<ArrayRef>, CodecError> {
    let present: Vec<Option<&[Cell<'_>]>> = rows.iter().map(|r| Some(*r)).collect();
    Ok(struct_array(fields, &present, "the key")?.into_parts().1)
}

const NULL: Cell<'static> = Cell::Null;

/// A record's rows as a struct array: `None` is a null record (an absent image, the
/// `transaction`), and its fields are null too.
fn struct_array(
    fields: &[(String, ConnectSchema)],
    rows: &[Option<&[Cell<'_>]>],
    what: &str,
) -> Result<StructArray, CodecError> {
    if let Some(r) = rows.iter().flatten().find(|r| r.len() != fields.len()) {
        return Err(CodecError::Shape(format!(
            "{what}: {} values for {} fields",
            r.len(),
            fields.len()
        )));
    }
    let children = fields
        .iter()
        .enumerate()
        .map(|(j, (name, f))| {
            let cells: Vec<&Cell<'_>> = rows.iter().map(|r| r.map_or(&NULL, |r| &r[j])).collect();
            array(f, &cells, name)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let nulls = rows
        .iter()
        .any(Option::is_none)
        .then(|| NullBuffer::from_iter(rows.iter().map(Option::is_some)));
    StructArray::try_new(arrow_fields(fields)?, children, nulls).map_err(writer_error)
}

/// A column's values as the Arrow array `arrow-avro` writes as the field's Avro type: an `int`
/// from `Int32` (a Connect `int16` too), a `long` from `Int64`, Connect's `Decimal` from a
/// `Decimal128`, the zoned timestamp and the uuid as their text. `column` names it in errors.
fn array(s: &ConnectSchema, cells: &[&Cell<'_>], column: &str) -> Result<ArrayRef, CodecError> {
    let wrong = |c: &Cell<'_>| CodecError::Value {
        column: column.to_string(),
        detail: format!("a {c:?} in a Connect {} field", s.kind.type_name()),
    };
    macro_rules! build {
        ($builder:expr, $value:expr) => {{
            let mut b = $builder;
            for c in cells {
                match c {
                    Cell::Null => b.append_null(),
                    c => b.append_value($value(c).ok_or_else(|| wrong(c))?),
                }
            }
            Arc::new(b.finish()) as ArrayRef
        }};
    }
    Ok(match &s.kind {
        Kind::Boolean => build!(BooleanBuilder::new(), |c: &Cell<'_>| match c {
            Cell::Bool(b) => Some(*b),
            _ => None,
        }),
        Kind::Int16 | Kind::Int32 => build!(Int32Builder::new(), |c: &Cell<'_>| match c {
            Cell::Int(i) => i32::try_from(*i).ok(),
            Cell::Date(d) => Some(*d),
            _ => None,
        }),
        Kind::Int64 => build!(Int64Builder::new(), |c: &Cell<'_>| match c {
            Cell::Int(i) | Cell::Time(i) | Cell::TimestampNtz(i) => Some(*i),
            _ => None,
        }),
        Kind::Float32 => build!(Float32Builder::new(), |c: &Cell<'_>| match c {
            Cell::F32(f) => Some(*f),
            _ => None,
        }),
        Kind::Float64 => build!(Float64Builder::new(), |c: &Cell<'_>| match c {
            Cell::F64(f) => Some(*f),
            _ => None,
        }),
        Kind::String => build!(StringBuilder::new(), |c: &Cell<'_>| match c {
            Cell::Text(t) | Cell::Json(t) => Some(t.to_string()),
            Cell::Uuid(b) => Some(uuid_text(b)),
            Cell::TimestampTz(t) => Some(zoned_text(*t)),
            _ => None,
        }),
        Kind::Bytes => match decimal(s)? {
            Some((precision, scale)) => {
                let b = Decimal128Builder::new()
                    .with_precision_and_scale(precision, scale)
                    .map_err(writer_error)?;
                build!(b, |c: &Cell<'_>| match c {
                    Cell::UInt(u) => Some(i128::from(*u)),
                    Cell::Decimal { value, .. } => Some(*value),
                    _ => None,
                })
            }
            None => build!(BinaryBuilder::new(), |c: &Cell<'_>| match c {
                Cell::Bytes(b) => Some(b.to_vec()),
                _ => None,
            }),
        },
        Kind::Array(item) => {
            let mut offsets = Vec::with_capacity(cells.len() + 1);
            offsets.push(0i32);
            let mut items: Vec<&Cell<'_>> = Vec::new();
            for c in cells {
                match c {
                    Cell::Null => {}
                    Cell::List(list) => items.extend(list),
                    c => return Err(wrong(c)),
                }
                let len = i32::try_from(items.len()).map_err(writer_error)?;
                offsets.push(len);
            }
            let values = array(item, &items, column)?;
            let nulls = cells
                .iter()
                .any(|c| **c == Cell::Null)
                .then(|| NullBuffer::from_iter(cells.iter().map(|c| **c != Cell::Null)));
            let field = Arc::new(Field::new("item", arrow_type(item)?, item.optional));
            let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
            Arc::new(ListArray::try_new(field, offsets, values, nulls).map_err(writer_error)?)
        }
        Kind::Struct(_) => {
            return Err(CodecError::Value {
                column: column.to_string(),
                detail: "a struct value has no Debezium type".into(),
            });
        }
    })
}

const DECIMAL: &str = "org.apache.kafka.connect.data.Decimal";

/// A Connect `Decimal`'s precision and scale, from its parameters; `None` for other types.
fn decimal(s: &ConnectSchema) -> Result<Option<(u8, i8)>, CodecError> {
    if s.name.as_deref() != Some(DECIMAL) {
        return Ok(None);
    }
    let param = |name: &str| {
        s.parameters
            .iter()
            .find(|(k, _)| *k == name)
            .map(|(_, v)| v.as_str())
            .ok_or_else(|| CodecError::Shape(format!("a Decimal without its {name}")))
    };
    let precision = param("connect.decimal.precision")?
        .parse()
        .map_err(writer_error)?;
    let scale = param("scale")?.parse().map_err(writer_error)?;
    Ok(Some((precision, scale)))
}

fn arrow_fields(fields: &[(String, ConnectSchema)]) -> Result<Fields, CodecError> {
    fields
        .iter()
        .map(|(name, f)| Ok(Field::new(name, arrow_type(f)?, f.optional)))
        .collect()
}

/// The Arrow type [`array`] builds for a Connect type.
fn arrow_type(s: &ConnectSchema) -> Result<DataType, CodecError> {
    Ok(match &s.kind {
        Kind::Boolean => DataType::Boolean,
        Kind::Int16 | Kind::Int32 => DataType::Int32,
        Kind::Int64 => DataType::Int64,
        Kind::Float32 => DataType::Float32,
        Kind::Float64 => DataType::Float64,
        Kind::String => DataType::Utf8,
        Kind::Bytes => match decimal(s)? {
            Some((precision, scale)) => DataType::Decimal128(precision, scale),
            None => DataType::Binary,
        },
        Kind::Array(item) => DataType::List(Arc::new(Field::new(
            "item",
            arrow_type(item)?,
            item.optional,
        ))),
        Kind::Struct(fields) => DataType::Struct(arrow_fields(fields)?),
    })
}

// ---------------------------------------------------------------------------------------------
// The schemas' text

/// A Connect struct schema as the Avro schema Confluent's `AvroConverter` derives from it, in its
/// key order.
fn schema_text(schema: &ConnectSchema) -> Result<String, CodecError> {
    let mut out = Vec::new();
    avro_type(&mut out, schema, None, &mut BTreeSet::new())?;
    Ok(String::from_utf8(out).expect("JSON is UTF-8"))
}

fn not_a_name(what: &str, name: &str) -> CodecError {
    CodecError::Writer {
        encoding: Encoding::Avro,
        detail: format!("{what} {name:?} isn't an Avro name ([A-Za-z_][A-Za-z0-9_]*)"),
    }
}

/// A record's full name split at its last dot: its namespace and its name.
fn split_name(full: &str) -> (Option<&str>, &str) {
    match full.rsplit_once('.') {
        Some((ns, name)) => (Some(ns), name),
        None => (None, full),
    }
}

/// The Avro type of `s`, inside the namespace `ns`. A record is written once, in full, and named
/// after that (its short name within its own namespace), as Avro's `Schema.toString` does; its
/// `namespace` only where it isn't the enclosing one.
fn avro_type(
    out: &mut Vec<u8>,
    s: &ConnectSchema,
    ns: Option<&str>,
    defined: &mut BTreeSet<String>,
) -> Result<(), CodecError> {
    match &s.kind {
        Kind::Struct(fields) => {
            let full = s
                .name
                .as_deref()
                .ok_or_else(|| CodecError::Shape("a Connect struct without a name".into()))?;
            let (own_ns, name) = split_name(full);
            if !defined.insert(full.to_string()) {
                string(out, if own_ns == ns { name } else { full });
                return Ok(());
            }
            if let Some(bad) = full.split('.').find(|segment| !avro_name(segment)) {
                return Err(not_a_name(&format!("the schema name {full:?}'s part"), bad));
            }
            let mut o = Obj::new(out);
            string(o.key("type"), "record");
            string(o.key("name"), name);
            if own_ns != ns {
                string(o.key("namespace"), own_ns.unwrap_or(""));
            }
            let list = o.key("fields");
            list.push(b'[');
            for (i, (field, f)) in fields.iter().enumerate() {
                if !avro_name(field) {
                    return Err(not_a_name("column", field));
                }
                if i > 0 {
                    list.push(b',');
                }
                avro_field(list, field, f, own_ns, defined)?;
            }
            list.push(b']');
            connect_properties(&mut o, s);
            o.end();
        }
        Kind::Array(item) => {
            let mut o = Obj::new(out);
            string(o.key("type"), "array");
            optional_type(o.key("items"), item, ns, defined)?;
            connect_properties(&mut o, s);
            o.end();
        }
        kind => {
            let primitive = match kind {
                Kind::Boolean => "boolean",
                Kind::Int16 | Kind::Int32 => "int",
                Kind::Int64 => "long",
                Kind::Float32 => "float",
                Kind::Float64 => "double",
                Kind::String => "string",
                _ => "bytes",
            };
            let connect_type = (*kind == Kind::Int16).then_some("int16");
            let decimal = decimal(s)?;
            let plain = connect_type.is_none()
                && s.name.is_none()
                && s.version.is_none()
                && s.parameters.is_empty()
                && s.default.is_none();
            if plain {
                string(out, primitive);
                return Ok(());
            }
            let mut o = Obj::new(out);
            string(o.key("type"), primitive);
            if let Some(t) = connect_type {
                string(o.key("connect.type"), t);
            }
            if let Some((precision, scale)) = decimal {
                write!(o.key("scale"), "{scale}").expect("a Vec takes writes");
                write!(o.key("precision"), "{precision}").expect("a Vec takes writes");
            }
            connect_properties(&mut o, s);
            if decimal.is_some() {
                string(o.key("logicalType"), "decimal");
            }
            o.end();
        }
    }
    Ok(())
}

/// The Connect schema's facts the Avro type doesn't carry: `connect.version`,
/// `connect.parameters`, `connect.default` and `connect.name`, in the converter's order.
fn connect_properties(o: &mut Obj<'_>, s: &ConnectSchema) {
    if let Some(version) = s.version {
        write!(o.key("connect.version"), "{version}").expect("a Vec takes writes");
    }
    if !s.parameters.is_empty() {
        let mut p = Obj::new(o.key("connect.parameters"));
        for (k, v) in &s.parameters {
            string(p.key(k), v);
        }
        p.end();
    }
    if let Some(default) = s.default {
        string(o.key("connect.default"), default);
    }
    if let Some(name) = &s.name {
        string(o.key("connect.name"), name);
    }
}

/// An optional type is a union with `null`: `null` first, but last when the Connect schema has a
/// default (Avro's default is of a union's first branch). A required one is the type alone.
fn optional_type(
    out: &mut Vec<u8>,
    s: &ConnectSchema,
    ns: Option<&str>,
    defined: &mut BTreeSet<String>,
) -> Result<(), CodecError> {
    if !s.optional {
        return avro_type(out, s, ns, defined);
    }
    out.push(b'[');
    if s.default.is_some() {
        avro_type(out, s, ns, defined)?;
        out.extend_from_slice(b",\"null\"]");
    } else {
        out.extend_from_slice(b"\"null\",");
        avro_type(out, s, ns, defined)?;
        out.push(b']');
    }
    Ok(())
}

/// A record's field: its name, its type, and an optional field's default (the Connect
/// default, or null).
fn avro_field(
    out: &mut Vec<u8>,
    name: &str,
    s: &ConnectSchema,
    ns: Option<&str>,
    defined: &mut BTreeSet<String>,
) -> Result<(), CodecError> {
    let mut o = Obj::new(out);
    string(o.key("name"), name);
    optional_type(o.key("type"), s, ns, defined)?;
    if s.optional {
        match s.default {
            Some(default) => string(o.key("default"), default),
            None => o.key("default").extend_from_slice(b"null"),
        }
    }
    o.end();
    Ok(())
}

#[cfg(test)]
mod tests {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_avro::reader::ReaderBuilder;
    use arrow_avro::schema::{AvroSchema, Fingerprint, FingerprintAlgorithm, SchemaStore};
    use data_avalanche_core::{ColumnSchema, ColumnValueType as V, Op as O, TableRef, TableSchema};

    use super::*;
    use crate::TABLE_KEY_FIELD;
    use crate::debezium_json::tests::{
        event, full, kafka, kafka_job_truncate, kafka_log, kafka_truncate, log, pg, table,
    };

    fn opts(tombstones: bool) -> DebeziumAvro {
        DebeziumAvro {
            tombstones,
            now_micros: 1_000_000_001,
            key_schema_id: 7,
            value_schema_id: 0x0102_0304,
            table_in_key: false,
        }
    }

    /// The values of `messages` (tombstones skipped), decoded with `schema`.
    fn values(schema: &str, messages: &[KafkaMessage]) -> RecordBatch {
        let mut store = SchemaStore::new_with_type(FingerprintAlgorithm::Id);
        store
            .set(Fingerprint::Id(0x0102_0304), AvroSchema::new(schema.into()))
            .unwrap();
        let mut d = ReaderBuilder::new()
            .with_writer_schema_store(store)
            .build_decoder()
            .unwrap();
        for v in messages.iter().filter_map(|m| m.value.as_deref()) {
            assert_eq!(v[..5], [0, 1, 2, 3, 4], "magic byte, the value's schema id");
            assert_eq!(d.decode(v).unwrap(), v.len(), "one datum per message");
        }
        d.flush().unwrap().unwrap()
    }

    fn texts(b: &RecordBatch, column: &str) -> Vec<Option<String>> {
        let a = b.column_by_name(column).unwrap().as_string::<i32>();
        (0..a.len())
            .map(|i| a.is_valid(i).then(|| a.value(i).to_string()))
            .collect()
    }

    #[test]
    fn a_keyless_table_has_no_key_schema() {
        let l = log(
            table(&[]),
            vec![
                event(O::Insert, None, Some(full(1))),
                event(O::Update, Some(full(1)), Some(full(2))),
                event(O::Delete, Some(full(2)), None),
            ],
            false,
        );
        let schemas = debezium_avro_schemas(&l, &pg(), false).unwrap();
        assert_eq!(schemas.key, None);
        let m = debezium_avro(&l, &pg(), &opts(true)).unwrap();
        assert_eq!(m.len(), 3, "no tombstone without a key");
        assert!(m.iter().all(|m| m.key.is_none()), "{m:?}");
        let v = values(&schemas.value, &m);
        assert_eq!(
            texts(&v, "op"),
            [Some("c".into()), Some("u".into()), Some("d".into())]
        );
    }

    #[test]
    fn a_keyed_table_frames_its_keys_and_tombstones() {
        let l = log(
            table(&["id"]),
            vec![
                event(O::Insert, None, Some(full(1))),
                event(O::Delete, Some(full(1)), None),
            ],
            false,
        );
        let m = debezium_avro(&l, &pg(), &opts(true)).unwrap();
        assert_eq!(m.len(), 3);
        assert_eq!(m[2].value, None, "a tombstone after the delete");
        assert_eq!(m[2].key, m[1].key, "with the delete's key");
        // 0x00, id 7, then the key record: `id` 1, zigzag.
        assert_eq!(m[0].key.as_deref(), Some(&[0, 0, 0, 0, 7, 2][..]));
        let off = debezium_avro(&l, &pg(), &opts(false)).unwrap();
        assert_eq!(off.len(), 2);
        assert_eq!(off[..], m[..2]);
    }

    #[test]
    fn a_snapshot_row_and_a_truncate() {
        let l = log(
            table(&["id"]),
            vec![
                event(O::Snapshot, None, Some(full(1))),
                event(O::Insert, None, Some(full(2))),
            ],
            true,
        );
        let schemas = debezium_avro_schemas(&l, &pg(), false).unwrap();
        let m = debezium_avro(&l, &pg(), &opts(true)).unwrap();
        assert_eq!(m.len(), 3);
        assert!(m[0].key.is_some() && m[1].key.is_some());
        assert_eq!(m[2].key, None, "a truncate has no key");
        let v = values(&schemas.value, &m);
        assert_eq!(
            texts(&v, "op"),
            [Some("r".into()), Some("c".into()), Some("t".into())]
        );
        let source = v.column_by_name("source").unwrap().as_struct();
        let snapshot = source
            .column_by_name("snapshot")
            .unwrap()
            .as_string::<i32>();
        let snapshot: Vec<&str> = (0..3).map(|i| snapshot.value(i)).collect();
        assert_eq!(snapshot, ["incremental", "false", "false"]);
        for image in ["before", "after"] {
            assert!(v.column_by_name(image).unwrap().is_null(2), "{image}");
        }
        let ts = v.column_by_name("ts_us").unwrap();
        let ts = ts.as_primitive::<arrow_array::types::Int64Type>();
        assert_eq!(ts.value(0), 1_000_000_001, "the encode time");
    }

    #[test]
    fn a_shared_topic_s_key_names_its_table() {
        let l = log(
            table(&["id"]),
            vec![event(O::Insert, None, Some(full(1)))],
            false,
        );
        let schemas = debezium_avro_schemas(&l, &pg(), true).unwrap();
        assert_eq!(schemas.key_name.as_deref(), Some("srv.public.t.Key"));
        assert_eq!(schemas.value_name, "srv.public.t.Envelope");
        let key: serde_json::Value = serde_json::from_str(schemas.key.as_deref().unwrap()).unwrap();
        let names: Vec<&str> = key["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["id", TABLE_KEY_FIELD]);
        assert_eq!(key["fields"][1]["type"], "string", "a required string");
        let m = debezium_avro(
            &l,
            &pg(),
            &DebeziumAvro {
                table_in_key: true,
                ..opts(true)
            },
        )
        .unwrap();
        // 0x00, id 7, `id` 1 (zigzag 2), then the table's topic as an Avro string: its length
        // (zigzag) and its bytes.
        let topic = b"srv.public.t";
        let mut want = vec![0, 0, 0, 0, 7, 2, (topic.len() * 2) as u8];
        want.extend_from_slice(topic);
        assert_eq!(m[0].key.as_deref(), Some(&want[..]));
        let unshared = debezium_avro_schemas(&l, &pg(), false).unwrap();
        assert!(!unshared.key.unwrap().contains(TABLE_KEY_FIELD));
    }

    #[test]
    fn a_column_that_isnt_an_avro_name_is_refused() {
        let schema = TableSchema::new(
            TableRef::new("public", "t"),
            vec![
                ColumnSchema::new("id", V::Int32, "integer").not_null(),
                ColumnSchema::new("a-b", V::Int64, "bigint"),
            ],
            vec!["id".into()],
        )
        .unwrap();
        let l = log(schema, vec![], false);
        match debezium_avro_schemas(&l, &pg(), false) {
            Err(CodecError::Writer { encoding, detail }) => {
                assert_eq!(encoding, Encoding::Avro);
                assert!(detail.contains("\"a-b\""), "{detail}");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_kafka_source_s_block_names_its_message() {
        let schemas = debezium_avro_schemas(&kafka_log(), &kafka(), false).unwrap();
        let value: serde_json::Value = serde_json::from_str(&schemas.value).unwrap();
        let source = value["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["name"] == "source")
            .unwrap();
        assert_eq!(source["type"]["name"], "Source");
        assert_eq!(
            source["type"]["namespace"],
            "io.data_avalanche.connector.kafka"
        );
        let m = debezium_avro(&kafka_log(), &kafka(), &opts(true)).unwrap();
        let v = values(&schemas.value, &m);
        let source = v.column_by_name("source").unwrap().as_struct();
        let text = |name: &str| source.column_by_name(name).unwrap().as_string::<i32>();
        assert_eq!(text("connector").value(0), "kafka");
        assert_eq!(text("db").value(0), "shop");
        assert_eq!(text("topic").value(0), "shop.public.t");
        let partition = source.column_by_name("partition").unwrap();
        let partition = partition.as_primitive::<arrow_array::types::Int32Type>();
        assert_eq!(partition.value(0), 2);
        let offset = source.column_by_name("offset").unwrap();
        let offset = offset.as_primitive::<arrow_array::types::Int64Type>();
        assert_eq!(offset.value(0), 41);
    }

    #[test]
    fn a_job_s_truncate_names_no_message() {
        for (log, place) in [
            (kafka_job_truncate(), None),
            (kafka_truncate(), Some((2, 41))),
        ] {
            let schemas = debezium_avro_schemas(&log, &kafka(), false).unwrap();
            let m = debezium_avro(&log, &kafka(), &opts(true)).unwrap();
            let v = values(&schemas.value, &m);
            let source = v.column_by_name("source").unwrap().as_struct();
            let partition = source.column_by_name("partition").unwrap();
            let partition = partition.as_primitive::<arrow_array::types::Int32Type>();
            let offset = source.column_by_name("offset").unwrap();
            let offset = offset.as_primitive::<arrow_array::types::Int64Type>();
            let read = partition.iter().zip(offset).collect::<Vec<_>>();
            assert_eq!(read, [(place.map(|p| p.0), place.map(|p| p.1))]);
        }
    }
}
