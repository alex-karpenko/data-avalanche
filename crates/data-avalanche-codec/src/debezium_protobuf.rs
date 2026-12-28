//! The `debezium` envelope in Protobuf (D-M20e.1–4): each event as Debezium 3.8 writes it through
//! Confluent's `ProtobufConverter` with `optional.for.nullables=true` (probe K12), in Confluent's
//! wire format: `0x00`, the 4-byte big-endian schema id, the message indexes (`[0]`, one `0x00`
//! byte: `Key` and `Envelope` are their files' first messages), the message.
//!
//! The `.proto` files are the ones the converter derives from Debezium's Connect schemas
//! ([`debezium_protobuf_schemas`]), in its text: the package the topic, the top message `Key` or
//! `Envelope`, a struct a nested message named after the Connect struct (`Value`, `Source`,
//! `block`), its fields numbered from 1 in order; a nullable field `optional`, an array
//! `repeated`, a Connect `int16` an `int32` and a `Decimal` a `confluent.type.Decimal`, each with
//! its `confluent.field_meta`. The messages are written by this module (D-M20e.3): an `optional`
//! field whenever it holds a value, another only when it isn't its type's default, repeated
//! scalars packed. A repeated field can't hold a null: an array with a null element is refused
//! (D-M20e.2), as the converter fails on it.

use data_avalanche_core::{TableChangeLog, TableChangeSet};

use crate::CodecError;
use crate::avro::avro_name;
use crate::cell::Cell;
use crate::debezium::{
    ConnectSchema, DebeziumSource, Envelope, Event, KafkaMessage, Kind, Scalar, encode_times,
    envelope, push_event, twos_complement, uuid_text, zoned_text,
};
use crate::debezium_upsert::{Upserts, upserts};

/// How [`debezium_protobuf`] writes the messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DebeziumProtobuf {
    /// A tombstone (the key, a null value) after each delete of a keyed table (D-M20b.7).
    pub tombstones: bool,
    /// The encode time, microseconds since the Unix epoch: the envelope's `ts_ms`, `ts_us` and
    /// `ts_ns` (D-M20b.8).
    pub now_micros: i64,
    /// The id of the key's subject's schema ([`ProtobufSchemas::key`]), framed into every key.
    pub key_schema_id: u32,
    /// The id of the value's subject's schema ([`ProtobufSchemas::value`]), framed into every
    /// value.
    pub value_schema_id: u32,
    /// Tables share the topic: each key also carries
    /// [`TABLE_KEY_FIELD`](crate::TABLE_KEY_FIELD), valued with the table's own topic, as in
    /// [`DebeziumAvro`](crate::DebeziumAvro).
    pub table_in_key: bool,
}

/// A log's Protobuf schemas, as `.proto` text: the key's (message `Key` in package `<topic>`;
/// `None` for a keyless table) and the value's (`Envelope`), with their full names
/// (`<topic>.Key`, `<topic>.Envelope`), the subjects' names under the record strategies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtobufSchemas {
    /// The key's `.proto` text; `None` for a keyless table.
    pub key: Option<String>,
    /// The value's `.proto` text.
    pub value: String,
    /// The key message's full name, `<topic>.Key`; `None` for a keyless table.
    pub key_name: Option<String>,
    /// The value message's full name, `<topic>.Envelope`.
    pub value_name: String,
}

/// The `.proto` files of `log`'s key and value, as Confluent's `ProtobufConverter` derives them
/// from Debezium's Connect schemas (probe K12). With `table_in_key` (a shared topic) the key ends
/// with [`TABLE_KEY_FIELD`](crate::TABLE_KEY_FIELD).
///
/// # Errors
/// [`CodecError::Protobuf`] when a name (the prefix's parts, the schema, the table, a column)
/// isn't a Protobuf identifier (`[A-Za-z_][A-Za-z0-9_]*`); the envelope's errors otherwise.
pub fn debezium_protobuf_schemas(
    log: &TableChangeLog,
    source: &DebeziumSource,
    table_in_key: bool,
) -> Result<ProtobufSchemas, CodecError> {
    schemas(&envelope(log, source)?, table_in_key).map(|(texts, ..)| texts)
}

/// The schemas' texts, with the connect schemas they come from (key, if any, then value).
fn schemas(
    env: &Envelope<'_>,
    table_in_key: bool,
) -> Result<(ProtobufSchemas, Option<ConnectSchema>, ConnectSchema), CodecError> {
    let key_schema = env.key_schema(table_in_key)?;
    let key = key_schema.as_ref().map(proto_file).transpose()?;
    let key_name = key_schema.as_ref().and_then(|s| s.name.clone());
    let value_schema = env.value_schema()?;
    let value = proto_file(&value_schema)?;
    let value_name = value_schema
        .name
        .clone()
        .ok_or_else(|| CodecError::Shape("the value schema has no name".into()))?;
    let texts = ProtobufSchemas {
        key,
        value,
        key_name,
        value_name,
    };
    Ok((texts, key_schema, value_schema))
}

/// The log's events as Debezium's Protobuf messages, in source order, framed with the given
/// schema ids: one per event, and a tombstone after each delete when `opts.tombstones` (a keyless
/// table's deletes have none). An update that changes the key is a delete under the old key (and
/// its tombstone), then a create under the new, as in [`debezium_json`](crate::debezium_json). A
/// keyless table's messages and a truncate's have no key.
///
/// # Errors
/// [`CodecError::Protobuf`] for a name that isn't a Protobuf identifier, and
/// [`CodecError::Value`] for an array with a null element (D-M20e.2).
pub fn debezium_protobuf(
    log: &TableChangeLog,
    source: &DebeziumSource,
    opts: &DebeziumProtobuf,
) -> Result<Vec<KafkaMessage>, CodecError> {
    let env = envelope(log, source)?;
    // The names are checked even when nothing is written.
    let (_, key_schema, value_schema) = schemas(&env, opts.table_in_key)?;
    if env.events.is_empty() {
        return Ok(Vec::new());
    }
    let Kind::Struct(value_fields) = &value_schema.kind else {
        return Err(CodecError::Shape("the value schema isn't a struct".into()));
    };
    let times = encode_times(opts.now_micros);
    // A shared topic's key ends with the table's own topic (`TABLE_KEY_FIELD`).
    let table = opts.table_in_key.then(|| Cell::Text(&env.topic));
    let mut messages = Vec::with_capacity(env.events.len());
    for e in &env.events {
        let key = match (&key_schema, e.key.as_deref()) {
            (Some(schema), Some(k)) => {
                let Kind::Struct(fields) = &schema.kind else {
                    return Err(CodecError::Shape("the key schema isn't a struct".into()));
                };
                let cells: Vec<Cell<'_>> = k.iter().cloned().chain(table.clone()).collect();
                let mut body = Vec::new();
                message(&mut body, fields, &cells, "the key")?;
                Some(framed(opts.key_schema_id, &body))
            }
            _ => None,
        };
        let mut body = Vec::new();
        envelope_message(&mut body, &env, value_fields, e, &times)?;
        push_event(
            &mut messages,
            e.op,
            key,
            framed(opts.value_schema_id, &body),
            opts.tombstones,
        );
    }
    Ok(messages)
}

/// How [`upsert_protobuf`] writes an upsert topic's messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpsertProtobuf {
    /// The id of the key's subject's schema ([`ProtobufSchemas::key`]), framed into every key.
    pub key_schema_id: u32,
    /// The id of the value's subject's schema ([`ProtobufSchemas::value`]), framed into every
    /// value.
    pub value_schema_id: u32,
    /// The table shares its topic: each key also carries
    /// [`TABLE_KEY_FIELD`](crate::TABLE_KEY_FIELD), as in [`DebeziumProtobuf`].
    pub table_in_key: bool,
}

/// An upsert topic's `.proto` files (D-M20f.1, probe K13): the key's, as the `debezium`
/// envelope's, and the value's, message `Value` in package `<topic>`; `key` and `key_name` are
/// always present.
///
/// # Errors
/// As [`upsert_protobuf`].
pub fn upsert_protobuf_schemas(
    cs: &TableChangeSet,
    source: &DebeziumSource,
    table_in_key: bool,
) -> Result<ProtobufSchemas, CodecError> {
    upsert_schemas(&upserts(cs, source)?, table_in_key).map(|(texts, ..)| texts)
}

fn upsert_schemas(
    u: &Upserts<'_>,
    table_in_key: bool,
) -> Result<(ProtobufSchemas, ConnectSchema, ConnectSchema), CodecError> {
    let key = u.key_schema(table_in_key)?;
    let value = u.value_schema()?;
    let texts = ProtobufSchemas {
        key: Some(proto_file(&key)?),
        value: proto_file(&value)?,
        key_name: key.name.clone(),
        value_name: value
            .name
            .clone()
            .ok_or_else(|| CodecError::Shape("the value schema has no name".into()))?,
    };
    Ok((texts, key, value))
}

/// A mirror's change set as an upsert topic's Protobuf messages, framed with the given schema
/// ids: each delete a tombstone, then each upsert the row alone, in the set's columns.
///
/// # Errors
/// The set has no key; a name that isn't a Protobuf identifier, and
/// an array with a null element (D-M20e.2); a cell's errors otherwise.
pub fn upsert_protobuf(
    cs: &TableChangeSet,
    source: &DebeziumSource,
    opts: &UpsertProtobuf,
) -> Result<Vec<KafkaMessage>, CodecError> {
    let u = upserts(cs, source)?;
    let (_, key_schema, value_schema) = upsert_schemas(&u, opts.table_in_key)?;
    let (Kind::Struct(key_fields), Kind::Struct(value_fields)) =
        (&key_schema.kind, &value_schema.kind)
    else {
        return Err(CodecError::Shape(
            "a key or value schema isn't a struct".into(),
        ));
    };
    let shared = opts.table_in_key.then(|| Cell::Text(&u.topic));
    u.messages
        .iter()
        .map(|m| {
            let cells: Vec<Cell<'_>> = m.key.iter().cloned().chain(shared.clone()).collect();
            let mut body = Vec::new();
            message(&mut body, key_fields, &cells, "the key")?;
            let key = framed(opts.key_schema_id, &body);
            let value = m
                .row
                .as_deref()
                .map(|row| {
                    let mut body = Vec::new();
                    message(&mut body, value_fields, row, "the value")
                        .map(|()| framed(opts.value_schema_id, &body))
                })
                .transpose()?;
            Ok(KafkaMessage {
                key: Some(key),
                value,
            })
        })
        .collect()
}

/// Confluent's framing: `0x00`, the id big-endian, the message indexes `[0]` as one `0x00`.
fn framed(id: u32, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(body.len() + 6);
    out.push(0);
    out.extend_from_slice(&id.to_be_bytes());
    out.push(0);
    out.extend_from_slice(body);
    out
}

// ---------------------------------------------------------------------------------------------
// The messages

/// The envelope of one event, its fields in the value schema's order: the images, the `source`
/// block, no `transaction`, `op` and the encode times.
fn envelope_message(
    out: &mut Vec<u8>,
    env: &Envelope<'_>,
    fields: &[(String, ConnectSchema)],
    e: &Event<'_>,
    times: &[(&'static str, i64); 3],
) -> Result<(), CodecError> {
    for (i, (name, s)) in fields.iter().enumerate() {
        let number = field_number(i);
        let image = |cells: Option<&[Cell<'_>]>| -> Result<Option<Vec<u8>>, CodecError> {
            let Kind::Struct(children) = &s.kind else {
                return Err(CodecError::Shape(format!("{name} isn't a struct")));
            };
            cells
                .map(|c| {
                    let mut body = Vec::new();
                    message(&mut body, children, c, name).map(|()| body)
                })
                .transpose()
        };
        match name.as_str() {
            "before" => {
                if let Some(b) = image(e.before.as_deref())? {
                    len_field(out, number, &b);
                }
            }
            "after" => {
                if let Some(b) = image(e.after.as_deref())? {
                    len_field(out, number, &b);
                }
            }
            "source" => {
                let values = env.source_values(&e.source);
                let cells: Vec<Cell<'_>> = values
                    .iter()
                    .map(|(_, v)| match v {
                        Scalar::Null => Cell::Null,
                        Scalar::Int(i) => Cell::Int(*i),
                        Scalar::Text(t) => Cell::Text(t),
                    })
                    .collect();
                if let Some(b) = image(Some(&cells))? {
                    len_field(out, number, &b);
                }
            }
            "transaction" => {}
            "op" => field(out, number, s, &Cell::Text(e.op.code()), name)?,
            "ts_ms" | "ts_us" | "ts_ns" => {
                let (_, at) = times
                    .iter()
                    .find(|(t, _)| t == name)
                    .ok_or_else(|| CodecError::Shape(format!("no encode time for {name}")))?;
                field(out, number, s, &Cell::Int(*at), name)?;
            }
            other => {
                return Err(CodecError::Shape(format!(
                    "an unknown envelope field {other}"
                )));
            }
        }
    }
    Ok(())
}

/// A message of `fields`, its values `cells` in the fields' order.
fn message(
    out: &mut Vec<u8>,
    fields: &[(String, ConnectSchema)],
    cells: &[Cell<'_>],
    what: &str,
) -> Result<(), CodecError> {
    if cells.len() != fields.len() {
        return Err(CodecError::Shape(format!(
            "{what}: {} values for {} fields",
            cells.len(),
            fields.len()
        )));
    }
    for (i, ((name, s), c)) in fields.iter().zip(cells).enumerate() {
        field(out, field_number(i), s, c, name)?;
    }
    Ok(())
}

/// A field's number: its place in the message, from 1.
fn field_number(index: usize) -> u32 {
    u32::try_from(index + 1).expect("fewer than 2^32 fields")
}

/// One value of a scalar field, by its Connect type.
enum Wire<'a> {
    Varint(u64),
    Fixed32(u32),
    Fixed64(u64),
    Len(std::borrow::Cow<'a, [u8]>),
    /// A `confluent.type.Decimal`: the unscaled value and the scale. Its precision is the
    /// value's own digit count, as Confluent's `DecimalUtils.fromBigDecimal` writes it (probe
    /// K12: `-98765.432` in a `numeric(12,3)` carries precision 8), not the column's.
    Decimal(i128, i32),
}

impl Wire<'_> {
    /// The type's default, which a field without `optional` doesn't write (proto3's implicit
    /// presence). `-0.0` isn't one: its bits aren't zero.
    fn is_default(&self) -> bool {
        match self {
            Self::Varint(v) | Self::Fixed64(v) => *v == 0,
            Self::Fixed32(v) => *v == 0,
            Self::Len(b) => b.is_empty(),
            Self::Decimal(..) => false,
        }
    }

    fn packable(&self) -> bool {
        matches!(self, Self::Varint(_) | Self::Fixed32(_) | Self::Fixed64(_))
    }

    /// The value without its tag: what a packed field concatenates.
    fn put(&self, out: &mut Vec<u8>) {
        match self {
            Self::Varint(v) => varint(out, *v),
            Self::Fixed32(v) => out.extend_from_slice(&v.to_le_bytes()),
            Self::Fixed64(v) => out.extend_from_slice(&v.to_le_bytes()),
            Self::Len(b) => {
                varint(out, b.len() as u64);
                out.extend_from_slice(b);
            }
            Self::Decimal(value, scale) => {
                let mut d = Vec::new();
                len_field(&mut d, 1, &twos_complement(*value));
                tag(&mut d, 2, VARINT);
                varint(&mut d, u64::from(digits(*value)));
                if *scale != 0 {
                    tag(&mut d, 3, VARINT);
                    varint(&mut d, i64::from(*scale) as u64);
                }
                varint(out, d.len() as u64);
                out.extend_from_slice(&d);
            }
        }
    }

    fn wire_type(&self) -> u32 {
        match self {
            Self::Varint(_) => VARINT,
            Self::Fixed64(_) => I64,
            Self::Len(_) | Self::Decimal(..) => LEN,
            Self::Fixed32(_) => I32,
        }
    }
}

const VARINT: u32 = 0;
const I64: u32 = 1;
const LEN: u32 = 2;
const I32: u32 = 5;

fn varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8 & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn tag(out: &mut Vec<u8>, number: u32, wire_type: u32) {
    varint(out, u64::from(number << 3 | wire_type));
}

fn len_field(out: &mut Vec<u8>, number: u32, body: &[u8]) {
    tag(out, number, LEN);
    varint(out, body.len() as u64);
    out.extend_from_slice(body);
}

/// Field `number` of type `s` holding `c`: nothing for a null (an absent `optional`, an empty
/// `repeated`), nor for a non-`optional` field's default.
fn field(
    out: &mut Vec<u8>,
    number: u32,
    s: &ConnectSchema,
    c: &Cell<'_>,
    column: &str,
) -> Result<(), CodecError> {
    if *c == Cell::Null {
        return Ok(());
    }
    if let Kind::Array(item) = &s.kind {
        let Cell::List(items) = c else {
            return Err(wrong(s, c, column));
        };
        if items.contains(&Cell::Null) {
            return Err(CodecError::Value {
                column: column.to_string(),
                detail: "an array with a null element: a Protobuf repeated field can't hold a \
                         null (Debezium's ProtobufConverter fails on it too)"
                    .into(),
            });
        }
        let values = items
            .iter()
            .map(|i| scalar(item, i, column))
            .collect::<Result<Vec<_>, _>>()?;
        match values.first() {
            None => {}
            Some(first) if first.packable() => {
                let mut packed = Vec::new();
                for v in &values {
                    v.put(&mut packed);
                }
                len_field(out, number, &packed);
            }
            Some(_) => {
                for v in &values {
                    tag(out, number, v.wire_type());
                    v.put(out);
                }
            }
        }
        return Ok(());
    }
    let v = scalar(s, c, column)?;
    if !s.optional && v.is_default() {
        return Ok(());
    }
    tag(out, number, v.wire_type());
    v.put(out);
    Ok(())
}

fn wrong(s: &ConnectSchema, c: &Cell<'_>, column: &str) -> CodecError {
    CodecError::Value {
        column: column.to_string(),
        detail: format!("a {c:?} in a Connect {} field", s.kind.type_name()),
    }
}

/// A non-null scalar `c` as its Connect type `s` is written: an `int32` from a Connect `int16`
/// or `int32` (a date's days too), an `int64` (a time's or a wall clock's microseconds too), a
/// `Decimal` from a decimal or a `uint64`, the zoned timestamp and the uuid as their text.
fn scalar<'a>(s: &ConnectSchema, c: &'a Cell<'_>, column: &str) -> Result<Wire<'a>, CodecError> {
    let bad = || wrong(s, c, column);
    Ok(match (&s.kind, c) {
        (Kind::Boolean, Cell::Bool(b)) => Wire::Varint(u64::from(*b)),
        (Kind::Int16 | Kind::Int32, Cell::Int(i)) => {
            let i = i32::try_from(*i).map_err(|_| bad())?;
            Wire::Varint(i64::from(i) as u64)
        }
        (Kind::Int16 | Kind::Int32, Cell::Date(d)) => Wire::Varint(i64::from(*d) as u64),
        (Kind::Int64, Cell::Int(i) | Cell::Time(i) | Cell::TimestampNtz(i)) => {
            Wire::Varint(*i as u64)
        }
        (Kind::Float32, Cell::F32(f)) => Wire::Fixed32(f.to_bits()),
        (Kind::Float64, Cell::F64(f)) => Wire::Fixed64(f.to_bits()),
        (Kind::String, Cell::Text(t) | Cell::Json(t)) => Wire::Len(t.as_bytes().into()),
        (Kind::String, Cell::Uuid(b)) => Wire::Len(uuid_text(b).into_bytes().into()),
        (Kind::String, Cell::TimestampTz(t)) => Wire::Len(zoned_text(*t).into_bytes().into()),
        (Kind::Bytes, Cell::Bytes(b)) if decimal(s)?.is_none() => Wire::Len((*b).into()),
        (Kind::Bytes, Cell::Decimal { value, .. }) => match decimal(s)? {
            Some((_, sc)) => Wire::Decimal(*value, sc),
            None => return Err(bad()),
        },
        (Kind::Bytes, Cell::UInt(u)) => match decimal(s)? {
            Some((_, sc)) => Wire::Decimal(i128::from(*u), sc),
            None => return Err(bad()),
        },
        _ => return Err(bad()),
    })
}

const DECIMAL: &str = "org.apache.kafka.connect.data.Decimal";

/// `BigDecimal.precision()` of an unscaled value: its decimal digits, 1 for zero.
fn digits(value: i128) -> u32 {
    value.unsigned_abs().checked_ilog10().map_or(1, |l| l + 1)
}

/// A Connect `Decimal`'s precision and scale, from its parameters; `None` for other types.
fn decimal(s: &ConnectSchema) -> Result<Option<(u32, i32)>, CodecError> {
    if s.name.as_deref() != Some(DECIMAL) {
        return Ok(None);
    }
    let param = |name: &str| {
        s.parameters
            .iter()
            .find(|(k, _)| *k == name)
            .and_then(|(_, v)| v.parse().ok())
            .ok_or_else(|| CodecError::Shape(format!("a Decimal without its {name}")))
    };
    Ok(Some((
        param("connect.decimal.precision")?,
        param("scale")?
            .try_into()
            .map_err(|_| CodecError::Shape("a Decimal's scale out of range".into()))?,
    )))
}

// ---------------------------------------------------------------------------------------------
// The schemas' text

fn not_a_name(what: &str, name: &str) -> CodecError {
    CodecError::Protobuf(format!(
        "{what} {name:?} isn't a Protobuf name ([A-Za-z_][A-Za-z0-9_]*)"
    ))
}

/// A Connect struct schema as the `.proto` file the converter derives: `syntax`, the package
/// (the name's namespace), the decimal import when a field needs it, then the message.
fn proto_file(schema: &ConnectSchema) -> Result<String, CodecError> {
    let full = schema
        .name
        .as_deref()
        .ok_or_else(|| CodecError::Shape("a key or value schema without a name".into()))?;
    let (package, name) = full
        .rsplit_once('.')
        .ok_or_else(|| not_a_name("the record", full))?;
    for part in package.split('.') {
        if !avro_name(part) {
            return Err(not_a_name("the package part", part));
        }
    }
    let mut body = String::new();
    write_message(&mut body, schema, name, 0)?;
    let mut out = format!("syntax = \"proto3\";\npackage {package};\n\n");
    if uses_decimal(schema) {
        out.push_str("import \"confluent/type/decimal.proto\";\n\n");
    }
    out.push_str(&body);
    Ok(out)
}

fn uses_decimal(s: &ConnectSchema) -> bool {
    match &s.kind {
        Kind::Struct(fields) => fields.iter().any(|(_, f)| uses_decimal(f)),
        Kind::Array(item) => uses_decimal(item),
        _ => s.name.as_deref() == Some(DECIMAL),
    }
}

/// A struct's simple name: the last part of its Connect name.
fn simple_name(s: &ConnectSchema) -> Result<&str, CodecError> {
    let full = s
        .name
        .as_deref()
        .ok_or_else(|| CodecError::Shape("a struct without a name".into()))?;
    Ok(full.rsplit_once('.').map_or(full, |(_, n)| n))
}

/// Message `name` of struct `s` at `indent` spaces: its fields, then (after a line holding the
/// message's own indent) each nested message once, in the order of first use.
fn write_message(
    out: &mut String,
    s: &ConnectSchema,
    name: &str,
    indent: usize,
) -> Result<(), CodecError> {
    let Kind::Struct(fields) = &s.kind else {
        unreachable!("a message is a struct")
    };
    if !avro_name(name) {
        return Err(not_a_name("the message", name));
    }
    let pad = " ".repeat(indent);
    out.push_str(&format!("{pad}message {name} {{\n"));
    let mut nested: Vec<(&str, &ConnectSchema)> = Vec::new();
    for (i, (field_name, f)) in fields.iter().enumerate() {
        if !avro_name(field_name) {
            return Err(not_a_name("the field", field_name));
        }
        let (label, item) = match &f.kind {
            Kind::Array(item) => ("repeated ", item.as_ref()),
            _ if f.optional => ("optional ", f),
            _ => ("", f),
        };
        let ty = match &item.kind {
            Kind::Struct(_) => {
                let n = simple_name(item)?;
                if !nested.iter().any(|(m, _)| *m == n) {
                    nested.push((n, item));
                }
                n.to_string()
            }
            Kind::Array(_) => {
                return Err(CodecError::Protobuf(format!(
                    "the field {field_name:?}: an array of arrays has no Protobuf type"
                )));
            }
            _ => scalar_type(item).to_string(),
        };
        let fpad = " ".repeat(indent + 2);
        out.push_str(&format!("{fpad}{label}{ty} {field_name} = {}", i + 1));
        let meta = field_meta(item)?;
        if meta.is_empty() {
            out.push_str(";\n");
        } else {
            write_meta(out, &meta, indent + 2);
        }
    }
    if !nested.is_empty() {
        out.push_str(&format!("{pad}\n"));
        for (n, m) in nested {
            write_message(out, m, n, indent + 2)?;
        }
    }
    out.push_str(&format!("{pad}}}\n"));
    Ok(())
}

fn scalar_type(s: &ConnectSchema) -> &'static str {
    match &s.kind {
        Kind::Boolean => "bool",
        Kind::Int16 | Kind::Int32 => "int32",
        Kind::Int64 => "int64",
        Kind::Float32 => "float",
        Kind::Float64 => "double",
        Kind::String => "string",
        Kind::Bytes if s.name.as_deref() == Some(DECIMAL) => "confluent.type.Decimal",
        Kind::Bytes => "bytes",
        Kind::Array(_) | Kind::Struct(_) => unreachable!("not a scalar"),
    }
}

/// The `confluent.field_meta` params the converter writes: a Connect `int16`'s type, a
/// `Decimal`'s precision and scale. Each param as `(first, second)` lines, in the converter's
/// order (a decimal's `value` before its `key`).
fn field_meta(s: &ConnectSchema) -> Result<Vec<[(&'static str, String); 2]>, CodecError> {
    Ok(match (&s.kind, decimal(s)?) {
        (Kind::Int16, _) => vec![[("key", "connect.type".into()), ("value", "int16".into())]],
        (_, Some((precision, scale))) => vec![
            [
                ("value", precision.to_string()),
                ("key", "precision".into()),
            ],
            [("value", scale.to_string()), ("key", "scale".into())],
        ],
        _ => Vec::new(),
    })
}

/// ` [(confluent.field_meta) = { params: [ … ] }];`, as the converter's text lays it out, the
/// field at `indent` spaces.
fn write_meta(out: &mut String, params: &[[(&'static str, String); 2]], indent: usize) {
    let p = |n: usize| " ".repeat(indent + n);
    out.push_str(" [(confluent.field_meta) = {\n");
    out.push_str(&format!("{}params: [\n", p(2)));
    for (i, [(k1, v1), (k2, v2)]) in params.iter().enumerate() {
        out.push_str(&format!("{}{{\n", p(4)));
        out.push_str(&format!("{}{k1}: {v1:?},\n", p(6)));
        out.push_str(&format!("{}{k2}: {v2:?}\n", p(6)));
        out.push_str(&format!("{}}}", p(4)));
        out.push_str(if i + 1 < params.len() { ",\n" } else { "\n" });
    }
    out.push_str(&format!("{}]\n", p(2)));
    out.push_str(&format!("{}}}];\n", p(0)));
}

#[cfg(test)]
mod tests {
    use data_avalanche_core::{
        ColumnSchema, ColumnValue as C, ColumnValueType as V, Op as O, Row, TableRef, TableSchema,
    };
    use prost_reflect::{DescriptorPool, DynamicMessage, SerializeOptions};
    use protox::file::{File, FileResolver};
    use serde_json::{Value, json};

    use super::*;
    use crate::TABLE_KEY_FIELD;
    use crate::debezium_json::tests::{
        event, full, kafka, kafka_job_truncate, kafka_log, kafka_truncate, log, pg, table,
    };

    fn opts(tombstones: bool) -> DebeziumProtobuf {
        DebeziumProtobuf {
            tombstones,
            now_micros: 1_000_000_001,
            key_schema_id: 7,
            value_schema_id: 0x0102_0304,
            table_in_key: false,
        }
    }

    /// One `.proto` text as `m.proto`, nothing else (the tables here need no import).
    struct Text(String);

    impl FileResolver for Text {
        fn open_file(&self, name: &str) -> Result<File, protox::Error> {
            match name {
                "m.proto" => File::from_source(name, &self.0),
                _ => Err(protox::Error::file_not_found(name)),
            }
        }
    }

    /// `framed` (schema id `id`) decoded as message `name` of `.proto` `text`, as JSON.
    fn decoded(text: &str, name: &str, id: u32, framed: &[u8]) -> Value {
        let mut c = protox::Compiler::with_file_resolver(Text(text.into()));
        c.open_file("m.proto")
            .unwrap_or_else(|e| panic!("{e}: {text}"));
        let pool: DescriptorPool = c.descriptor_pool();
        let d = pool.get_message_by_name(name).unwrap();
        assert_eq!(framed[0], 0, "the magic byte");
        assert_eq!(framed[1..5], id.to_be_bytes(), "the schema id");
        assert_eq!(framed[5], 0, "the message indexes [0]");
        let m = DynamicMessage::decode(d, &framed[6..]).unwrap();
        let o = SerializeOptions::new()
            .use_proto_field_name(true)
            .stringify_64_bit_integers(false);
        m.serialize_with_options(serde_json::value::Serializer, &o)
            .unwrap()
    }

    fn envelopes(schemas: &ProtobufSchemas, m: &[KafkaMessage]) -> Vec<Value> {
        m.iter()
            .filter_map(|m| m.value.as_deref())
            .map(|v| decoded(&schemas.value, "srv.public.t.Envelope", 0x0102_0304, v))
            .collect()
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
        let schemas = debezium_protobuf_schemas(&l, &pg(), false).unwrap();
        assert_eq!(schemas.key_name.as_deref(), Some("srv.public.t.Key"));
        assert_eq!(schemas.value_name, "srv.public.t.Envelope");
        assert_eq!(
            schemas.key.as_deref(),
            Some(
                "syntax = \"proto3\";\npackage srv.public.t;\n\nmessage Key {\n  int32 id = 1;\n}\n"
            )
        );
        let m = debezium_protobuf(&l, &pg(), &opts(true)).unwrap();
        assert_eq!(m.len(), 3);
        assert_eq!(m[2].value, None, "a tombstone after the delete");
        assert_eq!(m[2].key, m[1].key, "with the delete's key");
        // 0x00, id 7, the indexes [0], then field 1 (`id`) as a varint: 1.
        assert_eq!(m[0].key.as_deref(), Some(&[0, 0, 0, 0, 7, 0, 0x08, 1][..]));
        let v = envelopes(&schemas, &m);
        assert_eq!(
            v[0]["after"],
            json!({"id": 1, "n": 7, "s": "x", "b": "AQI="})
        );
        assert_eq!(v[0]["op"], "c");
        assert_eq!(v[1]["before"]["id"], 1);
        assert_eq!(v[1].get("after"), None, "a delete has no after-image");
        assert_eq!(v[1]["op"], "d");
        assert_eq!(v[0]["ts_us"], 1_000_000_001);
        let off = debezium_protobuf(&l, &pg(), &opts(false)).unwrap();
        assert_eq!(off[..], m[..2]);
    }

    #[test]
    fn a_keyless_table_has_no_key() {
        let l = log(
            table(&[]),
            vec![
                event(O::Insert, None, Some(full(1))),
                event(O::Delete, Some(full(1)), None),
            ],
            false,
        );
        let schemas = debezium_protobuf_schemas(&l, &pg(), false).unwrap();
        assert_eq!((schemas.key, schemas.key_name), (None, None));
        let m = debezium_protobuf(&l, &pg(), &opts(true)).unwrap();
        assert_eq!(m.len(), 2, "no tombstone without a key");
        assert!(m.iter().all(|m| m.key.is_none()), "{m:?}");
    }

    #[test]
    fn a_zero_is_written_where_the_field_is_optional_and_only_there() {
        let row = |id| {
            Row(vec![
                ("id".into(), C::Int32(id)),
                ("n".into(), C::Int64(0)),
                ("s".into(), C::Text(String::new())),
                ("b".into(), C::Null),
            ])
        };
        let l = log(
            table(&["id"]),
            vec![event(O::Insert, None, Some(row(0)))],
            false,
        );
        let m = debezium_protobuf(&l, &pg(), &opts(true)).unwrap();
        // The key's `id` is required: its 0 isn't written.
        assert_eq!(m[0].key.as_deref(), Some(&[0, 0, 0, 0, 7, 0][..]));
        let schemas = debezium_protobuf_schemas(&l, &pg(), false).unwrap();
        // `n` and `s` are optional: their 0 and "" are present; `b`'s null is absent.
        assert_eq!(
            envelopes(&schemas, &m)[0]["after"],
            json!({"n": 0, "s": ""})
        );
        let value = schemas.value;
        assert!(
            value.contains("    int32 id = 1;\n    optional int64 n = 2;\n"),
            "{value}"
        );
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
        let schemas = debezium_protobuf_schemas(&l, &pg(), false).unwrap();
        let m = debezium_protobuf(&l, &pg(), &opts(true)).unwrap();
        assert_eq!(m.len(), 3);
        assert_eq!(m[2].key, None, "a truncate has no key");
        let v = envelopes(&schemas, &m);
        let ops: Vec<&Value> = v.iter().map(|v| &v["op"]).collect();
        assert_eq!(ops, ["r", "c", "t"]);
        let snapshot: Vec<&Value> = v.iter().map(|v| &v["source"]["snapshot"]).collect();
        assert_eq!(snapshot, ["incremental", "false", "false"]);
        assert_eq!((v[2].get("before"), v[2].get("after")), (None, None));
    }

    #[test]
    fn a_shared_topic_s_key_names_its_table() {
        let l = log(
            table(&["id"]),
            vec![event(O::Insert, None, Some(full(1)))],
            false,
        );
        let schemas = debezium_protobuf_schemas(&l, &pg(), true).unwrap();
        let key = schemas.key.unwrap();
        assert!(
            key.contains(&format!(
                "  int32 id = 1;\n  string {TABLE_KEY_FIELD} = 2;\n"
            )),
            "{key}"
        );
        let shared = DebeziumProtobuf {
            table_in_key: true,
            ..opts(true)
        };
        let m = debezium_protobuf(&l, &pg(), &shared).unwrap();
        assert_eq!(
            decoded(&key, "srv.public.t.Key", 7, m[0].key.as_deref().unwrap()),
            json!({"id": 1, TABLE_KEY_FIELD: "srv.public.t"})
        );
    }

    fn arrays() -> TableSchema {
        TableSchema::new(
            TableRef::new("public", "t"),
            vec![
                ColumnSchema::new("id", V::Int32, "integer").not_null(),
                ColumnSchema::new("a", V::Array(Box::new(V::Int32)), "integer[]"),
            ],
            vec!["id".into()],
        )
        .unwrap()
    }

    fn with_array(values: Vec<C>) -> Row {
        Row(vec![
            ("id".into(), C::Int32(1)),
            (
                "a".into(),
                C::Array {
                    element_type: V::Int32,
                    values,
                },
            ),
        ])
    }

    #[test]
    fn an_array_is_a_packed_repeated_field() {
        let l = log(
            arrays(),
            vec![event(
                O::Insert,
                None,
                Some(with_array(vec![C::Int32(1), C::Int32(-1)])),
            )],
            false,
        );
        let schemas = debezium_protobuf_schemas(&l, &pg(), false).unwrap();
        assert!(
            schemas.value.contains("    repeated int32 a = 2;\n"),
            "{}",
            schemas.value
        );
        let m = debezium_protobuf(&l, &pg(), &opts(true)).unwrap();
        assert_eq!(
            envelopes(&schemas, &m)[0]["after"],
            json!({"id": 1, "a": [1, -1]})
        );
        // Field 2, length-delimited: 1, then -1 as a 10-byte varint (probe K12).
        let packed = [
            0x12, 11, 1, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01,
        ];
        let v = m[0].value.as_deref().unwrap();
        assert!(v.windows(packed.len()).any(|w| w == packed), "{v:?}");
    }

    #[test]
    fn an_array_with_a_null_element_is_refused() {
        let l = log(
            arrays(),
            vec![event(
                O::Insert,
                None,
                Some(with_array(vec![C::Int32(1), C::Null])),
            )],
            false,
        );
        match debezium_protobuf(&l, &pg(), &opts(true)) {
            Err(CodecError::Value { column, detail }) => {
                assert_eq!(column, "a");
                assert!(detail.contains("null element"), "{detail}");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_column_that_isnt_a_protobuf_name_is_refused() {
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
        for r in [
            debezium_protobuf_schemas(&l, &pg(), false).map(|_| ()),
            debezium_protobuf(&l, &pg(), &opts(true)).map(|_| ()),
        ] {
            match r {
                Err(CodecError::Protobuf(detail)) => assert!(detail.contains("a-b"), "{detail}"),
                other => panic!("{other:?}"),
            }
        }
    }

    #[test]
    fn a_decimal_carries_its_value_s_precision() {
        assert_eq!(
            [
                digits(0),
                digits(9),
                digits(-98_765_432),
                digits(i128::from(u64::MAX))
            ],
            [1, 1, 8, 20]
        );
    }

    fn plain(kind: Kind, optional: bool) -> ConnectSchema {
        ConnectSchema {
            kind,
            optional,
            name: None,
            version: None,
            parameters: Vec::new(),
            default: None,
        }
    }

    /// Field 1 of type `kind` holding `c`, as bytes.
    fn one(kind: Kind, optional: bool, c: &Cell<'_>) -> Vec<u8> {
        let mut out = Vec::new();
        field(&mut out, 1, &plain(kind, optional), c, "c").unwrap();
        out
    }

    #[test]
    fn a_decimal_message_omits_a_zero_scale_and_counts_digits() {
        let mut out = Vec::new();
        Wire::Decimal(12_345, 0).put(&mut out);
        // length 6: field 1 (bytes 0x3039), field 2 = precision 5; no field 3.
        assert_eq!(out, [6, 0x0A, 2, 0x30, 0x39, 0x10, 5]);
        let mut out = Vec::new();
        Wire::Decimal(12_345, 2).put(&mut out);
        assert_eq!(out, [8, 0x0A, 2, 0x30, 0x39, 0x10, 5, 0x18, 2]);
    }

    #[test]
    fn a_negative_decimal_scale_is_a_ten_byte_varint() {
        // PostgreSQL 15+ `numeric(5,-2)`: the scale as a sign-extended 64-bit varint.
        let mut out = Vec::new();
        Wire::Decimal(5, -2).put(&mut out);
        let mut scale = vec![0x18];
        scale.extend([0xFE, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01]);
        assert_eq!(out[1..], [&[0x0A, 1, 5, 0x10, 1][..], &scale].concat());
        assert_eq!(usize::from(out[0]), out.len() - 1);
    }

    #[test]
    fn a_fixed_width_field_without_optional_skips_only_a_zero() {
        let f32_of = |v: f32| one(Kind::Float32, false, &Cell::F32(v));
        let f64_of = |v: f64| one(Kind::Float64, false, &Cell::F64(v));
        assert!(f32_of(0.0).is_empty());
        assert!(f64_of(0.0).is_empty());
        assert_eq!(f32_of(-0.0), [0x0D, 0, 0, 0, 0x80]);
        assert_eq!(f64_of(-0.0), [0x09, 0, 0, 0, 0, 0, 0, 0, 0x80]);
        assert_eq!(
            f32_of(f32::NAN),
            [&[0x0D][..], &f32::NAN.to_bits().to_le_bytes()].concat()
        );
        assert_eq!(
            f64_of(f64::NAN),
            [&[0x09][..], &f64::NAN.to_bits().to_le_bytes()].concat()
        );
        // An optional field writes its zero.
        assert_eq!(
            one(Kind::Float32, true, &Cell::F32(0.0)),
            [0x0D, 0, 0, 0, 0]
        );
    }

    #[test]
    fn a_kafka_source_s_block_names_its_message() {
        let schemas = debezium_protobuf_schemas(&kafka_log(), &kafka(), false).unwrap();
        let m = debezium_protobuf(&kafka_log(), &kafka(), &opts(true)).unwrap();
        let source = &envelopes(&schemas, &m)[0]["source"];
        assert_eq!(source["connector"], "kafka");
        assert_eq!(source["db"], "shop");
        assert_eq!(source["topic"], "shop.public.t");
        assert_eq!(source["partition"], 2);
        assert_eq!(source["offset"], 41);
    }

    #[test]
    fn a_job_s_truncate_names_no_message() {
        for (log, partition, offset) in [
            (kafka_job_truncate(), Value::Null, Value::Null),
            (kafka_truncate(), json!(2), json!(41)),
        ] {
            let schemas = debezium_protobuf_schemas(&log, &kafka(), false).unwrap();
            assert!(
                schemas.value.contains("optional int32 partition = ")
                    && schemas.value.contains("optional int64 offset = "),
                "{}",
                schemas.value
            );
            let m = debezium_protobuf(&log, &kafka(), &opts(true)).unwrap();
            let source = &envelopes(&schemas, &m)[0]["source"];
            assert_eq!(source["topic"], "shop.public.t");
            assert_eq!(
                (&source["partition"], &source["offset"]),
                (&partition, &offset)
            );
        }
    }
}
