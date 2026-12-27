//! Protobuf messages in Confluent's wire format (`ProtobufConverter`): `0x00`, the writer
//! schema's 4-byte registry id, the message indexes (which message of the `.proto` file), then
//! the message (D-M21c.2). The schema is the registry's `.proto` text, compiled by `protox` with
//! the files it imports: its references, Confluent's own `meta.proto` and `decimal.proto` (the
//! registry's built-ins), and Google's well-known types. `prost-reflect` decodes the message.
//!
//! What a `.proto` file can't say (D-M21c.11): Debezium's semantic names. `ProtobufConverter`
//! keeps only `connect.type` (`int8`, `int16`) and a decimal's precision and scale in
//! `confluent.field_meta`, so a `Date` is an `int32`, a `MicroTimestamp` an `int64`, and a
//! `ZonedTimestamp`, a `Uuid` and a `Json` a `string`: the columns take those types.

use std::collections::HashMap;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};

use prost_reflect::{
    Cardinality, DynamicMessage, FieldDescriptor, Kind, MapKey, MessageDescriptor, ReflectMessage,
    Syntax, Value,
};
use protox::file::{ChainFileResolver, File, FileResolver, GoogleFileResolver};

use super::avro::framed;
use super::connect::{ConnectField, ConnectSchema, ConnectType, Datum};
use super::{
    ChangeMessage, DecodeError, DecodeOptions, MAX_SCHEMA_DEPTH, MAX_SCHEMA_NODES, Plans, Varint,
    malformed, message, too_deep, too_large, zigzag,
};

/// Confluent's `confluent/meta.proto` (schema-registry's `protobuf-types`).
const META_PROTO: &str = r#"syntax = "proto3";
package confluent;
import "google/protobuf/descriptor.proto";
message Meta {
  string doc = 1;
  map<string, string> params = 2;
  repeated string tags = 3;
}
extend google.protobuf.FileOptions { Meta file_meta = 1088; }
extend google.protobuf.MessageOptions { Meta message_meta = 1088; }
extend google.protobuf.FieldOptions { Meta field_meta = 1088; }
extend google.protobuf.EnumOptions { Meta enum_meta = 1088; }
extend google.protobuf.EnumValueOptions { Meta enum_value_meta = 1088; }
"#;

/// Confluent's `confluent/type/decimal.proto`.
const DECIMAL_PROTO: &str = r#"syntax = "proto3";
package confluent.type;
message Decimal {
  bytes value = 1;
  uint32 precision = 2;
  int32 scale = 3;
}
"#;

/// Confluent's decimal message: a Connect `Decimal`.
const DECIMAL: &str = "confluent.type.Decimal";

/// The most Kafka Connect types all of one schema's messages expand to, together.
pub const MAX_FILE_NODES: usize = 1_000_000;

/// The name the registry's text is compiled under.
const SCHEMA_FILE: &str = "__data_avalanche_schema.proto";

/// A writer schema from the registry, compiled.
#[derive(Debug)]
pub struct ProtobufSchema {
    /// The file's top-level messages, in order: what a message index names first.
    messages: Vec<MessageDescriptor>,
    /// Each message of the file (top-level and nested) as Kafka Connect sees it, by full name:
    /// built at its first use, or refused (a recursive one, one past the size, depth or file
    /// bounds) without refusing the others.
    schemas: HashMap<String, OnceLock<Result<ConnectSchema, DecodeError>>>,
    /// The conversion plans of the messages read with each message as their value's writer, by
    /// full name.
    plans: HashMap<String, Plans>,
    /// The Kafka Connect types the messages built so far hold, together (at most
    /// [`MAX_FILE_NODES`]).
    built: AtomicUsize,
}

impl Clone for ProtobufSchema {
    fn clone(&self) -> Self {
        Self {
            messages: self.messages.clone(),
            schemas: self.schemas.clone(),
            plans: self.plans.clone(),
            built: AtomicUsize::new(self.built.load(Ordering::Relaxed)),
        }
    }
}

/// The schema's own text and its references, before Confluent's bundled files.
struct Files {
    schema: String,
    references: Vec<(String, String)>,
}

impl FileResolver for Files {
    fn open_file(&self, name: &str) -> Result<File, protox::Error> {
        if name == SCHEMA_FILE {
            return File::from_source(name, &self.schema);
        }
        if let Some((_, text)) = self.references.iter().find(|(n, _)| n == name) {
            return File::from_source(name, text);
        }
        match name {
            "confluent/meta.proto" => File::from_source(name, META_PROTO),
            "confluent/type/decimal.proto" => File::from_source(name, DECIMAL_PROTO),
            _ => Err(protox::Error::file_not_found(name)),
        }
    }
}

impl ProtobufSchema {
    /// `text`, the registry's schema, with the files it imports (`references`: each import's name
    /// and text). Confluent's `meta.proto` and `decimal.proto` and Google's well-known types are
    /// bundled; a text naming `confluent.field_meta` without importing `meta.proto` (as the
    /// registry prints `ProtobufConverter`'s schemas) gets the import.
    ///
    /// A message Kafka Connect can't read (a recursive one, or one past the size or depth
    /// bounds) is refused at its use, not here: [`Self::connect`] gives `None` for it, and a
    /// message of it is [`DecodeError::Malformed`].
    ///
    /// # Errors
    /// [`DecodeError::Malformed`] for a `.proto` that doesn't compile.
    pub fn parse(text: &str, references: &[(String, String)]) -> Result<Self, DecodeError> {
        let mut files = ChainFileResolver::new();
        files.add(Files {
            schema: with_meta_import(text),
            references: references
                .iter()
                .map(|(name, text)| (name.clone(), with_meta_import(text)))
                .collect(),
        });
        files.add(GoogleFileResolver::new());
        let mut compiler = protox::Compiler::with_file_resolver(files);
        compiler.open_file(SCHEMA_FILE).map_err(|e| {
            DecodeError::Malformed(format!("a Protobuf schema that doesn't compile: {e}"))
        })?;
        let pool = compiler.descriptor_pool();
        let messages: Vec<MessageDescriptor> = pool
            .get_file_by_name(SCHEMA_FILE)
            .ok_or_else(|| malformed("the compiled Protobuf schema has no file"))?
            .messages()
            .collect();
        let mut schemas = HashMap::new();
        let mut todo = messages.clone();
        while let Some(m) = todo.pop() {
            todo.extend(m.child_messages().filter(|c| !c.is_map_entry()));
            schemas.insert(m.full_name().to_owned(), OnceLock::new());
        }
        let plans = schemas
            .keys()
            .map(|k| (k.clone(), Plans::default()))
            .collect();
        Ok(Self {
            messages,
            schemas,
            plans,
            built: AtomicUsize::new(0),
        })
    }

    /// The schema of the file's top-level message `index` (0: the first) as Kafka Connect sees
    /// it; `None` past the file's messages, or for a message Kafka Connect can't read.
    pub fn connect(&self, index: usize) -> Option<ConnectSchema> {
        let m = self.messages.get(index)?;
        self.schema_of(m).ok().cloned()
    }

    /// Why Kafka Connect can't read the file's top-level message `index` (a recursive message,
    /// one past the size or depth bounds, or past the file's): [`Self::connect`]'s `None` for a
    /// message the file has. `None` for a message that reads, or one past the file's messages.
    pub fn refusal(&self, index: usize) -> Option<&DecodeError> {
        let m = self.messages.get(index)?;
        self.cell(m).ok()?.as_ref().err()
    }

    /// The full name of the message a framed message's indexes name.
    ///
    /// # Errors
    /// [`DecodeError::Malformed`] for indexes the schema doesn't have.
    pub fn message_name(&self, bytes: &[u8]) -> Result<&str, DecodeError> {
        let (m, _) = self.message(bytes)?;
        self.schemas
            .get_key_value(m.full_name())
            .map(|(name, _)| name.as_str())
            .ok_or_else(|| malformed("a message index naming no message of the schema"))
    }

    /// The schema of the message a framed message's indexes name, as Kafka Connect sees it, the
    /// message's body unread.
    ///
    /// # Errors
    /// [`DecodeError::Malformed`] for indexes the schema doesn't have, or a message Kafka Connect
    /// can't read.
    pub fn framed_connect(&self, bytes: &[u8]) -> Result<&ConnectSchema, DecodeError> {
        let (m, _) = self.message(bytes)?;
        self.schema_of(&m)
    }

    /// Message `m`'s Connect schema, built at its first use.
    fn schema_of(&self, m: &MessageDescriptor) -> Result<&ConnectSchema, DecodeError> {
        self.cell(m)?.as_ref().map_err(Clone::clone)
    }

    /// Message `m`'s schema or its refusal, built at its first use: within the size and depth
    /// bounds, and within what the file's other messages left of [`MAX_FILE_NODES`].
    fn cell(
        &self,
        m: &MessageDescriptor,
    ) -> Result<&Result<ConnectSchema, DecodeError>, DecodeError> {
        let cell = self
            .schemas
            .get(m.full_name())
            .ok_or_else(|| malformed("a message index naming no message of the schema"))?;
        Ok(cell.get_or_init(|| {
            let left = MAX_FILE_NODES.saturating_sub(self.built.load(Ordering::Relaxed));
            let mut walk = Walk::within(left);
            message_schema(m, false, &mut walk)
                .and_then(|b| {
                    let before = self.built.fetch_add(walk.made, Ordering::Relaxed);
                    if before + walk.made > MAX_FILE_NODES {
                        self.built.fetch_sub(walk.made, Ordering::Relaxed);
                        return Err(file_too_large());
                    }
                    Ok(b.schema)
                })
                .map_err(|e| {
                    DecodeError::Malformed(format!("the Protobuf message {}: {e}", m.full_name()))
                })
        }))
    }

    /// The message a framed message's indexes name, and the bytes after them. An empty list
    /// stands for `[0]`; a nested index counts the message's nested messages, map entries left
    /// out.
    fn message<'a>(&self, bytes: &'a [u8]) -> Result<(MessageDescriptor, &'a [u8]), DecodeError> {
        let (_, mut rest) = framed(bytes)?;
        let count = index(&mut rest)?;
        let count =
            usize::try_from(count).map_err(|_| malformed("a negative message index count"))?;
        // Each index is at least a byte.
        if count > rest.len() {
            return Err(malformed("message indexes cut short"));
        }
        let mut indexes = Vec::with_capacity(count.max(1));
        for _ in 0..count {
            let i = index(&mut rest)?;
            indexes.push(usize::try_from(i).map_err(|_| malformed("a negative message index"))?);
        }
        if indexes.is_empty() {
            indexes.push(0);
        }
        let mut m = self
            .messages
            .get(indexes[0])
            .cloned()
            .ok_or_else(|| malformed("a message index past the schema's messages"))?;
        for i in &indexes[1..] {
            let child = m
                .child_messages()
                .filter(|c| !c.is_map_entry())
                .nth(*i)
                .ok_or_else(|| malformed("a nested message index past its messages"))?;
            m = child;
        }
        Ok((m, rest))
    }
}

/// A Protobuf message's key and value read back: each the framed bytes and the writer schema
/// their id names (`None`: a null, a tombstone's value).
///
/// # Errors
/// [`DecodeError::Malformed`] for bytes the schema doesn't describe.
pub fn protobuf_message<'a>(
    key: Option<(&'a ProtobufSchema, &[u8])>,
    value: Option<(&'a ProtobufSchema, &[u8])>,
    opts: &DecodeOptions,
) -> Result<ChangeMessage, DecodeError> {
    let side = |s: Option<(&'a ProtobufSchema, &[u8])>| -> Result<_, DecodeError> {
        let Some((schema, bytes)) = s else {
            return Ok(None);
        };
        let (desc, body) = schema.message(bytes)?;
        // The schema first: a message Connect can't read (a recursion, past the bounds) is
        // refused before its bytes are walked.
        let s = schema.schema_of(&desc)?;
        let plans = schema.plans.get(desc.full_name());
        let m = DynamicMessage::decode(desc, body).map_err(|e| {
            DecodeError::Malformed(format!("a Protobuf message that doesn't decode: {e}"))
        })?;
        Ok(Some((s, message_datum(&m)?, plans)))
    };
    let key = side(key)?.map(|(s, d, _)| (s, d));
    let (value, plans) = match side(value)? {
        Some((s, d, plans)) => (Some((s, d)), plans),
        None => (None, None),
    };
    message(key, value, opts, plans)
}

/// `text` importing Confluent's `meta.proto` when it names `confluent.field_meta` without the
/// import: the registry's text of `ProtobufConverter`'s schemas drops it (probe K12's capture).
/// The import goes after the `package` statement, else after `syntax`, which comes first.
fn with_meta_import(text: &str) -> String {
    if !text.contains("confluent.field_meta") || text.contains("\"confluent/meta.proto\"") {
        return text.to_owned();
    }
    const IMPORT: &str = "import \"confluent/meta.proto\";\n";
    let lines: Vec<&str> = text.lines().collect();
    let starts = |l: &str, s: &str| l.trim_start().starts_with(s);
    let after = lines
        .iter()
        .position(|l| starts(l, "package "))
        .or_else(|| lines.iter().position(|l| starts(l, "syntax")));
    let mut out = String::with_capacity(text.len() + IMPORT.len());
    if after.is_none() {
        out.push_str(IMPORT);
    }
    for (i, line) in lines.iter().enumerate() {
        out.push_str(line);
        out.push('\n');
        if Some(i) == after {
            out.push_str(IMPORT);
        }
    }
    out
}

/// A zigzag varint of Confluent's message indexes.
fn index(b: &mut &[u8]) -> Result<i64, DecodeError> {
    zigzag(b).map_err(|e| match e {
        Varint::CutShort => malformed("message indexes cut short"),
        Varint::TooLong => malformed("a message index past 64 bits"),
    })
}

/// `confluent.field_meta`'s params of `f`: the Connect parameters `ProtobufConverter` keeps.
fn params(f: &FieldDescriptor) -> Vec<(String, String)> {
    let Some(ext) = f
        .parent_pool()
        .get_extension_by_name("confluent.field_meta")
    else {
        return vec![];
    };
    let opts = f.options();
    if !opts.has_extension(&ext) {
        return vec![];
    }
    let Value::Message(meta) = opts.get_extension(&ext).into_owned() else {
        return vec![];
    };
    let Some(Value::Map(map)) = meta
        .get_field_by_name("params")
        .map(std::borrow::Cow::into_owned)
    else {
        return vec![];
    };
    map.into_iter()
        .filter_map(|(k, v)| match (k, v) {
            (MapKey::String(k), Value::String(v)) => Some((k, v)),
            _ => None,
        })
        .collect()
}

fn param<'a>(params: &'a [(String, String)], name: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, v)| v.as_str())
}

/// A Connect schema, with how deep its types nest.
struct Built {
    schema: ConnectSchema,
    depth: usize,
}

/// One message's expansion: the messages being expanded (one met again is a recursion), and the
/// Kafka Connect types made, every one counted (a message used twice is made twice), within
/// [`MAX_SCHEMA_NODES`] and what the file has left.
struct Walk {
    visiting: Vec<String>,
    made: usize,
    file_left: usize,
}

impl Walk {
    fn within(file_left: usize) -> Self {
        Self {
            visiting: vec![],
            made: 0,
            file_left,
        }
    }

    /// One more type made.
    fn made(&mut self) -> Result<(), DecodeError> {
        self.made += 1;
        if self.made > MAX_SCHEMA_NODES {
            return Err(too_large("a Protobuf"));
        }
        if self.made > self.file_left {
            return Err(file_too_large());
        }
        Ok(())
    }

    /// A type made of no other.
    fn leaf(&mut self, schema: ConnectSchema) -> Result<Built, DecodeError> {
        self.made()?;
        Ok(Built { schema, depth: 1 })
    }
}

/// A message refused because the file's messages built before it hold [`MAX_FILE_NODES`].
fn file_too_large() -> DecodeError {
    DecodeError::Malformed(format!(
        "a Protobuf schema whose messages expand to more than {MAX_FILE_NODES} Kafka Connect \
         types together"
    ))
}

/// Message `m` as a Connect schema: a struct of its fields, `confluent.type.Decimal` a
/// `Decimal`. Refused when recursive, past [`MAX_SCHEMA_NODES`] types (all the expansion's) or
/// past [`MAX_SCHEMA_DEPTH`] levels.
fn message_schema(
    m: &MessageDescriptor,
    optional: bool,
    walk: &mut Walk,
) -> Result<Built, DecodeError> {
    let full = m.full_name();
    if full == DECIMAL {
        let mut s = ConnectSchema::new(ConnectType::Bytes);
        s.optional = optional;
        s.name = Some("org.apache.kafka.connect.data.Decimal".into());
        return walk.leaf(s);
    }
    if walk.visiting.iter().any(|v| v == full) {
        return Err(malformed(
            "a recursive Protobuf message: Kafka Connect has no recursive types",
        ));
    }
    if walk.visiting.len() >= MAX_SCHEMA_DEPTH {
        return Err(too_deep("a Protobuf"));
    }
    walk.made()?;
    walk.visiting.push(full.to_owned());
    let fields = message_fields(m, walk);
    walk.visiting.pop();
    let (fields, depth) = fields?;
    let mut schema = ConnectSchema::new(ConnectType::Struct(fields));
    schema.optional = optional;
    schema.name = Some(if variable_scale_decimal(m) {
        "io.debezium.data.VariableScaleDecimal".to_owned()
    } else {
        full.to_owned()
    });
    Ok(Built { schema, depth })
}

/// `m`'s fields, and the struct's depth with them.
fn message_fields(
    m: &MessageDescriptor,
    walk: &mut Walk,
) -> Result<(Vec<ConnectField>, usize), DecodeError> {
    let mut depth = 1;
    let mut fields = Vec::with_capacity(m.fields().len());
    for f in m.fields() {
        let b = field_schema(&f, walk)?;
        depth = depth.max(b.depth + 1);
        if depth > MAX_SCHEMA_DEPTH {
            return Err(too_deep("a Protobuf"));
        }
        fields.push(ConnectField {
            name: f.name().to_owned(),
            schema: b.schema,
        });
    }
    Ok((fields, depth))
}

/// Debezium's `VariableScaleDecimal`: a message of that name holding `int32 scale` and `bytes
/// value`, and nothing else.
fn variable_scale_decimal(m: &MessageDescriptor) -> bool {
    let has = |name: &str, kind: Kind| {
        m.get_field_by_name(name)
            .is_some_and(|f| !f.is_list() && f.kind() == kind)
    };
    m.name() == "VariableScaleDecimal"
        && m.fields().len() == 2
        && has("scale", Kind::Int32)
        && has("value", Kind::Bytes)
}

/// A message Kafka Connect reads as one value, not a struct: `confluent.type.Decimal`, and
/// Debezium's `VariableScaleDecimal`.
fn scalar_message(m: &MessageDescriptor) -> bool {
    m.full_name() == DECIMAL || variable_scale_decimal(m)
}

/// Whether field `f` is optional as Connect sees it: `optional` in proto3 (a synthetic oneof),
/// a oneof's member, proto2's `optional`, or a message (which always has presence: an unset
/// one reads as null). A list or a map has no presence. A decimal message is a value, required
/// unless `optional` (a `NOT NULL` decimal column, an identifier's), as its column declares.
fn optional(f: &FieldDescriptor) -> bool {
    if f.is_list() || f.is_map() {
        return false;
    }
    let message = matches!(f.kind(), Kind::Message(m) if !scalar_message(&m));
    message
        || f.containing_oneof().is_some()
        || f.parent_file().syntax() == Syntax::Proto2 && f.cardinality() == Cardinality::Optional
}

fn field_schema(f: &FieldDescriptor, walk: &mut Walk) -> Result<Built, DecodeError> {
    if f.is_map() {
        let Kind::Message(entry) = f.kind() else {
            return Err(malformed("a Protobuf map without its entry"));
        };
        walk.made()?;
        let k = element_schema(&entry.map_entry_key_field(), &[], false, walk)?;
        let v = element_schema(&entry.map_entry_value_field(), &[], true, walk)?;
        let depth = 1 + k.depth.max(v.depth);
        let mut s = ConnectSchema::new(ConnectType::Map(Box::new(k.schema), Box::new(v.schema)));
        s.optional = true;
        return Ok(Built { schema: s, depth });
    }
    let meta = params(f);
    let mut b = element_schema(f, &meta, optional(f), walk)?;
    // `confluent.field_meta`'s params are the Connect parameters: the element's, a list's too.
    // A decimal's precision is also Connect's `connect.decimal.precision`.
    if b.schema.name.as_deref() == Some("org.apache.kafka.connect.data.Decimal")
        && let Some(p) = param(&meta, "precision")
    {
        b.schema
            .parameters
            .insert("connect.decimal.precision".into(), p.to_owned());
    }
    b.schema.parameters.extend(meta);
    if f.is_list() {
        // A `repeated` field has no presence: a null list reads as an empty one (K12).
        walk.made()?;
        b.schema.optional = false;
        let mut list = ConnectSchema::new(ConnectType::Array(Box::new(b.schema)));
        list.optional = true;
        return Ok(Built {
            schema: list,
            depth: b.depth + 1,
        });
    }
    Ok(b)
}

/// The schema of one value of field `f` (an element of a list, a map's key or value).
fn element_schema(
    f: &FieldDescriptor,
    meta: &[(String, String)],
    optional: bool,
    walk: &mut Walk,
) -> Result<Built, DecodeError> {
    let kind = match f.kind() {
        Kind::Message(m) => return message_schema(&m, optional, walk),
        Kind::Bool => ConnectType::Boolean,
        Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => match param(meta, "connect.type") {
            Some("int8") => ConnectType::Int8,
            Some("int16") => ConnectType::Int16,
            _ => ConnectType::Int32,
        },
        // Connect has no unsigned types: `ProtobufConverter` reads a `uint32` as an `int64`, and
        // a `uint64` as its bits.
        Kind::Uint32
        | Kind::Fixed32
        | Kind::Int64
        | Kind::Sint64
        | Kind::Sfixed64
        | Kind::Uint64
        | Kind::Fixed64 => ConnectType::Int64,
        Kind::Float => ConnectType::Float32,
        Kind::Double => ConnectType::Float64,
        Kind::String | Kind::Enum(_) => ConnectType::String,
        Kind::Bytes => ConnectType::Bytes,
    };
    let mut s = ConnectSchema::new(kind);
    s.optional = optional;
    walk.leaf(s)
}

/// Message `m`'s values in its fields' order: an optional field that isn't set is null, a
/// required one its default. A required decimal that isn't set is null too: Confluent writes
/// every decimal it holds (a zero as one `0x00` byte), and without `optional.for.nullables` a
/// null becomes its type's default, for a message an unset one (K12). Reading it as zero would
/// make it another value; a null in an identifier column halts its table (the source's guard).
fn message_datum(m: &DynamicMessage) -> Result<Datum, DecodeError> {
    m.descriptor()
        .fields()
        .map(|f| {
            if !m.has_field(&f) {
                let decimal = !f.is_list()
                    && !f.is_map()
                    && matches!(f.kind(), Kind::Message(d) if scalar_message(&d));
                if decimal || optional(&f) {
                    return Ok(Datum::Null);
                }
            }
            match &*m.get_field(&f) {
                Value::List(items) => items
                    .iter()
                    .map(|v| element_datum(&f, v))
                    .collect::<Result<_, _>>()
                    .map(Datum::Array),
                Value::Map(entries) => {
                    let Kind::Message(entry) = f.kind() else {
                        return Err(malformed("a Protobuf map without its entry"));
                    };
                    let value = entry.map_entry_value_field();
                    entries
                        .iter()
                        .map(|(k, v)| Ok((key_datum(k), element_datum(&value, v)?)))
                        .collect::<Result<_, _>>()
                        .map(Datum::Map)
                }
                v => element_datum(&f, v),
            }
        })
        .collect::<Result<_, _>>()
        .map(Datum::Struct)
}

/// One value of field `f`: an enum's value is its name; a `confluent.type.Decimal` its unscaled
/// bytes, at its field's scale.
fn element_datum(f: &FieldDescriptor, v: &Value) -> Result<Datum, DecodeError> {
    Ok(match v {
        Value::Bool(b) => Datum::Bool(*b),
        Value::I32(i) => Datum::Int(i64::from(*i)),
        Value::I64(i) => Datum::Int(*i),
        Value::U32(i) => Datum::Int(i64::from(*i)),
        #[expect(
            clippy::cast_possible_wrap,
            reason = "Connect has no unsigned 64-bit type"
        )]
        Value::U64(i) => Datum::Int(*i as i64),
        Value::F32(x) => Datum::Float32(*x),
        Value::F64(x) => Datum::Float64(*x),
        Value::String(s) => Datum::String(s.clone()),
        Value::Bytes(b) => Datum::Bytes(b.to_vec()),
        Value::EnumNumber(n) => Datum::String(match f.kind() {
            Kind::Enum(e) => e
                .get_value(*n)
                .map_or_else(|| n.to_string(), |v| v.name().to_owned()),
            _ => n.to_string(),
        }),
        Value::Message(m) if m.descriptor().full_name() == DECIMAL => decimal_datum(f, m)?,
        Value::Message(m) if variable_scale_decimal(&m.descriptor()) => {
            match m.get_field_by_name("value").as_deref() {
                Some(Value::Bytes(b)) if !b.is_empty() => {}
                _ => return Err(no_decimal(f, "a decimal without its value's bytes")),
            }
            message_datum(m)?
        }
        Value::Message(m) => message_datum(m)?,
        Value::List(_) | Value::Map(_) => {
            return Err(malformed("a Protobuf list or map inside a list or map"));
        }
    })
}

/// A decimal that holds no value: field `f`'s column can't take it.
fn no_decimal(f: &FieldDescriptor, detail: &str) -> DecodeError {
    DecodeError::Value {
        column: f.name().to_owned(),
        detail: detail.to_owned(),
    }
}

/// A `confluent.type.Decimal`'s unscaled bytes, its scale checked against its field's (the
/// column's): a value at another scale would read as another number. One without bytes is
/// refused (Confluent writes a zero as one `0x00`).
fn decimal_datum(f: &FieldDescriptor, m: &DynamicMessage) -> Result<Datum, DecodeError> {
    let value = match m.get_field_by_name("value").as_deref() {
        Some(Value::Bytes(b)) => b.to_vec(),
        _ => vec![],
    };
    if value.is_empty() {
        return Err(no_decimal(f, "a decimal without its value's bytes"));
    }
    let declared: i64 = match param(&params(f), "scale") {
        Some(s) => s
            .parse()
            .map_err(|_| malformed("a decimal's scale that isn't a number"))?,
        None => 0,
    };
    let scale = match m.get_field_by_name("scale").as_deref() {
        Some(Value::I32(s)) => i64::from(*s),
        _ => 0,
    };
    if scale != declared {
        return Err(DecodeError::Malformed(format!(
            "field {}: a decimal of scale {scale} where its field's scale is {declared}",
            f.name()
        )));
    }
    Ok(Datum::Bytes(value))
}

fn key_datum(k: &MapKey) -> Datum {
    match k {
        MapKey::Bool(b) => Datum::Bool(*b),
        MapKey::I32(i) => Datum::Int(i64::from(*i)),
        MapKey::I64(i) => Datum::Int(*i),
        MapKey::U32(i) => Datum::Int(i64::from(*i)),
        #[expect(clippy::cast_possible_wrap, reason = "Connect has no u64")]
        MapKey::U64(i) => Datum::Int(*i as i64),
        MapKey::String(s) => Datum::String(s.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `body` framed with schema id 1 and the message indexes' bytes `indexes`.
    fn framed_with(indexes: &[u8], body: &[u8]) -> Vec<u8> {
        [&[0u8, 0, 0, 0, 1][..], indexes, body].concat()
    }

    fn value(s: &ProtobufSchema, bytes: &[u8]) -> Result<Datum, DecodeError> {
        let (desc, body) = s.message(bytes)?;
        message_datum(&DynamicMessage::decode(desc, body).unwrap())
    }

    fn decoded(s: &ProtobufSchema, bytes: &[u8]) -> Result<ChangeMessage, DecodeError> {
        let opts = DecodeOptions {
            envelope: super::super::Envelope::Upsert,
            ..DecodeOptions::default()
        };
        protobuf_message(None, Some((s, bytes)), &opts)
    }

    /// A recursive message is refused at its use, not with the file: the file's other messages
    /// read on (Minor 7).
    #[test]
    fn a_recursive_message_is_refused() {
        let recursive = "a recursive Protobuf message: Kafka Connect has no recursive types";
        for text in [
            "syntax = \"proto3\"; message N { optional N next = 1; }",
            "syntax = \"proto3\"; message A { B b = 1; } message B { repeated A a = 1; }",
            "syntax = \"proto3\"; message M { map<string, M> children = 1; }",
        ] {
            let s = ProtobufSchema::parse(text, &[]).unwrap();
            assert!(s.connect(0).is_none(), "{text}");
            match decoded(&s, &framed_with(&[0], &[])) {
                Err(DecodeError::Malformed(m)) => assert!(m.ends_with(recursive), "{text}: {m}"),
                other => panic!("{text}: {other:?}"),
            }
        }
        // An unused recursive message refuses only itself.
        let text = "syntax = \"proto3\"; message Ok { int32 x = 1; } message N { N next = 1; }";
        let s = ProtobufSchema::parse(text, &[]).unwrap();
        assert!(s.connect(0).is_some());
        assert!(s.connect(1).is_none());
        assert!(decoded(&s, &framed_with(&[0], &[0x08, 0x05])).is_ok());
        match decoded(&s, &framed_with(&[2, 2], &[])) {
            Err(DecodeError::Malformed(m)) => assert!(m.contains("message N: a recursive"), "{m}"),
            other => panic!("{other:?}"),
        }
        // A message used twice, not inside itself, is no recursion.
        let text =
            "syntax = \"proto3\"; message P { Q a = 1; Q b = 2; } message Q { int32 x = 1; }";
        assert!(
            ProtobufSchema::parse(text, &[])
                .unwrap()
                .connect(0)
                .is_some()
        );
    }

    /// `n` messages `M0`..: each `M<i>` holding `fields` fields of `M<i+1>`, the last an `int32`.
    fn chain(n: usize, fields: usize) -> String {
        let mut text = String::from("syntax = \"proto3\";\n");
        for i in 0..n {
            text.push_str(&format!("message M{i} {{"));
            for f in 0..fields {
                text.push_str(&format!(" M{} f{f} = {};", i + 1, f + 1));
            }
            text.push_str(" }\n");
        }
        text.push_str(&format!("message M{n} {{ int32 x = 1; }}\n"));
        text
    }

    /// A small text can stand for an exponential tree (two fields of the next message, 40
    /// levels: 2^40 types) or a deep one: each is refused, quickly, and only where it is used.
    #[test]
    fn a_schema_past_its_bounds_is_refused() {
        let started = std::time::Instant::now();
        let fan = ProtobufSchema::parse(&chain(40, 2), &[]).unwrap();
        assert!(fan.connect(0).is_none());
        match decoded(&fan, &framed_with(&[0], &[])) {
            Err(DecodeError::Malformed(m)) => {
                assert!(m.contains("more than 100000 Kafka Connect types"), "{m}");
            }
            other => panic!("{other:?}"),
        }
        // Its last messages are small: they read.
        assert!(decoded(&fan, &framed_with(&[2, 80], &[])).is_ok());
        let deep = ProtobufSchema::parse(&chain(1_000, 1), &[]).unwrap();
        assert!(deep.connect(0).is_none());
        match decoded(&deep, &framed_with(&[0], &[])) {
            Err(DecodeError::Malformed(m)) => assert!(m.contains("nest more than 64"), "{m}"),
            other => panic!("{other:?}"),
        }
        // 64 levels read (63 messages and the last's `int32`); one more doesn't.
        let at = |messages: usize| {
            ProtobufSchema::parse(&chain(messages - 1, 1), &[])
                .unwrap()
                .connect(0)
                .is_some()
        };
        assert!(at(63));
        assert!(!at(64));
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
    }

    /// A message `F` of `width` `int32`s, `Big` of `width` `F`s, and a chain `M0` → … →
    /// `M<chain>` holding `Big`, each link with an `int32` of its own: one large message reached
    /// through many (the review's probe: 11.5 KB of text).
    fn wide_chain(width: usize, chain: usize) -> String {
        let mut t = String::from("syntax = \"proto3\";\n");
        for i in 0..chain {
            t.push_str(&format!(
                "message M{i} {{ M{} n = 1; int32 x = 2; }}\n",
                i + 1
            ));
        }
        t.push_str(&format!("message M{chain} {{ Big b = 1; }}\nmessage F {{"));
        for i in 0..width {
            t.push_str(&format!(" int32 x{i} = {};", i + 1));
        }
        t.push_str(" }\nmessage Big {");
        for i in 0..width {
            t.push_str(&format!(" F f{i} = {};", i + 1));
        }
        t.push_str(" }\n");
        t
    }

    /// Every type an expansion makes counts, however many messages it is reached through: the
    /// review's probe (90 418 types) builds once and keeps nothing else, and a `Big` a little
    /// wider passes the bound and is refused, quickly.
    #[test]
    fn the_whole_expansion_is_bounded() {
        let started = std::time::Instant::now();
        // 59 links of 2 types, `M58`, `Big` and 300 `F`s of 301.
        let probe = ProtobufSchema::parse(&wide_chain(300, 58), &[]).unwrap();
        assert!(probe.connect(0).is_some());
        assert_eq!(probe.built.load(Ordering::Relaxed), 58 * 2 + 2 + 300 * 301);
        let wider = ProtobufSchema::parse(&wide_chain(333, 58), &[]).unwrap();
        assert!(wider.connect(0).is_none());
        assert!(
            matches!(wider.refusal(0), Some(DecodeError::Malformed(m)) if m.contains("more than 100000 Kafka Connect types")),
            "{:?}",
            wider.refusal(0)
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
    }

    /// All of a schema's messages together expand to at most a million types: the message that
    /// would pass it is refused, and stays refused; the ones built before it read.
    #[test]
    fn a_schemas_messages_are_bounded_together() {
        // Twelve messages of 300 `F`s each: 90 301 types each, 1 083 612 together.
        let mut t = String::from("syntax = \"proto3\";\n");
        for b in 0..12 {
            t.push_str(&format!("message B{b} {{"));
            for i in 0..300 {
                t.push_str(&format!(" F f{i} = {};", i + 1));
            }
            t.push_str(" }\n");
        }
        t.push_str("message F {");
        for i in 0..300 {
            t.push_str(&format!(" int32 x{i} = {};", i + 1));
        }
        t.push_str(" }\n");
        let s = ProtobufSchema::parse(&t, &[]).unwrap();
        for b in 0..11 {
            assert!(s.connect(b).is_some(), "B{b}");
            assert!(s.refusal(b).is_none(), "B{b}");
        }
        let together = "the Protobuf message B11: a Protobuf schema whose messages expand to more \
                        than 1000000 Kafka Connect types together";
        assert_eq!(
            s.refusal(11),
            Some(&DecodeError::Malformed(together.into()))
        );
        assert!(s.connect(11).is_none());
        // Kept: asked again, the same refusal, and the others still read.
        assert_eq!(
            s.refusal(11),
            Some(&DecodeError::Malformed(together.into()))
        );
        assert!(s.connect(0).is_some());
        assert!(
            s.refusal(12).is_none(),
            "F is small, and built within what's left"
        );
        assert!(s.refusal(13).is_none(), "past the file's messages");
    }

    /// A reference printed as the registry prints `ProtobufConverter`'s schemas (`field_meta`
    /// without its import) compiles too.
    #[test]
    fn a_reference_gets_the_meta_import() {
        let other = "syntax = \"proto3\";\npackage other;\nmessage O { int32 s = 1 [(confluent.field_meta) = { params: [{ key: \"connect.type\", value: \"int16\" }] }]; }";
        let text = "syntax = \"proto3\"; import \"other.proto\"; message M { other.O o = 1; }";
        let s = ProtobufSchema::parse(text, &[("other.proto".into(), other.into())]).unwrap();
        let m = s.connect(0).unwrap();
        assert_eq!(
            m.fields()[0].schema.fields()[0].schema.kind,
            ConnectType::Int16
        );
    }

    /// Every `field_meta` param is a Connect parameter.
    #[test]
    fn the_field_meta_params_are_the_parameters() {
        let text = r#"syntax = "proto3";
            message M { optional string s = 1 [(confluent.field_meta) = { params: [{ key: "a", value: "1" }, { key: "b", value: "2" }] }]; }"#;
        let m = ProtobufSchema::parse(text, &[])
            .unwrap()
            .connect(0)
            .unwrap();
        let p = &m.fields()[0].schema.parameters;
        assert_eq!(p.get("a").map(String::as_str), Some("1"));
        assert_eq!(p.get("b").map(String::as_str), Some("2"));
    }

    /// Debezium's semantic name goes only to a `VariableScaleDecimal` of its shape.
    #[test]
    fn a_variable_scale_decimal_is_known_by_its_shape() {
        let name = |body: &str| {
            let text = format!(
                "syntax = \"proto3\"; message M {{ optional VariableScaleDecimal d = 1; }} message VariableScaleDecimal {{ {body} }}"
            );
            let m = ProtobufSchema::parse(&text, &[])
                .unwrap()
                .connect(0)
                .unwrap();
            m.fields()[0].schema.name.clone().unwrap()
        };
        assert_eq!(
            name("int32 scale = 1; bytes value = 2;"),
            "io.debezium.data.VariableScaleDecimal"
        );
        for other in [
            "string scale = 1; bytes value = 2;",
            "int32 scale = 1; bytes value = 2; int32 extra = 3;",
            "int32 scale = 1; repeated bytes value = 2;",
        ] {
            assert_eq!(name(other), "VariableScaleDecimal", "{other}");
        }
    }

    /// The indexes: none (`0x00`) is the first message; `[1]` the second; `[0, 1]` the first's
    /// second nested message, its map entries not counted.
    #[test]
    fn the_message_indexes_name_the_message() {
        let text = "syntax = \"proto3\";
            message A { map<string, string> m = 1; message X { int32 x = 1; } message Y { string y = 1; } }
            message B { int64 b = 1; }";
        let s = ProtobufSchema::parse(text, &[]).unwrap();
        let name = |indexes: &[u8]| {
            s.message(&framed_with(indexes, &[]))
                .map(|(m, _)| m.full_name().to_owned())
        };
        assert_eq!(name(&[0]).unwrap(), "A");
        // zigzag: a count of 1 is 2, an index of 1 is 2.
        assert_eq!(name(&[2, 0]).unwrap(), "A");
        assert_eq!(name(&[2, 2]).unwrap(), "B");
        assert_eq!(name(&[4, 0, 2]).unwrap(), "A.Y");
        assert_eq!(name(&[4, 0, 0]).unwrap(), "A.X");
        for bad in [&[2, 4][..], &[4, 0, 4], &[1], &[2, 1], &[4, 0], &[0x80]] {
            assert!(
                matches!(name(bad), Err(DecodeError::Malformed(_))),
                "{bad:?}: {:?}",
                name(bad)
            );
        }
        // The body after the indexes: B's `b = 150`.
        assert_eq!(
            value(&s, &framed_with(&[2, 2], &[0x08, 0x96, 0x01])).unwrap(),
            Datum::Struct(vec![Datum::Int(150)])
        );
        assert_eq!(s.connect(1).unwrap().name.as_deref(), Some("B"));
        assert!(s.connect(2).is_none());
        // A varint past 64 bits.
        assert!(
            index(&mut &[0xFF; 9].iter().chain(&[2]).copied().collect::<Vec<_>>()[..]).is_err()
        );
    }

    /// Presence: an unset `optional` field and an unset message are null, an unset plain
    /// scalar its default; an enum reads as its value's name.
    #[test]
    fn presence_and_enums() {
        let text = "syntax = \"proto3\";
            enum Color { RED = 0; GREEN = 1; }
            message M { optional int32 o = 1; int32 p = 2; S s = 3; Color c = 4; repeated int32 r = 5; }
            message S { int32 x = 1; }";
        let s = ProtobufSchema::parse(text, &[]).unwrap();
        let schema = s.connect(0).unwrap();
        let optional: Vec<bool> = schema.fields().iter().map(|f| f.schema.optional).collect();
        // A message has presence: optional, an unset one null.
        assert_eq!(optional, [true, false, true, false, true]);
        assert_eq!(
            value(&s, &framed_with(&[0], &[0x20, 0x01])).unwrap(),
            Datum::Struct(vec![
                Datum::Null,
                Datum::Int(0),
                Datum::Null,
                Datum::String("GREEN".into()),
                Datum::Array(vec![]),
            ])
        );
    }

    /// A `confluent.type.Decimal` at a scale other than its field's is refused, not misread; an
    /// unset required one is a null, its column still `NOT NULL` as declared.
    #[test]
    fn a_decimal_at_another_scale_is_refused_and_an_unset_one_is_null() {
        let text = r#"syntax = "proto3";
            import "confluent/type/decimal.proto";
            message M { confluent.type.Decimal d = 1 [(confluent.field_meta) = { params: [{ key: "scale", value: "2" }] }]; }"#;
        let s = ProtobufSchema::parse(text, &[]).unwrap();
        let m = s.connect(0).unwrap();
        let d = &m.fields()[0].schema;
        // A decimal is a value: required unless `optional`. An unset one is a null (the
        // converter's default `optional.for.nullables=false` writes a NULL so); one without its
        // value's bytes is refused: Confluent writes a zero as one `0x00` byte.
        assert!(!d.optional);
        let refused = |detail: &str| {
            Err(DecodeError::Value {
                column: "d".into(),
                detail: detail.into(),
            })
        };
        assert_eq!(
            value(&s, &framed_with(&[0], &[])),
            Ok(Datum::Struct(vec![Datum::Null]))
        );
        assert_eq!(
            value(&s, &framed_with(&[0], &[0x0A, 2, 0x18, 2])),
            refused("a decimal without its value's bytes")
        );
        assert_eq!(
            value(&s, &framed_with(&[0], &[0x0A, 5, 0x0A, 1, 0x00, 0x18, 2])).unwrap(),
            Datum::Struct(vec![Datum::Bytes(vec![0])])
        );
        // So is Debezium's `VariableScaleDecimal`, its shape matched.
        let text = "syntax = \"proto3\"; message M { V d = 1; message V {} }
            message VariableScaleDecimal { int32 scale = 1; bytes value = 2; }
            message N { VariableScaleDecimal d = 1; }";
        let v = ProtobufSchema::parse(text, &[]).unwrap();
        // N is the file's third message: the indexes `[2]`.
        let n = framed_with(&[2, 4], &[]);
        assert_eq!(value(&v, &n), Ok(Datum::Struct(vec![Datum::Null])));
        // d = {scale: 1}, no value.
        let n = framed_with(&[2, 4], &[0x0A, 2, 0x08, 1]);
        assert_eq!(
            value(&v, &n),
            refused("a decimal without its value's bytes")
        );
        // d = {scale: 1, value: [0x05]}.
        let n = framed_with(&[2, 4], &[0x0A, 5, 0x08, 1, 0x12, 1, 0x05]);
        assert_eq!(
            value(&v, &n).unwrap(),
            Datum::Struct(vec![Datum::Struct(vec![
                Datum::Int(1),
                Datum::Bytes(vec![5])
            ])])
        );
        assert_eq!(d.parameters.get("scale").map(String::as_str), Some("2"));
        // d = {value: [0x01], scale: 2}, then scale 3.
        let at = |scale: u8| framed_with(&[0], &[0x0A, 5, 0x0A, 1, 0x01, 0x18, scale]);
        assert_eq!(
            value(&s, &at(2)).unwrap(),
            Datum::Struct(vec![Datum::Bytes(vec![1])])
        );
        assert!(
            matches!(value(&s, &at(3)), Err(DecodeError::Malformed(m)) if m.contains("scale 3"))
        );
    }

    /// Under the converter's default `optional.for.nullables=false`, a NULL decimal arrives as
    /// an unset required field: it reads as a null, and its column keeps its declared `NOT NULL`.
    #[test]
    fn a_null_decimal_under_the_converter_s_default_reads_as_null() {
        let text = r#"syntax = "proto3";
            import "confluent/type/decimal.proto";
            message M { int64 id = 1; confluent.type.Decimal d = 2 [(confluent.field_meta) = { params: [{ key: "scale", value: "2" }] }]; }"#;
        let s = ProtobufSchema::parse(text, &[]).unwrap();
        // id = 7, d unset.
        let m = decoded(&s, &framed_with(&[0], &[0x08, 0x07])).unwrap();
        let super::super::Body::Change {
            after: Some(row), ..
        } = &m.body
        else {
            panic!("{m:?}")
        };
        assert_eq!(row.get("d"), Some(&data_avalanche_core::ColumnValue::Null));
        let d = &m.columns.as_ref().unwrap()[1];
        assert_eq!((d.name.as_str(), d.nullable), ("d", false));
    }

    #[test]
    fn the_meta_import_goes_after_package_else_syntax() {
        let field = "message M { int32 x = 1 [(confluent.field_meta) = { params: [{ key: \"connect.type\", value: \"int16\" }] }]; }";
        for text in [
            format!("syntax = \"proto3\";\npackage a.b;\n{field}"),
            format!("syntax = \"proto3\";\n{field}"),
        ] {
            let s = ProtobufSchema::parse(&text, &[]).unwrap_or_else(|e| panic!("{e}: {text}"));
            let m = s.connect(0).unwrap();
            let x = &m.fields()[0].schema;
            assert_eq!(x.kind, ConnectType::Int16, "{text}");
        }
    }

    /// An import is resolved from the references before the bundled files.
    #[test]
    fn references_resolve_imports() {
        let text = "syntax = \"proto3\"; import \"other.proto\"; message M { other.O o = 1; }";
        assert!(ProtobufSchema::parse(text, &[]).is_err());
        let refs = [(
            "other.proto".to_owned(),
            "syntax = \"proto3\"; package other; message O { string s = 1; }".to_owned(),
        )];
        let s = ProtobufSchema::parse(text, &refs).unwrap();
        assert_eq!(
            s.connect(0).unwrap().fields()[0].schema.name.as_deref(),
            Some("other.O")
        );
    }
}
