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

use prost_reflect::{
    Cardinality, DynamicMessage, FieldDescriptor, Kind, MapKey, MessageDescriptor, ReflectMessage,
    Syntax, Value,
};
use protox::file::{ChainFileResolver, File, FileResolver, GoogleFileResolver};

use super::avro::framed;
use super::connect::{ConnectField, ConnectSchema, ConnectType, Datum};
use super::{ChangeMessage, DecodeError, DecodeOptions, malformed, message};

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

/// The name the registry's text is compiled under.
const SCHEMA_FILE: &str = "__data_avalanche_schema.proto";

/// A writer schema from the registry, compiled.
#[derive(Debug, Clone)]
pub struct ProtobufSchema {
    /// The file's top-level messages, in order: what a message index names first.
    messages: Vec<MessageDescriptor>,
    /// Each message of the file (top-level and nested) as Kafka Connect sees it, by full name.
    schemas: HashMap<String, ConnectSchema>,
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
    /// # Errors
    /// [`DecodeError::Malformed`] for a `.proto` that doesn't compile, or a recursive message
    /// (Kafka Connect has no recursive types).
    pub fn parse(text: &str, references: &[(String, String)]) -> Result<Self, DecodeError> {
        let mut files = ChainFileResolver::new();
        files.add(Files {
            schema: with_meta_import(text),
            references: references.to_vec(),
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
            let s = message_schema(&m, false, &mut vec![])?;
            schemas.insert(m.full_name().to_owned(), s);
        }
        Ok(Self { messages, schemas })
    }

    /// The schema of the file's top-level message `index` (0: the first) as Kafka Connect sees
    /// it; `None` past the file's messages.
    pub fn connect(&self, index: usize) -> Option<ConnectSchema> {
        self.messages
            .get(index)
            .and_then(|m| self.schemas.get(m.full_name()))
            .cloned()
    }

    /// The message a framed message's indexes name, and the bytes after them. An empty list
    /// stands for `[0]`; a nested index counts the message's nested messages, map entries left
    /// out.
    fn message<'a>(&self, bytes: &'a [u8]) -> Result<(MessageDescriptor, &'a [u8]), DecodeError> {
        let (_, mut rest) = framed(bytes)?;
        let count = zigzag(&mut rest)?;
        let count =
            usize::try_from(count).map_err(|_| malformed("a negative message index count"))?;
        // Each index is at least a byte.
        if count > rest.len() {
            return Err(malformed("message indexes cut short"));
        }
        let mut indexes = Vec::with_capacity(count.max(1));
        for _ in 0..count {
            let i = zigzag(&mut rest)?;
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
pub fn protobuf_message(
    key: Option<(&ProtobufSchema, &[u8])>,
    value: Option<(&ProtobufSchema, &[u8])>,
    opts: &DecodeOptions,
) -> Result<ChangeMessage, DecodeError> {
    let side = |s: Option<(&ProtobufSchema, &[u8])>| -> Result<_, DecodeError> {
        let Some((schema, bytes)) = s else {
            return Ok(None);
        };
        let (desc, body) = schema.message(bytes)?;
        let m = DynamicMessage::decode(desc.clone(), body).map_err(|e| {
            DecodeError::Malformed(format!("a Protobuf message that doesn't decode: {e}"))
        })?;
        let s = schema
            .schemas
            .get(desc.full_name())
            .cloned()
            .ok_or_else(|| malformed("a Protobuf message without its schema"))?;
        Ok(Some((s, message_datum(&m)?)))
    };
    let key = side(key)?;
    let value = side(value)?;
    message(key, value, opts)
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

/// A zigzag varint (Confluent's message indexes), at most 64 bits.
fn zigzag(b: &mut &[u8]) -> Result<i64, DecodeError> {
    let mut v: u64 = 0;
    for shift in (0..64).step_by(7) {
        let (&x, rest) = b
            .split_first()
            .ok_or_else(|| malformed("message indexes cut short"))?;
        *b = rest;
        if shift == 63 && x > 1 {
            return Err(malformed("a message index past 64 bits"));
        }
        v |= u64::from(x & 0x7F) << shift;
        if x & 0x80 == 0 {
            #[expect(clippy::cast_possible_wrap, reason = "zigzag decoding")]
            return Ok(((v >> 1) as i64) ^ -((v & 1) as i64));
        }
    }
    Err(malformed("a message index past 64 bits"))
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

/// Message `m` as a Connect schema: a struct of its fields, `confluent.type.Decimal` a
/// `Decimal`. `visiting` holds the messages being read: one met again is a recursion.
fn message_schema(
    m: &MessageDescriptor,
    optional: bool,
    visiting: &mut Vec<String>,
) -> Result<ConnectSchema, DecodeError> {
    let full = m.full_name();
    if full == DECIMAL {
        let mut s = ConnectSchema::new(ConnectType::Bytes);
        s.optional = optional;
        s.name = Some("org.apache.kafka.connect.data.Decimal".into());
        return Ok(s);
    }
    if visiting.iter().any(|v| v == full) {
        return Err(malformed(
            "a recursive Protobuf message: Kafka Connect has no recursive types",
        ));
    }
    visiting.push(full.to_owned());
    let fields = m
        .fields()
        .map(|f| {
            Ok(ConnectField {
                name: f.name().to_owned(),
                schema: field_schema(&f, visiting)?,
            })
        })
        .collect::<Result<_, DecodeError>>()?;
    visiting.pop();
    let mut s = ConnectSchema::new(ConnectType::Struct(fields));
    s.optional = optional;
    s.name = Some(if m.name() == "VariableScaleDecimal" {
        "io.debezium.data.VariableScaleDecimal".to_owned()
    } else {
        full.to_owned()
    });
    Ok(s)
}

/// Whether field `f` is optional as Connect sees it: `optional` in proto3 (a synthetic oneof),
/// a oneof's member, or proto2's `optional`. A list or a map has no presence; proto3's plain
/// fields, messages among them, are required (`Source source = 3` in Debezium's envelope).
fn optional(f: &FieldDescriptor) -> bool {
    !f.is_list()
        && !f.is_map()
        && (f.containing_oneof().is_some()
            || f.parent_file().syntax() == Syntax::Proto2
                && f.cardinality() == Cardinality::Optional)
}

fn field_schema(
    f: &FieldDescriptor,
    visiting: &mut Vec<String>,
) -> Result<ConnectSchema, DecodeError> {
    if f.is_map() {
        let Kind::Message(entry) = f.kind() else {
            return Err(malformed("a Protobuf map without its entry"));
        };
        let k = element_schema(&entry.map_entry_key_field(), &[], false, visiting)?;
        let v = element_schema(&entry.map_entry_value_field(), &[], true, visiting)?;
        let mut s = ConnectSchema::new(ConnectType::Map(Box::new(k), Box::new(v)));
        s.optional = true;
        return Ok(s);
    }
    let meta = params(f);
    let mut s = element_schema(f, &meta, optional(f), visiting)?;
    // A decimal's precision and scale: the element's, a list's too.
    if s.name.as_deref() == Some("org.apache.kafka.connect.data.Decimal") {
        for (from, to) in [
            ("precision", "connect.decimal.precision"),
            ("scale", "scale"),
        ] {
            if let Some(v) = param(&meta, from) {
                s.parameters.insert(to.into(), v.to_owned());
            }
        }
    }
    if f.is_list() {
        // A `repeated` field has no presence: a null list reads as an empty one (K12).
        s.optional = false;
        let mut list = ConnectSchema::new(ConnectType::Array(Box::new(s)));
        list.optional = true;
        return Ok(list);
    }
    Ok(s)
}

/// The schema of one value of field `f` (an element of a list, a map's key or value).
fn element_schema(
    f: &FieldDescriptor,
    meta: &[(String, String)],
    optional: bool,
    visiting: &mut Vec<String>,
) -> Result<ConnectSchema, DecodeError> {
    let kind = match f.kind() {
        Kind::Message(m) => return message_schema(&m, optional, visiting),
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
    Ok(s)
}

/// Message `m`'s values in its fields' order: a field with presence that isn't set is null.
fn message_datum(m: &DynamicMessage) -> Result<Datum, DecodeError> {
    m.descriptor()
        .fields()
        .map(|f| {
            if f.supports_presence() && !m.has_field(&f) {
                return Ok(Datum::Null);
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
        Value::Message(m) => message_datum(m)?,
        Value::List(_) | Value::Map(_) => {
            return Err(malformed("a Protobuf list or map inside a list or map"));
        }
    })
}

/// A `confluent.type.Decimal`'s unscaled bytes, its scale checked against its field's (the
/// column's): a value at another scale would read as another number.
fn decimal_datum(f: &FieldDescriptor, m: &DynamicMessage) -> Result<Datum, DecodeError> {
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
    Ok(match m.get_field_by_name("value").as_deref() {
        Some(Value::Bytes(b)) => Datum::Bytes(b.to_vec()),
        _ => Datum::Bytes(vec![]),
    })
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

    #[test]
    fn a_recursive_message_is_refused() {
        for text in [
            "syntax = \"proto3\"; message N { optional N next = 1; }",
            "syntax = \"proto3\"; message A { B b = 1; } message B { repeated A a = 1; }",
            "syntax = \"proto3\"; message M { map<string, M> children = 1; }",
        ] {
            assert_eq!(
                ProtobufSchema::parse(text, &[]).unwrap_err(),
                DecodeError::Malformed(
                    "a recursive Protobuf message: Kafka Connect has no recursive types".into()
                ),
                "{text}"
            );
        }
        // A message used twice, not inside itself, is no recursion.
        let text =
            "syntax = \"proto3\"; message P { Q a = 1; Q b = 2; } message Q { int32 x = 1; }";
        assert!(ProtobufSchema::parse(text, &[]).is_ok());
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
            zigzag(&mut &[0xFF; 9].iter().chain(&[2]).copied().collect::<Vec<_>>()[..]).is_err()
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
        assert_eq!(optional, [true, false, false, false, true]);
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

    /// A `confluent.type.Decimal` at a scale other than its field's is refused, not misread.
    #[test]
    fn a_decimal_at_another_scale_is_refused() {
        let text = r#"syntax = "proto3";
            import "confluent/type/decimal.proto";
            message M { confluent.type.Decimal d = 1 [(confluent.field_meta) = { params: [{ key: "scale", value: "2" }] }]; }"#;
        let s = ProtobufSchema::parse(text, &[]).unwrap();
        let m = s.connect(0).unwrap();
        let d = &m.fields()[0].schema;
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
