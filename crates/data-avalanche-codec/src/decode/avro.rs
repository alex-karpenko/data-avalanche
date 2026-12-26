//! Avro messages in Confluent's wire format (`AvroConverter`): `0x00`, the writer schema's
//! 4-byte registry id, then the datum in Avro's binary encoding. The schema is the registry's
//! text; Confluent's `connect.*` properties carry Kafka Connect's types and Debezium's names.

use std::collections::{BTreeMap, HashMap};

use serde_json::Value;

use super::connect::{ConnectField, ConnectSchema, ConnectType, Datum};
use super::{ChangeMessage, DecodeError, DecodeOptions, malformed, message};

/// A writer schema from the registry, parsed.
#[derive(Debug, Clone, PartialEq)]
pub struct AvroSchema {
    nodes: Vec<Node>,
    root: usize,
    connect: ConnectSchema,
}

#[derive(Debug, Clone, PartialEq)]
struct Node {
    kind: Kind,
    props: serde_json::Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq)]
enum Kind {
    Null,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    String,
    Record(String, Vec<(String, usize)>),
    Enum(Vec<String>),
    Array(usize),
    Map(usize),
    Union(Vec<usize>),
    Fixed(usize),
}

impl AvroSchema {
    /// `text`, the registry's schema.
    ///
    /// # Errors
    /// [`DecodeError::Malformed`] for a schema that isn't Avro, or one Kafka Connect can't read (a
    /// union of other branches than `null` and one type).
    pub fn parse(text: &str) -> Result<Self, DecodeError> {
        let v: Value = serde_json::from_str(text)
            .map_err(|e| DecodeError::Malformed(format!("an Avro schema that isn't JSON: {e}")))?;
        let mut p = Parser::default();
        let root = p.node(&v, "")?;
        let connect = p.connect(root)?;
        Ok(Self {
            nodes: p.nodes,
            root,
            connect,
        })
    }

    /// The schema as Kafka Connect sees it.
    pub fn connect(&self) -> &ConnectSchema {
        &self.connect
    }

    fn datum(&self, at: usize, r: &mut Reader<'_>) -> Result<Datum, DecodeError> {
        Ok(match &self.nodes[at].kind {
            Kind::Null => Datum::Null,
            Kind::Boolean => Datum::Bool(r.byte()? != 0),
            Kind::Int | Kind::Long => Datum::Int(r.long()?),
            Kind::Float => Datum::Float32(f32::from_le_bytes(r.take(4)?.try_into().expect("4"))),
            Kind::Double => Datum::Float64(f64::from_le_bytes(r.take(8)?.try_into().expect("8"))),
            Kind::Bytes => Datum::Bytes(r.bytes()?.to_vec()),
            Kind::Fixed(n) => Datum::Bytes(r.take(*n)?.to_vec()),
            Kind::String => Datum::String(
                std::str::from_utf8(r.bytes()?)
                    .map_err(|_| malformed("an Avro string that isn't UTF-8"))?
                    .to_owned(),
            ),
            Kind::Record(_, fields) => Datum::Struct(
                fields
                    .iter()
                    .map(|(_, f)| self.datum(*f, r))
                    .collect::<Result<_, _>>()?,
            ),
            Kind::Enum(symbols) => {
                let i = usize::try_from(r.long()?).map_err(|_| malformed("an Avro enum index"))?;
                Datum::String(
                    symbols
                        .get(i)
                        .ok_or_else(|| malformed("an Avro enum index past its symbols"))?
                        .clone(),
                )
            }
            Kind::Array(items) => {
                let mut out = Vec::new();
                r.blocks(|r| {
                    out.push(self.datum(*items, r)?);
                    Ok(())
                })?;
                Datum::Array(out)
            }
            Kind::Map(values) => {
                let mut out = Vec::new();
                r.blocks(|r| {
                    let key = std::str::from_utf8(r.bytes()?)
                        .map_err(|_| malformed("an Avro map key that isn't UTF-8"))?
                        .to_owned();
                    out.push((Datum::String(key), self.datum(*values, r)?));
                    Ok(())
                })?;
                Datum::Map(out)
            }
            Kind::Union(branches) => {
                let i = usize::try_from(r.long()?).map_err(|_| malformed("an Avro union index"))?;
                let b = *branches
                    .get(i)
                    .ok_or_else(|| malformed("an Avro union index past its branches"))?;
                self.datum(b, r)?
            }
        })
    }
}

/// The 4-byte registry id after Confluent's magic byte, and the bytes after it.
pub fn framed(bytes: &[u8]) -> Result<(u32, &[u8]), DecodeError> {
    match bytes {
        [0, a, b, c, d, rest @ ..] => Ok((u32::from_be_bytes([*a, *b, *c, *d]), rest)),
        _ => Err(malformed(
            "not Confluent's wire format (no magic byte 0 and schema id)",
        )),
    }
}

/// An Avro message's key and value read back: each the framed bytes and the writer schema their
/// id names (`None`: a null, a tombstone's value).
///
/// # Errors
/// [`DecodeError::Malformed`] for bytes the schema doesn't describe.
pub fn avro_message(
    key: Option<(&AvroSchema, &[u8])>,
    value: Option<(&AvroSchema, &[u8])>,
    opts: &DecodeOptions,
) -> Result<ChangeMessage, DecodeError> {
    let side = |s: Option<(&AvroSchema, &[u8])>| -> Result<_, DecodeError> {
        let Some((schema, bytes)) = s else {
            return Ok(None);
        };
        let (_, datum) = framed(bytes)?;
        let mut r = Reader { bytes: datum };
        let d = schema.datum(schema.root, &mut r)?;
        if !r.bytes.is_empty() {
            return Err(malformed("bytes after the Avro datum"));
        }
        Ok((d != Datum::Null).then(|| (schema.connect.clone(), d)))
    };
    let key = side(key)?;
    let value = side(value)?;
    message(key, value, opts)
}

struct Reader<'a> {
    bytes: &'a [u8],
}

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8], DecodeError> {
        if self.bytes.len() < n {
            return Err(malformed("an Avro datum cut short"));
        }
        let (a, b) = self.bytes.split_at(n);
        self.bytes = b;
        Ok(a)
    }

    fn byte(&mut self) -> Result<u8, DecodeError> {
        Ok(self.take(1)?[0])
    }

    /// A zigzag varint.
    fn long(&mut self) -> Result<i64, DecodeError> {
        let mut v: u64 = 0;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            v |= u64::from(b & 0x7F) << shift;
            if b & 0x80 == 0 {
                #[expect(clippy::cast_possible_wrap, reason = "zigzag decoding")]
                return Ok(((v >> 1) as i64) ^ -((v & 1) as i64));
            }
        }
        Err(malformed("an Avro varint past 64 bits"))
    }

    fn bytes(&mut self) -> Result<&[u8], DecodeError> {
        let n = usize::try_from(self.long()?).map_err(|_| malformed("a negative Avro length"))?;
        self.take(n)
    }

    /// An array's or a map's blocks: a count (negative: its byte size follows), then the items,
    /// until a block of 0.
    fn blocks(
        &mut self,
        mut item: impl FnMut(&mut Self) -> Result<(), DecodeError>,
    ) -> Result<(), DecodeError> {
        loop {
            let mut n = self.long()?;
            if n == 0 {
                return Ok(());
            }
            if n < 0 {
                n = n
                    .checked_neg()
                    .ok_or_else(|| malformed("an Avro block count"))?;
                self.long()?;
            }
            for _ in 0..n {
                item(self)?;
            }
        }
    }
}

#[derive(Default)]
struct Parser {
    nodes: Vec<Node>,
    named: HashMap<String, usize>,
}

impl Parser {
    fn push(&mut self, kind: Kind, props: serde_json::Map<String, Value>) -> usize {
        self.nodes.push(Node { kind, props });
        self.nodes.len() - 1
    }

    fn node(&mut self, v: &Value, namespace: &str) -> Result<usize, DecodeError> {
        match v {
            Value::String(t) => self.primitive_or_named(t, namespace, serde_json::Map::new()),
            Value::Array(branches) => {
                let b = branches
                    .iter()
                    .map(|b| self.node(b, namespace))
                    .collect::<Result<_, _>>()?;
                Ok(self.push(Kind::Union(b), serde_json::Map::new()))
            }
            Value::Object(o) => {
                let t = o
                    .get("type")
                    .ok_or_else(|| malformed("an Avro schema without a type"))?;
                let Value::String(t) = t else {
                    // `{"type": {...}}`: the inner schema.
                    return self.node(t, namespace);
                };
                let props = o.clone();
                match t.as_str() {
                    "record" | "error" => {
                        let (full, ns) = full_name(o, namespace)?;
                        // Reserve the name first: a record may refer to itself.
                        let at = self.push(Kind::Record(full.clone(), vec![]), props);
                        self.named.insert(full.clone(), at);
                        let mut fields = vec![];
                        for f in o
                            .get("fields")
                            .and_then(Value::as_array)
                            .ok_or_else(|| malformed("an Avro record without fields"))?
                        {
                            let name = f
                                .get("name")
                                .and_then(Value::as_str)
                                .ok_or_else(|| malformed("an Avro field without a name"))?;
                            let ty = f
                                .get("type")
                                .ok_or_else(|| malformed("an Avro field without a type"))?;
                            fields.push((name.to_owned(), self.node(ty, &ns)?));
                        }
                        self.nodes[at].kind = Kind::Record(full, fields);
                        Ok(at)
                    }
                    "enum" => {
                        let (full, _) = full_name(o, namespace)?;
                        let symbols = o
                            .get("symbols")
                            .and_then(Value::as_array)
                            .ok_or_else(|| malformed("an Avro enum without symbols"))?
                            .iter()
                            .filter_map(|s| s.as_str().map(str::to_owned))
                            .collect();
                        let at = self.push(Kind::Enum(symbols), props);
                        self.named.insert(full, at);
                        Ok(at)
                    }
                    "fixed" => {
                        let (full, _) = full_name(o, namespace)?;
                        let size = o
                            .get("size")
                            .and_then(Value::as_u64)
                            .and_then(|s| usize::try_from(s).ok())
                            .ok_or_else(|| malformed("an Avro fixed without its size"))?;
                        let at = self.push(Kind::Fixed(size), props);
                        self.named.insert(full, at);
                        Ok(at)
                    }
                    "array" => {
                        let items = self.node(
                            o.get("items")
                                .ok_or_else(|| malformed("an Avro array without items"))?,
                            namespace,
                        )?;
                        Ok(self.push(Kind::Array(items), props))
                    }
                    "map" => {
                        let values = self.node(
                            o.get("values")
                                .ok_or_else(|| malformed("an Avro map without values"))?,
                            namespace,
                        )?;
                        Ok(self.push(Kind::Map(values), props))
                    }
                    other => self.primitive_or_named(other, namespace, props),
                }
            }
            _ => Err(malformed(
                "an Avro schema that is neither a name, a union nor an object",
            )),
        }
    }

    fn primitive_or_named(
        &mut self,
        t: &str,
        namespace: &str,
        props: serde_json::Map<String, Value>,
    ) -> Result<usize, DecodeError> {
        let kind = match t {
            "null" => Kind::Null,
            "boolean" => Kind::Boolean,
            "int" => Kind::Int,
            "long" => Kind::Long,
            "float" => Kind::Float,
            "double" => Kind::Double,
            "bytes" => Kind::Bytes,
            "string" => Kind::String,
            name => {
                // A short name is in the enclosing namespace first, then global.
                let qualified = format!("{namespace}.{name}");
                return self
                    .named
                    .get(&qualified)
                    .or_else(|| self.named.get(name))
                    .copied()
                    .ok_or_else(|| {
                        DecodeError::Malformed(format!("an Avro type {name:?} not defined"))
                    });
            }
        };
        Ok(self.push(kind, props))
    }

    /// Node `at` as Kafka Connect's `AvroData` reads it.
    fn connect(&self, at: usize) -> Result<ConnectSchema, DecodeError> {
        let node = &self.nodes[at];
        let prop = |k: &str| node.props.get(k).and_then(Value::as_str);
        let mut parameters: BTreeMap<String, String> = node
            .props
            .get("connect.parameters")
            .and_then(Value::as_object)
            .map(|p| {
                p.iter()
                    .filter_map(|(k, v)| v.as_str().map(|v| (k.clone(), v.to_owned())))
                    .collect()
            })
            .unwrap_or_default();
        let mut name = prop("connect.name").map(str::to_owned);
        let kind = match &node.kind {
            Kind::Null => return Err(malformed("an Avro null outside a union")),
            Kind::Boolean => ConnectType::Boolean,
            Kind::Int => match prop("connect.type") {
                Some("int8") => ConnectType::Int8,
                Some("int16") => ConnectType::Int16,
                _ => {
                    match prop("logicalType") {
                        Some("date") if name.is_none() => {
                            name = Some("org.apache.kafka.connect.data.Date".into());
                        }
                        Some("time-millis") if name.is_none() => {
                            name = Some("org.apache.kafka.connect.data.Time".into());
                        }
                        _ => {}
                    }
                    ConnectType::Int32
                }
            },
            Kind::Long => {
                if prop("logicalType") == Some("timestamp-millis") && name.is_none() {
                    name = Some("org.apache.kafka.connect.data.Timestamp".into());
                }
                ConnectType::Int64
            }
            Kind::Float => ConnectType::Float32,
            Kind::Double => ConnectType::Float64,
            Kind::Bytes | Kind::Fixed(_) => {
                if prop("logicalType") == Some("decimal") {
                    name.get_or_insert_with(|| "org.apache.kafka.connect.data.Decimal".into());
                    for (from, to) in [
                        ("scale", "scale"),
                        ("precision", "connect.decimal.precision"),
                    ] {
                        if let Some(n) = node.props.get(from).and_then(Value::as_i64) {
                            parameters.entry(to.into()).or_insert_with(|| n.to_string());
                        }
                    }
                }
                ConnectType::Bytes
            }
            Kind::String | Kind::Enum(_) => ConnectType::String,
            Kind::Record(full, fields) => {
                name.get_or_insert_with(|| full.clone());
                ConnectType::Struct(
                    fields
                        .iter()
                        .map(|(n, f)| {
                            Ok(ConnectField {
                                name: n.clone(),
                                schema: self.connect(*f)?,
                            })
                        })
                        .collect::<Result<_, DecodeError>>()?,
                )
            }
            Kind::Array(items) => ConnectType::Array(Box::new(self.connect(*items)?)),
            Kind::Map(values) => ConnectType::Map(
                Box::new(ConnectSchema::new(ConnectType::String)),
                Box::new(self.connect(*values)?),
            ),
            Kind::Union(branches) => {
                let others: Vec<usize> = branches
                    .iter()
                    .copied()
                    .filter(|b| self.nodes[*b].kind != Kind::Null)
                    .collect();
                return match others.as_slice() {
                    [one] if others.len() < branches.len() => {
                        let mut s = self.connect(*one)?;
                        s.optional = true;
                        Ok(s)
                    }
                    [one] => self.connect(*one),
                    _ => Err(malformed("an Avro union of more than null and one type")),
                };
            }
        };
        Ok(ConnectSchema {
            kind,
            optional: false,
            name,
            parameters,
            // Avro's binary encoding writes every field: a missing one can't occur.
            default: None,
        })
    }
}

fn full_name(
    o: &serde_json::Map<String, Value>,
    namespace: &str,
) -> Result<(String, String), DecodeError> {
    let name = o
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| malformed("a named Avro type without its name"))?;
    if name.contains('.') {
        let ns = name.rsplit_once('.').map_or("", |(n, _)| n).to_owned();
        return Ok((name.to_owned(), ns));
    }
    let ns = o
        .get("namespace")
        .and_then(Value::as_str)
        .unwrap_or(namespace)
        .to_owned();
    let full = if ns.is_empty() {
        name.to_owned()
    } else {
        format!("{ns}.{name}")
    };
    Ok((full, ns))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn optional(text: &str) -> bool {
        AvroSchema::parse(text).unwrap().connect().optional
    }

    #[test]
    fn a_union_with_null_is_optional() {
        for text in [r#"["null", "long"]"#, r#"["long", "null"]"#] {
            let s = AvroSchema::parse(text).unwrap();
            assert!(s.connect().optional, "{text}");
            assert_eq!(s.connect().kind, ConnectType::Int64, "{text}");
        }
        assert!(!optional(r#""long""#));
        // The null branch's index is the branch the datum names.
        let s = AvroSchema::parse(r#"["long", "null"]"#).unwrap();
        let mut r = Reader { bytes: &[2] };
        assert_eq!(s.datum(s.root, &mut r).unwrap(), Datum::Null);
        let mut r = Reader { bytes: &[0, 6] };
        assert_eq!(s.datum(s.root, &mut r).unwrap(), Datum::Int(3));
        assert!(AvroSchema::parse(r#"["int", "long"]"#).is_err());
    }

    #[test]
    fn named_types_resolve_in_their_namespace() {
        let text = r#"{"type": "record", "name": "Outer", "namespace": "a.b", "fields": [
            {"name": "x", "type": {"type": "record", "name": "Inner", "fields": [
                {"name": "n", "type": "int"}]}},
            {"name": "short", "type": "Inner"},
            {"name": "full", "type": "a.b.Inner"},
            {"name": "elsewhere", "type": {"type": "record", "name": "Other",
                "namespace": "c", "fields": [{"name": "i", "type": "a.b.Inner"}]}}
        ]}"#;
        let s = AvroSchema::parse(text).unwrap();
        let fields = s.connect().fields();
        assert_eq!(fields.len(), 4);
        assert_eq!(fields[1].schema, fields[0].schema);
        assert_eq!(fields[2].schema, fields[0].schema);
        assert_eq!(fields[0].schema.name.as_deref(), Some("a.b.Inner"));
        let ConnectType::Struct(other) = &fields[3].schema.kind else {
            panic!("a struct");
        };
        assert_eq!(other[0].schema, fields[0].schema);
        // The short name outside its namespace is not defined.
        let text = r#"{"type": "record", "name": "Outer", "namespace": "c", "fields": [
            {"name": "x", "type": {"type": "record", "name": "Inner", "namespace": "a",
                "fields": []}},
            {"name": "y", "type": "Inner"}]}"#;
        assert!(AvroSchema::parse(text).is_err());
    }

    #[test]
    fn framed_needs_the_magic_byte() {
        for bad in [&[1u8, 0, 0, 0, 5][..], &[0, 0, 0, 0][..]] {
            assert!(
                matches!(framed(bad), Err(DecodeError::Malformed(_))),
                "{bad:?}"
            );
        }
        assert_eq!(framed(&[0, 0, 0, 0, 5, 9]).unwrap(), (5, &[9u8][..]));
    }
}
