//! Avro messages in Confluent's wire format (`AvroConverter`): `0x00`, the writer schema's
//! 4-byte registry id, then the datum in Avro's binary encoding. The schema is the registry's
//! text; Confluent's `connect.*` properties carry Kafka Connect's types and Debezium's names.

use std::collections::{BTreeMap, HashMap};

use serde_json::Value;

use super::connect::{ConnectField, ConnectSchema, ConnectType, Datum};
use super::{
    ChangeMessage, DecodeError, DecodeOptions, MAX_SCHEMA_DEPTH, MAX_SCHEMA_NODES, Plans, Varint,
    malformed, message, too_deep, too_large, zigzag,
};

/// A writer schema from the registry, parsed.
#[derive(Debug, Clone, PartialEq)]
pub struct AvroSchema {
    nodes: Vec<Node>,
    root: usize,
    connect: ConnectSchema,
    /// The conversion plans of the messages read with it as their value's writer.
    plans: Plans,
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
        Self::parse_with(text, &[])
    }

    /// `text`, the registry's schema, with the schemas it references (`references`: each one's
    /// name and text, as the registry client's `references` reads them, transitively): their
    /// named types are defined before `text`'s, so `text` can use them. A reference may use
    /// another's types, in any order of the list.
    ///
    /// # Errors
    /// As [`Self::parse`]; and a reference that isn't an Avro schema, or uses a type no reference
    /// defines.
    pub fn parse_with(text: &str, references: &[(String, String)]) -> Result<Self, DecodeError> {
        let json = |what: &str, t: &str| -> Result<Value, DecodeError> {
            serde_json::from_str(t)
                .map_err(|e| DecodeError::Malformed(format!("{what} that isn't JSON: {e}")))
        };
        let mut p = Parser::default();
        let mut left = references
            .iter()
            .map(|(name, t)| {
                json(&format!("the Avro reference {name:?}"), t).map(|v| (name.as_str(), v))
            })
            .collect::<Result<Vec<_>, _>>()?;
        // Each pass defines the references whose types are all defined; one that fails is undone
        // and tried in the next pass, until a pass defines none. Then the error is a reference's
        // own (it is malformed) before one that only waits for a type no reference defined.
        while !left.is_empty() {
            let (mut own, mut waiting) = (None, None);
            let before = left.len();
            left.retain(|(name, v)| match p.attempt(v) {
                Ok(()) => false,
                Err((e, undefined)) => {
                    let slot = if undefined { &mut waiting } else { &mut own };
                    slot.get_or_insert_with(|| {
                        DecodeError::Malformed(format!("the Avro reference {name:?}: {e}"))
                    });
                    true
                }
            });
            if left.len() == before {
                return Err(own.or(waiting).expect("a reference failed"));
            }
        }
        let v = json("an Avro schema", text)?;
        let root = p.node(&v, "")?;
        let connect = p.connect(root, &mut Walk::default(), 1)?;
        Ok(Self {
            nodes: p.nodes,
            root,
            connect,
            plans: Plans::default(),
        })
    }

    /// The schema as Kafka Connect sees it.
    pub fn connect(&self) -> &ConnectSchema {
        &self.connect
    }

    fn datum(&self, at: usize, r: &mut Reader<'_>) -> Result<Datum, DecodeError> {
        Ok(match &self.nodes[at].kind {
            Kind::Null => Datum::Null,
            Kind::Boolean => match r.byte()? {
                0 => Datum::Bool(false),
                1 => Datum::Bool(true),
                _ => return Err(malformed("an Avro boolean that isn't 0 or 1")),
            },
            Kind::Int => {
                let v = r.long()?;
                i32::try_from(v).map_err(|_| malformed("an Avro int outside 32 bits"))?;
                Datum::Int(v)
            }
            Kind::Long => Datum::Int(r.long()?),
            Kind::Float => Datum::Float32(f32::from_le_bytes(r.take(4)?.try_into().expect("4"))),
            Kind::Double => Datum::Float64(f64::from_le_bytes(r.take(8)?.try_into().expect("8"))),
            Kind::Bytes => Datum::Bytes(r.bytes()?.to_vec()),
            Kind::Fixed(n) => Datum::Bytes(r.take(*n)?.to_vec()),
            Kind::String => Datum::String(r.string()?),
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
                    let key = r.string()?;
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
///
/// # Errors
/// [`DecodeError::Malformed`] for bytes without the magic byte `0` and a 4-byte id.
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
pub fn avro_message<'a>(
    key: Option<(&'a AvroSchema, &[u8])>,
    value: Option<(&'a AvroSchema, &[u8])>,
    opts: &DecodeOptions,
) -> Result<ChangeMessage, DecodeError> {
    let side = |s: Option<(&'a AvroSchema, &[u8])>| -> Result<_, DecodeError> {
        let Some((schema, bytes)) = s else {
            return Ok(None);
        };
        let (_, datum) = framed(bytes)?;
        let mut r = Reader { bytes: datum };
        let d = schema.datum(schema.root, &mut r)?;
        if !r.bytes.is_empty() {
            return Err(malformed("bytes after the Avro datum"));
        }
        Ok((d != Datum::Null).then_some((&schema.connect, d)))
    };
    let plans = value.map(|(schema, _)| &schema.plans);
    let key = side(key)?;
    let value = side(value)?;
    message(key, value, opts, plans)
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
        zigzag(&mut self.bytes).map_err(|e| match e {
            Varint::CutShort => malformed("an Avro datum cut short"),
            Varint::TooLong => malformed("an Avro varint past 64 bits"),
        })
    }

    fn string(&mut self) -> Result<String, DecodeError> {
        std::str::from_utf8(self.bytes()?)
            .map(str::to_owned)
            .map_err(|_| malformed("an Avro string that isn't UTF-8"))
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
            // Every item takes a byte, but a zero-width one (an empty record): a count past the
            // input left is refused, so a few bytes can't ask for an endless run.
            if u64::try_from(n).map_or(true, |n| n > self.bytes.len() as u64) {
                return Err(malformed("an Avro block with more items than bytes left"));
            }
            for _ in 0..n {
                item(self)?;
            }
        }
    }
}

/// A schema's expansion into Kafka Connect's: the records being expanded (one met again is a
/// recursion) and the types made so far.
#[derive(Default)]
struct Walk {
    visiting: Vec<usize>,
    nodes: usize,
}

#[derive(Default)]
struct Parser {
    nodes: Vec<Node>,
    named: HashMap<String, usize>,
    /// Each name defined, with what it named before: what [`Self::attempt`] undoes.
    defined: Vec<(String, Option<usize>)>,
    /// Whether the last failure was a name no type defines (set where it is refused).
    undefined: bool,
}

impl Parser {
    /// `v`'s named types defined, or, when it can't be read, nothing: what it defined before
    /// failing is undone. The error says whether it only uses a type not defined yet.
    fn attempt(&mut self, v: &Value) -> Result<(), (DecodeError, bool)> {
        let (nodes, defined) = (self.nodes.len(), self.defined.len());
        self.undefined = false;
        match self.node(v, "") {
            Ok(_) => Ok(()),
            Err(e) => {
                let undone: Vec<_> = self.defined.drain(defined..).rev().collect();
                for (name, was) in undone {
                    match was {
                        Some(at) => self.named.insert(name, at),
                        None => self.named.remove(&name),
                    };
                }
                self.nodes.truncate(nodes);
                Err((e, self.undefined))
            }
        }
    }

    /// `full` names node `at`.
    fn define(&mut self, full: String, at: usize) {
        let was = self.named.insert(full.clone(), at);
        self.defined.push((full, was));
    }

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
                // Only what `connect` reads: a record's nested `fields` stay out of every copy.
                let props: serde_json::Map<String, Value> = o
                    .iter()
                    .filter(|(k, _)| {
                        k.starts_with("connect.")
                            || matches!(k.as_str(), "logicalType" | "scale" | "precision")
                    })
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                match t.as_str() {
                    "record" | "error" => {
                        let (full, ns) = full_name(o, namespace)?;
                        // Reserve the name first, so a field can refer to it (`connect` then refuses the cycle).
                        let at = self.push(Kind::Record(full.clone(), vec![]), props);
                        self.define(full.clone(), at);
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
                            .map(|s| s.as_str().map(str::to_owned))
                            .collect::<Option<Vec<_>>>()
                            .ok_or_else(|| malformed("an Avro enum symbol that isn't a string"))?;
                        let at = self.push(Kind::Enum(symbols), props);
                        self.define(full, at);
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
                        self.define(full, at);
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
                        self.undefined = true;
                        DecodeError::Malformed(format!("an Avro type {name:?} not defined"))
                    });
            }
        };
        Ok(self.push(kind, props))
    }

    /// Node `at` as Kafka Connect's `AvroData` reads it, at level `depth` (the root's is 1; a
    /// union is no level of its own: its branch is the value's type).
    fn connect(
        &self,
        at: usize,
        walk: &mut Walk,
        depth: usize,
    ) -> Result<ConnectSchema, DecodeError> {
        if depth > MAX_SCHEMA_DEPTH {
            return Err(too_deep("an Avro"));
        }
        let node = &self.nodes[at];
        if !matches!(node.kind, Kind::Union(_)) {
            walk.nodes += 1;
            if walk.nodes > MAX_SCHEMA_NODES {
                return Err(too_large("an Avro"));
            }
        }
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
                if walk.visiting.contains(&at) {
                    return Err(malformed(
                        "a recursive Avro schema: Kafka Connect has no recursive types",
                    ));
                }
                walk.visiting.push(at);
                let fields = fields
                    .iter()
                    .map(|(n, f)| {
                        Ok(ConnectField {
                            name: n.clone(),
                            schema: self.connect(*f, walk, depth + 1)?,
                        })
                    })
                    .collect::<Result<_, DecodeError>>()?;
                walk.visiting.pop();
                ConnectType::Struct(fields)
            }
            Kind::Array(items) => {
                ConnectType::Array(Box::new(self.connect(*items, walk, depth + 1)?))
            }
            Kind::Map(values) => ConnectType::Map(
                Box::new(ConnectSchema::new(ConnectType::String)),
                Box::new(self.connect(*values, walk, depth + 1)?),
            ),
            Kind::Union(branches) => {
                let others: Vec<usize> = branches
                    .iter()
                    .copied()
                    .filter(|b| self.nodes[*b].kind != Kind::Null)
                    .collect();
                return match others.as_slice() {
                    [one] if others.len() < branches.len() => {
                        let mut s = self.connect(*one, walk, depth)?;
                        s.optional = true;
                        Ok(s)
                    }
                    [one] => self.connect(*one, walk, depth),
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
        // The enclosing namespace wins over a global type of the same short name.
        let text = r#"{"type": "record", "name": "Outer", "namespace": "a", "fields": [
            {"name": "g", "type": {"type": "record", "name": "T", "namespace": "",
                "fields": [{"name": "global", "type": "int"}]}},
            {"name": "n", "type": {"type": "record", "name": "T", "namespace": "a",
                "fields": [{"name": "nested", "type": "int"}]}},
            {"name": "short", "type": "T"}]}"#;
        let s = AvroSchema::parse(text).unwrap();
        let f = s.connect().fields();
        assert_eq!(f[2].schema, f[1].schema);
        assert_ne!(f[2].schema, f[0].schema);
    }

    /// A root that uses a named type of a reference reads it; a reference that uses another's
    /// type reads in either order of the list; without its references the root's type isn't
    /// defined, and a reference whose type no reference defines is refused, naming it.
    #[test]
    fn references_define_their_named_types_before_the_root() {
        let root = r#"{"type": "record", "name": "Envelope", "namespace": "shop", "fields": [
            {"name": "money", "type": "common.Money"},
            {"name": "kind", "type": ["null", "common.Kind"]}]}"#;
        let money = r#"{"type": "record", "name": "Money", "namespace": "common", "fields": [
            {"name": "amount", "type": "long"}, {"name": "unit", "type": "common.Unit"}]}"#;
        let unit = r#"{"type": "enum", "name": "Unit", "namespace": "common", "symbols": ["EUR"]}"#;
        let kind = r#"{"type": "enum", "name": "Kind", "namespace": "common", "symbols": ["A"]}"#;
        let r = |name: &str, text: &str| (name.to_owned(), text.to_owned());
        for refs in [
            vec![r("money", money), r("unit", unit), r("kind", kind)],
            vec![r("unit", unit), r("kind", kind), r("money", money)],
        ] {
            let s = AvroSchema::parse_with(root, &refs).unwrap();
            let fields = s.connect().fields();
            assert_eq!(fields[0].schema.name.as_deref(), Some("common.Money"));
            assert_eq!(
                fields[0].schema.fields()[1].schema.kind,
                ConnectType::String
            );
            assert!(fields[1].schema.optional);
            // The datum reads through the reference's types: amount 5, unit 0, kind 1 → index 0.
            let datum = s
                .datum(
                    s.root,
                    &mut Reader {
                        bytes: &[10, 0, 2, 0],
                    },
                )
                .unwrap();
            assert_eq!(
                datum,
                Datum::Struct(vec![
                    Datum::Struct(vec![Datum::Int(5), Datum::String("EUR".into())]),
                    Datum::String("A".into()),
                ])
            );
        }
        assert_eq!(
            AvroSchema::parse(root).unwrap_err(),
            DecodeError::Malformed("an Avro type \"common.Money\" not defined".into())
        );
        assert_eq!(
            AvroSchema::parse_with(root, &[r("money", money), r("kind", kind)]).unwrap_err(),
            DecodeError::Malformed(
                "the Avro reference \"money\": an Avro type \"common.Unit\" not defined".into()
            )
        );
    }

    /// A reference that uses a malformed one is refused with the malformed one's own error, not
    /// with the type it waits for.
    #[test]
    fn a_reference_s_own_error_is_reported_before_a_type_it_waits_for() {
        let root = r#"{"type": "record", "name": "R", "fields": [{"name": "a", "type": "A"}]}"#;
        let a = r#"{"type": "record", "name": "A", "fields": [{"name": "b", "type": "B"}]}"#;
        let b = r#"{"type": "record", "name": "B"}"#;
        let r = |name: &str, text: &str| (name.to_owned(), text.to_owned());
        for refs in [vec![r("a", a), r("b", b)], vec![r("b", b), r("a", a)]] {
            assert_eq!(
                AvroSchema::parse_with(root, &refs).unwrap_err(),
                DecodeError::Malformed(
                    "the Avro reference \"b\": an Avro record without fields".into()
                )
            );
        }
    }

    #[test]
    fn a_recursive_record_is_refused() {
        let text = r#"{"type":"record","name":"N","fields":[{"name":"next","type":["null","N"]}]}"#;
        assert_eq!(
            AvroSchema::parse(text).unwrap_err(),
            DecodeError::Malformed(
                "a recursive Avro schema: Kafka Connect has no recursive types".into()
            )
        );
    }

    /// A root record whose fields define records `R<n>`..`R0` in turn, each `R<i>` holding
    /// `fields` fields of `R<i+1>` (the last an `int`): named types reused, the JSON shallow.
    fn chain(n: usize, fields: usize) -> String {
        let mut defs = vec![format!(
            r#"{{"name":"d{n}","type":{{"type":"record","name":"R{n}","fields":[{{"name":"x","type":"int"}}]}}}}"#
        )];
        for i in (0..n).rev() {
            let fs: Vec<String> = (0..fields)
                .map(|f| format!(r#"{{"name":"f{f}","type":"R{}"}}"#, i + 1))
                .collect();
            defs.push(format!(
                r#"{{"name":"d{i}","type":{{"type":"record","name":"R{i}","fields":[{}]}}}}"#,
                fs.join(",")
            ));
        }
        format!(
            r#"{{"type":"record","name":"Root","fields":[{}]}}"#,
            defs.join(",")
        )
    }

    /// A small text can stand for an exponential tree (each record two fields of the next, 40
    /// levels: 2^40 types) or a deep one: each is refused, quickly.
    #[test]
    fn a_schema_past_its_bounds_is_refused() {
        let started = std::time::Instant::now();
        assert_eq!(
            AvroSchema::parse(&chain(40, 2)).unwrap_err(),
            DecodeError::Malformed(
                "an Avro schema that expands to more than 100000 Kafka Connect types".into()
            )
        );
        let deep = DecodeError::Malformed(
            "an Avro schema whose types nest more than 64 levels deep".into(),
        );
        assert_eq!(AvroSchema::parse(&chain(1_000, 1)).unwrap_err(), deep);
        // 64 levels read: the root, 62 records and the last's `int`; one more doesn't.
        assert!(AvroSchema::parse(&chain(61, 1)).is_ok());
        assert_eq!(AvroSchema::parse(&chain(62, 1)).unwrap_err(), deep);
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
    }

    #[test]
    fn a_datum_with_trailing_bytes_is_refused() {
        let s = AvroSchema::parse(r#""long""#).unwrap();
        let ok = avro_message(
            None,
            Some((&s, &[0, 0, 0, 0, 1, 2])),
            &DecodeOptions::default(),
        );
        // A long isn't a change event, but the datum itself is read first.
        assert!(matches!(ok, Err(DecodeError::Malformed(m)) if m.contains("change event")));
        let err = avro_message(
            None,
            Some((&s, &[0, 0, 0, 0, 1, 2, 0xFF])),
            &DecodeOptions::default(),
        );
        assert!(
            matches!(err, Err(DecodeError::Malformed(m)) if m.contains("after the Avro datum"))
        );
    }

    #[test]
    fn hostile_input_is_bounded_or_refused() {
        // An array of empty records claiming 2^61 items in ten bytes.
        let s = AvroSchema::parse(
            r#"{"type":"array","items":{"type":"record","name":"E","fields":[]}}"#,
        )
        .unwrap();
        let mut r = Reader {
            bytes: &[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01],
        };
        assert!(s.datum(s.root, &mut r).is_err());
        // A tenth varint byte past 1, an int past 32 bits, a boolean of 2.
        let mut r = Reader {
            bytes: &[0xFF; 9].iter().chain(&[2]).copied().collect::<Vec<_>>(),
        };
        assert!(r.long().is_err());
        let long = AvroSchema::parse(r#""int""#).unwrap();
        let mut r = Reader {
            bytes: &[0x80, 0x80, 0x80, 0x80, 0x20],
        }; // 2^32
        assert!(long.datum(long.root, &mut r).is_err());
        let b = AvroSchema::parse(r#""boolean""#).unwrap();
        assert!(b.datum(b.root, &mut Reader { bytes: &[2] }).is_err());
        // Enum symbols must be strings.
        assert!(AvroSchema::parse(r#"{"type":"enum","name":"E","symbols":["a",1]}"#).is_err());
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
