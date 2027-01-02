//! [`KafkaDecoder`]: a topic's messages read as its table's changes, in `source.kafka.encoding`
//! and `source.kafka.envelope` (D-M21c.1–D-M21c.5, D-M21c.9).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use data_avalanche_codec::decode::{
    AvroSchema, Body, ChangeMessage, ConnectSchema, ConnectType, DecodeError, DecodeOptions,
    Envelope, ProtobufSchema, avro_message, framed, json_key_schema, json_message, key_fields,
    protobuf_message, row_columns,
};
use data_avalanche_core::{
    ColumnSchema, ColumnValue, HaltReason, LogicalType, Op, SourceError, TableRef, TableSchema,
};
use data_avalanche_kafka::{
    RegisteredSchema, RegistryConfig, RegistryError, SchemaRegistry, SchemaType, SubjectStrategy,
};

use crate::decode::{DecodeFailure, Decoded, Decoder, Newest, RawMessage, Reading};

/// How a topic's messages are encoded.
#[derive(Debug, Clone)]
pub enum Encoding {
    /// `JsonConverter` with `schemas.enable`: each message carries its schemas.
    Json,
    /// Confluent's `AvroConverter`: each message names its writer's schema in the registry.
    Avro(RegistryConfig),
    /// Confluent's `ProtobufConverter`: each message names its writer's schema in the registry,
    /// and which of the schema's messages it is.
    Protobuf(RegistryConfig),
}

/// What a [`KafkaDecoder`] is built from.
#[derive(Debug, Clone)]
pub struct DecoderConfig {
    pub encoding: Encoding,
    /// The pipeline's options; each table's `column_types` come from [`Self::column_types`].
    pub options: DecodeOptions,
    /// `tables.primary_key`, by `schema.table`.
    pub primary_key: BTreeMap<String, Vec<String>>,
    /// `tables.column_type_overrides`, by `schema.table.column`.
    pub column_types: BTreeMap<String, LogicalType>,
    /// A table without an identifier is read keyless (a changelog pipeline); else it halts
    /// (`NO_IDENTIFIER`).
    pub keyless: bool,
}

/// A registry schema, parsed.
#[derive(Debug)]
enum Parsed {
    Avro(AvroSchema),
    Protobuf(ProtobufSchema),
}

impl Parsed {
    /// The schema as Kafka Connect sees it: a Protobuf file's first message (the one
    /// `ProtobufConverter` writes, naming it with the indexes `[0]`). One Kafka Connect can't
    /// read halts the table with the reason it was refused.
    fn connect(&self) -> Result<ConnectSchema, DecodeFailure> {
        match self {
            Self::Avro(a) => Ok(a.connect().clone()),
            Self::Protobuf(p) => p.connect(0).ok_or_else(|| {
                halt(p.refusal(0).cloned().unwrap_or_else(|| {
                    DecodeError::Malformed("a Protobuf schema without a message".into())
                }))
            }),
        }
    }
}

/// A registry schema id's schema parsed, or why it doesn't parse: an id's schema never changes, so
/// neither is asked again. What the registry itself refuses isn't kept: an id it doesn't
/// hold yet (a replica behind), or credentials since repaired, would else stay refused, for every
/// table, until the pipeline starts again.
type ById = HashMap<u32, Result<Arc<Parsed>, HaltReason>>;

/// A table's options ([`KafkaDecoder::options`]).
#[derive(Debug)]
struct TableOptions {
    /// Whether `tables.primary_key` names the table's identifier: the scalar key is fixed then.
    configured: bool,
    options: Arc<DecodeOptions>,
}

/// The source's [`Decoder`].
#[derive(Debug)]
pub struct KafkaDecoder {
    config: DecoderConfig,
    /// The encoding's registry (`None` for JSON).
    registry: Option<SchemaRegistry>,
    /// The registry's schemas parsed, or refused, by id.
    parsed: Mutex<ById>,
    /// Each table's options: the pipeline's, with the table's column overrides and scalar key.
    options: Mutex<HashMap<TableRef, TableOptions>>,
}

impl KafkaDecoder {
    /// # Errors
    /// [`SourceError::Permanent`] for a registry client that can't be built.
    pub fn new(config: DecoderConfig) -> Result<Self, SourceError> {
        let registry = match &config.encoding {
            Encoding::Json => None,
            Encoding::Avro(r) | Encoding::Protobuf(r) => {
                Some(SchemaRegistry::new(r).map_err(|e| SourceError::Permanent(e.to_string()))?)
            }
        };
        Ok(Self {
            config,
            registry,
            parsed: Mutex::new(HashMap::new()),
            options: Mutex::new(HashMap::new()),
        })
    }

    fn cache(&self) -> MutexGuard<'_, ById> {
        self.parsed.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Registry id `id` kept: its schema parsed, or its refusal (a halt); `None` when not kept.
    fn kept(&self, id: u32) -> Option<Result<Arc<Parsed>, DecodeFailure>> {
        self.cache().get(&id).map(|p| match p {
            Ok(p) => Ok(Arc::clone(p)),
            Err(reason) => Err(DecodeFailure::Halt(reason.clone())),
        })
    }

    /// The parsed schema of registry id `id`.
    async fn parsed(
        &self,
        registry: &SchemaRegistry,
        id: u32,
    ) -> Result<Arc<Parsed>, DecodeFailure> {
        if let Some(p) = self.kept(id) {
            return p;
        }
        let s = registry.schema(id).await.map_err(registry_failure)?;
        self.parse_new(registry, &s).await
    }

    /// `s` parsed (once: kept by its id).
    async fn parse(
        &self,
        registry: &SchemaRegistry,
        s: &RegisteredSchema,
    ) -> Result<Arc<Parsed>, DecodeFailure> {
        if let Some(p) = self.kept(s.id) {
            return p;
        }
        self.parse_new(registry, s).await
    }

    /// `s`, not kept yet, parsed and kept by its id, or its refusal kept. A schema is parsed
    /// with the schemas it references, read from the registry: a Protobuf file's imports, an
    /// Avro schema's named types.
    async fn parse_new(
        &self,
        registry: &SchemaRegistry,
        s: &RegisteredSchema,
    ) -> Result<Arc<Parsed>, DecodeFailure> {
        let references = registry.references(s).await.map_err(registry_failure)?;
        let parsed = match (&self.config.encoding, s.kind) {
            (Encoding::Avro(_), SchemaType::Avro) => {
                AvroSchema::parse_with(&s.text, &references).map(Parsed::Avro)
            }
            (Encoding::Protobuf(_), SchemaType::Protobuf) => {
                ProtobufSchema::parse(&s.text, &references).map(Parsed::Protobuf)
            }
            (_, kind) => Err(DecodeError::Malformed(format!(
                "schema id {} is a {kind:?} schema, which source.kafka.encoding doesn't read",
                s.id
            ))),
        };
        let parsed = parsed.map(Arc::new).map_err(refusal);
        self.cache().insert(s.id, parsed.clone());
        parsed.map_err(DecodeFailure::Halt)
    }

    /// `table`'s options: the pipeline's, with its `column_type_overrides` by column name, and
    /// its scalar key: its identifier's column when that is one, `tables.primary_key`'s, else
    /// `identifier`'s (the resolved one; none at start).
    fn options(&self, table: &TableRef, identifier: &[String]) -> Arc<DecodeOptions> {
        let mut all = self.options.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(o) = all.get_mut(table) {
            if !o.configured && o.options.scalar_key.as_deref() != one_name(identifier) {
                let mut options = (*o.options).clone();
                options.scalar_key = one_name(identifier).map(str::to_owned);
                o.options = Arc::new(options);
            }
            return Arc::clone(&o.options);
        }
        let prefix = format!("{}.{}.", table.schema, table.name);
        let mut options = self.config.options.clone();
        options.column_types = self
            .config
            .column_types
            .iter()
            .filter_map(|(k, l)| k.strip_prefix(&prefix).map(|c| (c.to_owned(), l.clone())))
            .collect();
        let configured = self.configured_key(table);
        options.scalar_key =
            one_name(configured.map_or(identifier, Vec::as_slice)).map(str::to_owned);
        let options = Arc::new(options);
        all.insert(
            table.clone(),
            TableOptions {
                configured: configured.is_some(),
                options: Arc::clone(&options),
            },
        );
        options
    }

    /// `m` read with its writer's schemas. A registry writer's messages share their columns: the
    /// same `Arc` while the writer is (the codec's plans), which the stream compares by pointer
    /// first. `identifier` is the table's resolved identifier (none at start), which names a
    /// scalar key's column.
    async fn read(
        &self,
        table: &TableRef,
        identifier: &[String],
        m: &RawMessage<'_>,
    ) -> Result<ChangeMessage, DecodeFailure> {
        let opts = self.options(table, identifier);
        let Some(registry) = &self.registry else {
            return json_message(m.key, m.value, &opts).map_err(halt);
        };
        let key = match m.key {
            Some(k) => Some((self.framed(registry, k).await?.1, k)),
            None => None,
        };
        let value = match m.value {
            Some(v) => Some((self.framed(registry, v).await?.1, v)),
            None => None,
        };
        let (key, value) = (key.as_ref(), value.as_ref());
        match &self.config.encoding {
            Encoding::Protobuf(_) => {
                protobuf_message(side(key, protobuf)?, side(value, protobuf)?, &opts)
            }
            _ => avro_message(side(key, avro)?, side(value, avro)?, &opts),
        }
        .map_err(halt)
    }

    /// The schema id a framed side of a message names, and that schema parsed.
    async fn framed(
        &self,
        registry: &SchemaRegistry,
        bytes: &[u8],
    ) -> Result<(u32, Arc<Parsed>), DecodeFailure> {
        let (id, _) = framed(bytes).map_err(halt)?;
        Ok((id, self.parsed(registry, id).await?))
    }

    /// `table`'s `tables.primary_key`.
    fn configured_key(&self, table: &TableRef) -> Option<&Vec<String>> {
        self.config
            .primary_key
            .get(&format!("{}.{}", table.schema, table.name))
    }

    /// The table's identifier: its `tables.primary_key`, else its key schema's fields.
    fn identifier(
        &self,
        table: &TableRef,
        key: Option<Vec<String>>,
    ) -> Result<Vec<String>, HaltReason> {
        let identifier = self
            .configured_key(table)
            .cloned()
            .or(key)
            .unwrap_or_default();
        if identifier.is_empty() && !self.config.keyless {
            return Err(HaltReason::NoIdentifier);
        }
        Ok(identifier)
    }

    /// The fields of the registry's latest key schema of `topic`; `None` without one.
    async fn registered_key(
        &self,
        registry: &SchemaRegistry,
        topic: &str,
    ) -> Result<Option<Vec<String>>, DecodeFailure> {
        let (_, subject) = subjects(registry.strategy(), self.config.options.envelope, topic);
        let Some(s) = registry.latest(&subject).await.map_err(registry_failure)? else {
            return Ok(None);
        };
        Ok(Some(key_fields(
            &self.parse(registry, &s).await?.connect()?,
        )))
    }

    /// The registry's latest value schema of `topic` as the table's columns; `None` without
    /// one.
    async fn registered_columns(
        &self,
        registry: &SchemaRegistry,
        table: &TableRef,
        topic: &str,
    ) -> Result<Option<Vec<ColumnSchema>>, DecodeFailure> {
        let (subject, _) = subjects(registry.strategy(), self.config.options.envelope, topic);
        let Some(value) = registry.latest(&subject).await.map_err(registry_failure)? else {
            return Ok(None);
        };
        let schema = self.parse(registry, &value).await?.connect()?;
        let columns = row_columns(&schema, &self.options(table, &[])).map_err(halt)?;
        Ok(Some(columns))
    }

    /// The schema of a message's key `k`, its value and its envelope unread; `None` for a null.
    async fn key_schema(&self, k: &[u8]) -> Result<Option<ConnectSchema>, DecodeFailure> {
        let Some(registry) = &self.registry else {
            return json_key_schema(k).map_err(halt);
        };
        let (_, p) = self.framed(registry, k).await?;
        match &*p {
            Parsed::Avro(a) => Ok(Some(a.connect().clone())),
            Parsed::Protobuf(s) => s.framed_connect(k).cloned().map(Some).map_err(halt),
        }
    }

    /// The key schema's fields the table's identifier comes from when `tables.primary_key`
    /// doesn't name it (`None` then, unasked): `message_key`, the newest message's, else the
    /// newest keyed message's, else (a registry) the latest key subject's. A scalar key names no
    /// fields: `None`.
    async fn key(
        &self,
        table: &TableRef,
        topic: &str,
        message_key: Option<Vec<String>>,
        keyed: Option<RawMessage<'_>>,
    ) -> Result<Option<Vec<String>>, DecodeFailure> {
        if self.configured_key(table).is_some() {
            return Ok(None);
        }
        if message_key.is_some() {
            return Ok(message_key);
        }
        // Its key's schema alone: the value may be another writer's, or none (a tombstone, which
        // an upsert topic reads as a delete of its key's columns, unknown yet).
        if let Some(k) = keyed.and_then(|m| m.key)
            && let Some(schema) = self.key_schema(k).await?
        {
            return Ok(matches!(schema.kind, ConnectType::Struct(_)).then(|| key_fields(&schema)));
        }
        match &self.registry {
            Some(registry) => self.registered_key(registry, topic).await,
            None => Ok(None),
        }
    }
}

/// The `(value, key)` subjects of `topic`'s schemas under `strategy` (D-M21c.5): the record
/// names are `<topic>.Envelope` for `debezium` and `<topic>.Value` for `upsert`, the key's
/// `<topic>.Key`.
fn subjects(strategy: SubjectStrategy, envelope: Envelope, topic: &str) -> (String, String) {
    let value = match envelope {
        Envelope::Debezium => format!("{topic}.Envelope"),
        Envelope::Upsert => format!("{topic}.Value"),
    };
    (
        strategy.subject(topic, &value, false),
        strategy.subject(topic, &format!("{topic}.Key"), true),
    )
}

fn avro(p: &Parsed) -> Option<&AvroSchema> {
    match p {
        Parsed::Avro(a) => Some(a),
        Parsed::Protobuf(_) => None,
    }
}

fn protobuf(p: &Parsed) -> Option<&ProtobufSchema> {
    match p {
        Parsed::Protobuf(s) => Some(s),
        Parsed::Avro(_) => None,
    }
}

/// A side of a message in the encoding `of` reads: its writer's schema and its bytes. Every
/// schema kept is the encoding's (`parse_new` refuses another), so `of` finds it.
fn side<'a, T>(
    side: Option<&'a (Arc<Parsed>, &'a [u8])>,
    of: fn(&Parsed) -> Option<&T>,
) -> Result<Option<(&'a T, &'a [u8])>, DecodeFailure> {
    side.map(|(p, b)| {
        of(p).map(|s| (s, *b)).ok_or_else(|| {
            halt(DecodeError::Malformed(
                "a schema of another encoding than source.kafka.encoding".into(),
            ))
        })
    })
    .transpose()
}

/// `name` when `key` is that one column.
fn one_name(key: &[String]) -> Option<&str> {
    match key {
        [one] => Some(one),
        _ => None,
    }
}

/// A change whose image holds a null in an identifier column (the after-image; a delete's
/// before-image) halts its table `NULL_IDENTIFIER`, the buffers' own code: its key would merge
/// with another's, or none. Any encoding can carry one (a Protobuf decimal under the
/// converter's default `optional.for.nullables=false` reads as null).
fn null_identifier(schema: &TableSchema, decoded: &Decoded) -> Result<(), HaltReason> {
    let Decoded::Change {
        op, before, after, ..
    } = decoded
    else {
        return Ok(());
    };
    let image = if *op == Op::Delete { before } else { after };
    let Some(row) = image else {
        return Ok(());
    };
    match schema
        .identifier()
        .iter()
        .find(|c| row.get(c) == Some(&ColumnValue::Null))
    {
        Some(column) => Err(HaltReason::NullIdentifier {
            column: column.clone(),
        }),
        None => Ok(()),
    }
}

/// A message that can't be read halts its table.
fn halt(e: DecodeError) -> DecodeFailure {
    DecodeFailure::Halt(refusal(e))
}

fn refusal(e: DecodeError) -> HaltReason {
    match e {
        DecodeError::Malformed(reason) => HaltReason::NotReplicable {
            reason: format!("a message can't be read: {reason}"),
        },
        DecodeError::Value { column, detail } => HaltReason::SchemaMismatch { column, detail },
        DecodeError::Overflow { column } => HaltReason::NumericOverflow { column },
    }
}

/// A registry that can't answer now ends the stream (it reopens from the durable position); one
/// that refuses halts the table. The text is the error's own, which names the registry.
fn registry_failure(e: RegistryError) -> DecodeFailure {
    if e.is_transient() {
        DecodeFailure::Retry(SourceError::Transient(e.to_string()))
    } else {
        DecodeFailure::Halt(HaltReason::NotReplicable {
            reason: e.to_string(),
        })
    }
}

/// A failure at schema resolution: a halt is the table's, a retry the start's.
fn source_error(table: &TableRef, f: DecodeFailure) -> SourceError {
    match f {
        DecodeFailure::Retry(e) => e,
        DecodeFailure::Halt(reason) => SourceError::TableHalt {
            table: table.clone(),
            reason,
        },
    }
}

#[async_trait]
impl Decoder for KafkaDecoder {
    async fn schema(
        &self,
        table: &TableRef,
        topic: &str,
        newest: Newest<'_>,
    ) -> Result<Option<TableSchema>, SourceError> {
        let failed = |f| source_error(table, f);
        let from_message = match newest.value {
            Some(m) => {
                let read = self.read(table, &[], &m).await.map_err(failed)?;
                read.columns.map(|c| (c.to_vec(), read.key))
            }
            None => None,
        };
        let (columns, message_key) = match (from_message, &self.registry) {
            (Some(read), _) => read,
            (None, Some(registry)) => match self
                .registered_columns(registry, table, topic)
                .await
                .map_err(failed)?
            {
                Some(columns) => (columns, None),
                None => return Ok(None),
            },
            (None, None) => return Ok(None),
        };
        let key = self
            .key(table, topic, message_key, newest.keyed)
            .await
            .map_err(failed)?;
        let halted = |reason| SourceError::TableHalt {
            table: table.clone(),
            reason,
        };
        let identifier = self.identifier(table, key).map_err(halted)?;
        TableSchema::new(table.clone(), columns, identifier)
            .map(Some)
            .map_err(halted)
    }

    async fn decode(
        &self,
        schema: &TableSchema,
        message: &RawMessage<'_>,
    ) -> Result<Reading, DecodeFailure> {
        let read = self
            .read(schema.table(), schema.identifier(), message)
            .await?;
        let decoded = match read.body {
            Body::Change { op, before, after } => Decoded::Change {
                op,
                before,
                after,
                commit_ts_micros: read.commit_ts_micros,
            },
            Body::Truncate => Decoded::Truncate {
                commit_ts_micros: read.commit_ts_micros,
            },
            Body::Tombstone => Decoded::Skip,
        };
        null_identifier(schema, &decoded).map_err(DecodeFailure::Halt)?;
        Ok(Reading {
            decoded,
            columns: read.columns,
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use data_avalanche_core::ColumnValueType;

    use super::*;

    fn decoder(encoding: Encoding, keyless: bool, primary_key: &[(&str, &[&str])]) -> KafkaDecoder {
        KafkaDecoder::new(DecoderConfig {
            encoding,
            options: DecodeOptions::default(),
            primary_key: primary_key
                .iter()
                .map(|(t, k)| ((*t).to_owned(), k.iter().map(|c| (*c).to_owned()).collect()))
                .collect(),
            column_types: BTreeMap::new(),
            keyless,
        })
        .unwrap()
    }

    fn raw<'a>(key: Option<&'a [u8]>, value: &'a [u8]) -> RawMessage<'a> {
        RawMessage {
            topic: "dbz.public.orders",
            partition: 0,
            offset: 0,
            timestamp_ms: Some(0),
            key,
            value: Some(value),
        }
    }

    /// A Protobuf decoder whose registry holds `text` as schema id 5 (kept as parsed, so no
    /// registry is asked), reading upsert topics.
    fn protobuf_decoder(text: &str) -> KafkaDecoder {
        let mut config = DecoderConfig {
            encoding: Encoding::Protobuf(RegistryConfig::new("http://127.0.0.1:9")),
            options: DecodeOptions::default(),
            primary_key: BTreeMap::new(),
            column_types: BTreeMap::new(),
            keyless: true,
        };
        config.options.envelope = Envelope::Upsert;
        let d = KafkaDecoder::new(config).unwrap();
        let schema = ProtobufSchema::parse(text, &[]).unwrap();
        d.cache().insert(5, Ok(Arc::new(Parsed::Protobuf(schema))));
        d
    }

    fn orders() -> TableSchema {
        TableSchema::new(
            TableRef::new("public", "orders"),
            vec![ColumnSchema::new("id", ColumnValueType::Int64, "int64").not_null()],
            vec!["id".into()],
        )
        .unwrap()
    }

    /// Two messages of one Protobuf schema id, its file's first and second: each read with its
    /// own columns, kept apart.
    #[tokio::test]
    async fn the_columns_are_the_messages_of_a_schema_id() {
        let d = protobuf_decoder(
            "syntax = \"proto3\"; message A { int64 id = 1; string x = 2; } message B { int64 id = 1; int32 y = 2; }",
        );
        let schema = orders();
        let names = |r: &Reading| {
            r.columns
                .as_deref()
                .unwrap()
                .iter()
                .map(|c| c.name.clone())
                .collect::<Vec<_>>()
        };
        // id 5, the indexes `[0]` (one `0x00`) or `[1]` (count 1, index 1: `0x02 0x02`).
        let a = [0u8, 0, 0, 0, 5, 0, 0x08, 0x01];
        let b = [0u8, 0, 0, 0, 5, 2, 2, 0x08, 0x02];
        for _ in 0..2 {
            let ra = d.decode(&schema, &raw(None, &a)).await.unwrap();
            let rb = d.decode(&schema, &raw(None, &b)).await.unwrap();
            assert_eq!(names(&ra), ["id", "x"]);
            assert_eq!(names(&rb), ["id", "y"]);
        }
    }

    /// A message of a Protobuf message Kafka Connect can't read (here a recursive one, unused
    /// by the file's first) halts its table, the text naming why.
    #[tokio::test]
    async fn a_message_connect_can_t_read_halts_its_table() {
        let d = protobuf_decoder(
            "syntax = \"proto3\"; message A { int64 id = 1; } message N { int64 id = 1; N next = 2; }",
        );
        let schema = orders();
        assert!(
            d.decode(&schema, &raw(None, &[0, 0, 0, 0, 5, 0, 0x08, 0x01]))
                .await
                .is_ok()
        );
        match d.decode(&schema, &raw(None, &[0, 0, 0, 0, 5, 2, 2])).await {
            Err(DecodeFailure::Halt(HaltReason::NotReplicable { reason })) => assert_eq!(
                reason,
                "a message can't be read: the Protobuf message N: a recursive Protobuf message: \
                 Kafka Connect has no recursive types"
            ),
            other => panic!("{other:?}"),
        }
    }

    /// At start, a registered Protobuf schema whose first message Kafka Connect can't read
    /// halts the table with the reason.
    #[test]
    fn a_first_message_connect_can_t_read_halts_with_its_reason() {
        let p = Parsed::Protobuf(
            ProtobufSchema::parse("syntax = \"proto3\"; message N { N next = 1; }", &[]).unwrap(),
        );
        match p.connect() {
            Err(DecodeFailure::Halt(HaltReason::NotReplicable { reason })) => assert_eq!(
                reason,
                "a message can't be read: the Protobuf message N: a recursive Protobuf message: \
                 Kafka Connect has no recursive types"
            ),
            other => panic!("{other:?}"),
        }
    }

    /// A registry that can't answer now is a retry, not a halt: the stream reopens later.
    #[tokio::test]
    async fn a_registry_that_doesn_t_answer_is_a_retry() {
        let d = decoder(
            Encoding::Avro(RegistryConfig::new("http://127.0.0.1:9")),
            false,
            &[],
        );
        let table = TableRef::new("public", "orders");
        let schema = TableSchema::new(
            table,
            vec![ColumnSchema::new("id", ColumnValueType::Int64, "int64").not_null()],
            vec!["id".into()],
        )
        .unwrap();
        // Confluent's framing: the magic byte, schema id 1, then the body.
        let framed = [0u8, 0, 0, 0, 1, 2];
        match d.decode(&schema, &raw(None, &framed)).await {
            Err(DecodeFailure::Retry(SourceError::Transient(why))) => {
                assert!(why.starts_with("the schema registry"), "{why}");
            }
            other => panic!("{other:?}"),
        }
    }

    async fn schema_of(
        table: &TableRef,
        value: &str,
        d: &KafkaDecoder,
    ) -> Result<Option<TableSchema>, SourceError> {
        let newest = Newest {
            value: Some(raw(None, value.as_bytes())),
            keyed: None,
        };
        d.schema(table, "dbz.public.orders", newest).await
    }

    /// Without a key schema a table has no identifier: a mirror pipeline's halts, a changelog
    /// pipeline's is read keyless, and `tables.primary_key` gives one.
    #[tokio::test]
    async fn a_keyless_topic_needs_a_key_or_a_changelog() {
        let value = json!({
            "schema": {"type": "struct", "optional": false, "name": "dbz.public.orders.Envelope", "fields": [
                {"type": "struct", "optional": true, "field": "after", "name": "dbz.public.orders.Value", "fields": [
                    {"type": "int64", "optional": false, "field": "id"},
                ]},
                {"type": "string", "optional": false, "field": "op"},
            ]},
            "payload": {"after": {"id": 1}, "op": "c"},
        })
        .to_string();
        let table = TableRef::new("public", "orders");
        match schema_of(&table, &value, &decoder(Encoding::Json, false, &[])).await {
            Err(SourceError::TableHalt {
                table: t,
                reason: HaltReason::NoIdentifier,
            }) => assert_eq!(t, table),
            other => panic!("{other:?}"),
        }
        let keyless = schema_of(&table, &value, &decoder(Encoding::Json, true, &[]))
            .await
            .unwrap()
            .unwrap();
        assert!(keyless.identifier().is_empty());
        let keyed = schema_of(
            &table,
            &value,
            &decoder(Encoding::Json, false, &[("public.orders", &["id"])]),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(keyed.identifier(), ["id"]);
    }

    /// A table's key comes from its newest message, unless `tables.primary_key` names it: with
    /// writers of different key schemas only the entry keeps the key the same at every start.
    #[tokio::test]
    async fn a_configured_key_wins_over_the_newest_message_s() {
        let field = |name: &str| json!({"type": "int64", "optional": false, "field": name});
        let value = json!({
            "schema": {"type": "struct", "optional": false, "name": "dbz.public.orders.Envelope", "fields": [
                {"type": "struct", "optional": true, "field": "after", "name": "dbz.public.orders.Value",
                 "fields": [field("id"), field("region")]},
                {"type": "string", "optional": false, "field": "op"},
            ]},
            "payload": {"after": {"id": 1, "region": 2}, "op": "c"},
        })
        .to_string();
        let key = json!({
            "schema": {"type": "struct", "optional": false, "name": "dbz.public.orders.Key",
                       "fields": [field("id"), field("region")]},
            "payload": {"id": 1, "region": 2},
        })
        .to_string();
        let table = TableRef::new("public", "orders");
        for (configured, want) in [
            (&[][..], &["id", "region"][..]),
            (&[("public.orders", &["id"][..])][..], &["id"][..]),
        ] {
            let newest = Newest {
                value: Some(raw(Some(key.as_bytes()), value.as_bytes())),
                keyed: None,
            };
            let schema = decoder(Encoding::Json, false, configured)
                .schema(&table, "dbz.public.orders", newest)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(schema.identifier(), want);
        }
    }

    fn upsert_decoder(
        encoding: Encoding,
        keyless: bool,
        primary_key: &[(&str, &[&str])],
    ) -> KafkaDecoder {
        let mut d = decoder(encoding, keyless, primary_key);
        d.config.options.envelope = Envelope::Upsert;
        d
    }

    fn message<'a>(key: Option<&'a [u8]>, value: Option<&'a [u8]>) -> RawMessage<'a> {
        RawMessage {
            key,
            value,
            ..raw(None, b"")
        }
    }

    /// An upsert topic keyed by a scalar (`ExtractField$Key`): the key names no field, so without
    /// `tables.primary_key` a mirror's table has no identifier and a changelog's is keyless (the
    /// newest keyed message, a tombstone, read for its key's schema alone); with it, the rows
    /// stream as upserts and a tombstone as a delete of that column. A table whose resolved
    /// identifier is one column reads a scalar-keyed tombstone the same way.
    #[tokio::test]
    async fn a_scalar_keyed_upsert_topic_takes_its_column_from_the_identifier() {
        let key = json!({"schema": {"type": "int64", "optional": false}, "payload": 1}).to_string();
        let value = json!({
            "schema": {"type": "struct", "optional": false, "name": "dbz.public.orders.Value", "fields": [
                {"type": "int64", "optional": false, "field": "id"},
                {"type": "string", "optional": true, "field": "v"},
            ]},
            "payload": {"id": 1, "v": "a"},
        })
        .to_string();
        let (key, value) = (key.as_bytes(), value.as_bytes());
        let table = TableRef::new("public", "orders");
        let schema = |d: KafkaDecoder| {
            let table = table.clone();
            async move {
                let newest = Newest {
                    value: Some(message(Some(key), Some(value))),
                    keyed: Some(message(Some(key), None)),
                };
                let s = d.schema(&table, "dbz.public.orders", newest).await;
                (d, s)
            }
        };
        let (_, mirror) = schema(upsert_decoder(Encoding::Json, false, &[])).await;
        assert!(
            matches!(
                mirror,
                Err(SourceError::TableHalt {
                    reason: HaltReason::NoIdentifier,
                    ..
                })
            ),
            "{mirror:?}"
        );
        let (_, keyless) = schema(upsert_decoder(Encoding::Json, true, &[])).await;
        assert!(keyless.unwrap().unwrap().identifier().is_empty());
        let keyed = upsert_decoder(Encoding::Json, false, &[("public.orders", &["id"])]);
        let (d, resolved) = schema(keyed).await;
        let resolved = resolved.unwrap().unwrap();
        assert_eq!(resolved.identifier(), ["id"]);
        let upsert = d
            .decode(&resolved, &message(Some(key), Some(value)))
            .await
            .unwrap();
        let Decoded::Change {
            op: Op::Update,
            after: Some(row),
            ..
        } = upsert.decoded
        else {
            panic!("{:?}", upsert.decoded)
        };
        assert_eq!(row.get("v"), Some(&ColumnValue::Text("a".into())));
        for (d, schema) in [
            (d, resolved),
            // No `primary_key`: the resolved identifier's one column.
            (upsert_decoder(Encoding::Json, false, &[]), orders()),
        ] {
            let read = d.decode(&schema, &message(Some(key), None)).await.unwrap();
            match read.decoded {
                Decoded::Change {
                    op: Op::Delete,
                    before: Some(row),
                    after: None,
                    ..
                } => assert_eq!(row.0, [("id".to_owned(), ColumnValue::Int64(1))]),
                other => panic!("{other:?}"),
            }
        }
    }

    /// A keyless changelog pipeline reads a scalar-keyed upsert topic's rows, but a tombstone
    /// has no column to delete: without a one-column `tables.primary_key` it halts the table
    /// (`TABLE_NOT_REPLICABLE`), the text naming what to set.
    #[tokio::test]
    async fn a_keyless_table_s_scalar_keyed_tombstone_halts() {
        let key = json!({"schema": {"type": "int64", "optional": false}, "payload": 1}).to_string();
        let d = upsert_decoder(Encoding::Json, true, &[]);
        let keyless = TableSchema::new(
            TableRef::new("public", "orders"),
            vec![ColumnSchema::new("id", ColumnValueType::Int64, "int64").not_null()],
            vec![],
        )
        .unwrap();
        match d
            .decode(&keyless, &message(Some(key.as_bytes()), None))
            .await
        {
            Err(DecodeFailure::Halt(HaltReason::NotReplicable { reason })) => assert_eq!(
                reason,
                "a message can't be read: a tombstone whose key is a scalar, which names no \
                 column: tables.primary_key must name its one column"
            ),
            other => panic!("{other:?}"),
        }
    }

    /// A change whose image holds a null in an identifier column halts its table
    /// (`NULL_IDENTIFIER`, the column named): an insert's after-image, a delete's before-image.
    /// A null elsewhere reads.
    #[tokio::test]
    async fn a_null_in_an_identifier_column_halts_the_table() {
        let event = |op: &str, before: serde_json::Value, after: serde_json::Value| {
            let row = |field: &str| {
                json!({"type": "struct", "optional": true, "field": field, "fields": [
                    {"type": "int64", "optional": true, "field": "id"},
                    {"type": "string", "optional": true, "field": "v"},
                ]})
            };
            json!({
                "schema": {"type": "struct", "optional": false, "fields": [
                    row("before"), row("after"), {"type": "string", "optional": false, "field": "op"},
                ]},
                "payload": {"before": before, "after": after, "op": op},
            })
            .to_string()
        };
        let d = decoder(Encoding::Json, false, &[]);
        let schema = orders();
        for (op, before, after) in [
            ("c", serde_json::Value::Null, json!({"id": null, "v": "a"})),
            ("d", json!({"id": null, "v": "a"}), serde_json::Value::Null),
        ] {
            let value = event(op, before, after);
            match d.decode(&schema, &raw(None, value.as_bytes())).await {
                Err(DecodeFailure::Halt(HaltReason::NullIdentifier { column })) => {
                    assert_eq!(column, "id", "{op}");
                }
                other => panic!("{op}: {other:?}"),
            }
        }
        let value = event("c", serde_json::Value::Null, json!({"id": 1, "v": null}));
        assert!(
            d.decode(&schema, &raw(None, value.as_bytes()))
                .await
                .is_ok()
        );
    }

    /// What the registry answers isn't kept: an id it doesn't hold (yet) or credentials it
    /// refuses halt the table, and the next message asks again; so does one after a failure.
    #[tokio::test]
    async fn a_registry_s_refusal_is_asked_again() {
        let framed = [0u8, 0, 0, 0, 1, 2];
        for (status, asked) in [(404, 2), (500, 2)] {
            let (url, requests) = data_avalanche_testkit::fake_http(
                Box::new(move |_| (status, r#"{"message":"no"}"#.into())),
                None,
            );
            let d = decoder(Encoding::Avro(RegistryConfig::new(&url)), false, &[]);
            for _ in 0..2 {
                match (status, d.decode(&orders(), &raw(None, &framed)).await) {
                    (404, Err(DecodeFailure::Halt(HaltReason::NotReplicable { reason }))) => {
                        assert_eq!(reason, "the schema registry holds no schema with id 1");
                    }
                    (500, Err(DecodeFailure::Retry(_))) => {}
                    (_, other) => panic!("{status}: {other:?}"),
                }
            }
            assert_eq!(requests.try_iter().count(), asked, "{status}");
        }
    }

    /// A schema that doesn't parse never will: its refusal is kept. One read after a refusal
    /// decodes.
    #[tokio::test]
    async fn a_schema_that_doesnt_parse_is_kept() {
        let framed = [0u8, 0, 0, 0, 1, 2];
        let (url, _requests) = data_avalanche_testkit::fake_http(
            Box::new(|_| (200, json!({"schema": "{\"type\": \"nope\"}"}).to_string())),
            None,
        );
        let d = upsert_decoder(Encoding::Avro(RegistryConfig::new(&url)), false, &[]);
        for _ in 0..2 {
            let r = d.decode(&orders(), &raw(None, &framed)).await;
            assert!(matches!(r, Err(DecodeFailure::Halt(_))), "{r:?}");
        }
        // The registry's client keeps the text itself, so the request count says nothing.
        assert!(matches!(d.kept(1), Some(Err(_))), "the refusal is kept");

        let schema = json!({"type": "record", "name": "Value", "fields": [
            {"name": "id", "type": "long"}]});
        let good = json!({"schema": schema.to_string()}).to_string();
        let first = std::sync::atomic::AtomicBool::new(true);
        let (url, _requests) = data_avalanche_testkit::fake_http(
            Box::new(
                move |_| match first.swap(false, std::sync::atomic::Ordering::Relaxed) {
                    true => (401, "{}".into()),
                    false => (200, good.clone()),
                },
            ),
            None,
        );
        let d = upsert_decoder(Encoding::Avro(RegistryConfig::new(&url)), false, &[]);
        assert!(d.decode(&orders(), &raw(None, &framed)).await.is_err());
        let read = d.decode(&orders(), &raw(None, &framed)).await;
        assert!(read.is_ok(), "the credentials were repaired: {read:?}");
    }

    /// An Avro writer's schema that uses a named type of a schema it references reads, the
    /// reference read from the registry.
    #[tokio::test]
    async fn an_avro_schema_reads_with_its_references() {
        let money = json!({"type": "record", "name": "Money", "namespace": "common", "fields": [
            {"name": "amount", "type": "long"}]});
        let root = json!({"type": "record", "name": "Value", "namespace": "dbz.public.orders", "fields": [
            {"name": "id", "type": "long"}, {"name": "money", "type": "common.Money"}]});
        let by_id = json!({"schema": root.to_string(), "references": [
            {"name": "common.Money", "subject": "money", "version": 1}]})
        .to_string();
        let version = json!({"id": 2, "schema": money.to_string()}).to_string();
        let (url, _requests) = data_avalanche_testkit::fake_http(
            Box::new(move |req| match req.path.as_str() {
                "/schemas/ids/1" => (200, by_id.clone()),
                "/subjects/money/versions/1" => (200, version.clone()),
                other => (404, format!("{{\"message\":\"{other}\"}}")),
            }),
            None,
        );
        let d = upsert_decoder(Encoding::Avro(RegistryConfig::new(&url)), false, &[]);
        // id = 1, money.amount = 5.
        let value = [0u8, 0, 0, 0, 1, 2, 10];
        let read = d.decode(&orders(), &raw(None, &value)).await.unwrap();
        let Decoded::Change {
            after: Some(row), ..
        } = read.decoded
        else {
            panic!("{:?}", read.decoded)
        };
        assert_eq!(
            row.get("money"),
            Some(&ColumnValue::Json(json!({"amount": 5})))
        );
    }

    /// D-M21c.5's subjects: the record names by envelope under the record strategies, and
    /// `<topic>-value` / `<topic>-key` under the topic one.
    #[test]
    fn the_subjects_follow_the_strategy_and_the_envelope() {
        let t = "dbz.public.orders";
        for (envelope, record) in [
            (Envelope::Debezium, "dbz.public.orders.Envelope"),
            (Envelope::Upsert, "dbz.public.orders.Value"),
        ] {
            assert_eq!(
                subjects(SubjectStrategy::Topic, envelope, t),
                (format!("{t}-value"), format!("{t}-key"))
            );
            assert_eq!(
                subjects(SubjectStrategy::Record, envelope, t),
                (record.to_owned(), format!("{t}.Key"))
            );
            assert_eq!(
                subjects(SubjectStrategy::TopicRecord, envelope, t),
                (format!("{t}-{record}"), format!("{t}-{t}.Key"))
            );
        }
    }
}
