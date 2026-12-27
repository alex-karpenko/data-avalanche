//! [`KafkaDecoder`]: a topic's messages read as its table's changes, in `source.kafka.encoding`
//! and `source.kafka.envelope` (D-M21c.1–D-M21c.5, D-M21c.9).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use data_avalanche_codec::decode::{
    AvroSchema, Body, ChangeMessage, ConnectSchema, DecodeError, DecodeOptions, Envelope,
    ProtobufSchema, avro_message, framed, json_message, key_fields, protobuf_message, row_columns,
};
use data_avalanche_core::{
    ColumnSchema, HaltReason, LogicalType, SourceError, TableRef, TableSchema,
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

/// A message's writer schema: its registry id, and the message of it (a Protobuf file's message
/// the indexes name, by full name; `""` for Avro).
type Writer = (u32, String);

/// A table's row columns, by registry value schema id and the message of it (a Protobuf file's
/// message the indexes name, by full name; `""` for Avro).
type ColumnsById = HashMap<u32, HashMap<String, Arc<[ColumnSchema]>>>;

/// The source's [`Decoder`].
#[derive(Debug)]
pub struct KafkaDecoder {
    config: DecoderConfig,
    /// The encoding's registry (`None` for JSON).
    registry: Option<SchemaRegistry>,
    /// The registry's schemas parsed, by id: an id's schema never changes.
    parsed: Mutex<HashMap<u32, Arc<Parsed>>>,
    /// Each table's options: the pipeline's, with the table's column overrides.
    options: Mutex<HashMap<TableRef, Arc<DecodeOptions>>>,
    /// Each table's row columns of a registry value schema, by the schema's id: a message's
    /// columns are its writer's schema's (D-M21c.6), shared.
    columns: Mutex<HashMap<TableRef, ColumnsById>>,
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
            columns: Mutex::new(HashMap::new()),
        })
    }

    fn cache(&self) -> MutexGuard<'_, HashMap<u32, Arc<Parsed>>> {
        self.parsed.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The parsed schema of registry id `id`.
    async fn parsed(
        &self,
        registry: &SchemaRegistry,
        id: u32,
    ) -> Result<Arc<Parsed>, DecodeFailure> {
        if let Some(p) = self.cache().get(&id) {
            return Ok(Arc::clone(p));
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
        if let Some(p) = self.cache().get(&s.id) {
            return Ok(Arc::clone(p));
        }
        self.parse_new(registry, s).await
    }

    /// `s`, not kept yet, parsed and kept by its id. A Protobuf schema is compiled with the
    /// files it imports, read from the registry.
    async fn parse_new(
        &self,
        registry: &SchemaRegistry,
        s: &RegisteredSchema,
    ) -> Result<Arc<Parsed>, DecodeFailure> {
        let p = match (&self.config.encoding, s.kind) {
            (Encoding::Avro(_), SchemaType::Avro) => {
                Parsed::Avro(AvroSchema::parse(&s.text).map_err(halt)?)
            }
            (Encoding::Protobuf(_), SchemaType::Protobuf) => {
                let references = registry.references(s).await.map_err(registry_failure)?;
                Parsed::Protobuf(ProtobufSchema::parse(&s.text, &references).map_err(halt)?)
            }
            (_, kind) => {
                return Err(halt(DecodeError::Malformed(format!(
                    "schema id {} is a {kind:?} schema, which source.kafka.encoding doesn't read",
                    s.id
                ))));
            }
        };
        let p = Arc::new(p);
        self.cache().insert(s.id, Arc::clone(&p));
        Ok(p)
    }

    /// `table`'s options: the pipeline's, with its `column_type_overrides` by column name.
    fn options(&self, table: &TableRef) -> Arc<DecodeOptions> {
        let mut all = self.options.lock().unwrap_or_else(PoisonError::into_inner);
        let o = all.entry(table.clone()).or_insert_with(|| {
            let prefix = format!("{}.{}.", table.schema, table.name);
            let mut o = self.config.options.clone();
            o.column_types = self
                .config
                .column_types
                .iter()
                .filter_map(|(k, l)| k.strip_prefix(&prefix).map(|c| (c.to_owned(), l.clone())))
                .collect();
            Arc::new(o)
        });
        Arc::clone(o)
    }

    /// `table`'s columns of registry value schema `writer` (its id, and the message of it): kept
    /// from the first message read with it (`read`), then shared.
    fn columns_of(
        &self,
        table: &TableRef,
        (id, message): &Writer,
        read: Vec<ColumnSchema>,
    ) -> Arc<[ColumnSchema]> {
        let mut all = self.columns.lock().unwrap_or_else(PoisonError::into_inner);
        let of_id = all
            .entry(table.clone())
            .or_default()
            .entry(*id)
            .or_default();
        if let Some(c) = of_id.get(message) {
            return Arc::clone(c);
        }
        let c: Arc<[ColumnSchema]> = Arc::from(read);
        of_id.insert(message.clone(), Arc::clone(&c));
        c
    }

    /// `m` read with its writer's schemas, and its value's writer schema (`None` for JSON, or
    /// without a value).
    async fn read(
        &self,
        table: &TableRef,
        m: &RawMessage<'_>,
    ) -> Result<(ChangeMessage, Option<Writer>), DecodeFailure> {
        let opts = self.options(table);
        let Some(registry) = &self.registry else {
            return Ok((json_message(m.key, m.value, &opts).map_err(halt)?, None));
        };
        let key = match m.key {
            Some(k) => Some((self.framed(registry, k).await?.1, k)),
            None => None,
        };
        let (value_id, value) = match m.value {
            Some(v) => {
                let (id, p) = self.framed(registry, v).await?;
                (Some(id), Some((p, v)))
            }
            None => (None, None),
        };
        let (key, value) = (key.as_ref(), value.as_ref());
        let read = match &self.config.encoding {
            Encoding::Protobuf(_) => {
                protobuf_message(side(key, protobuf)?, side(value, protobuf)?, &opts)
            }
            _ => avro_message(side(key, avro)?, side(value, avro)?, &opts),
        }
        .map_err(halt)?;
        // The message of a Protobuf file its indexes name: another has other columns.
        let message = match value.and_then(|(p, bytes)| Some((protobuf(p)?, *bytes))) {
            Some((p, bytes)) => p.message_name(bytes).map_err(halt)?.to_owned(),
            None => String::new(),
        };
        let writer = value_id.map(|id| (id, message));
        Ok((read, writer))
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
        let columns = row_columns(&schema, &self.options(table)).map_err(halt)?;
        Ok(Some(columns))
    }

    /// The key schema's fields the table's identifier comes from when `tables.primary_key`
    /// doesn't name it (`None` then, unasked): `message_key`, the newest message's, else the
    /// newest keyed message's, else (a registry) the latest key subject's.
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
        if let Some(m) = keyed {
            // Its key alone: the value may be another writer's, or none (a tombstone).
            let only_key = RawMessage { value: None, ..m };
            let (read, _) = self.read(table, &only_key).await?;
            if read.key.is_some() {
                return Ok(read.key);
            }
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

/// A message that can't be read halts its table.
fn halt(e: DecodeError) -> DecodeFailure {
    DecodeFailure::Halt(match e {
        DecodeError::Malformed(reason) => HaltReason::NotReplicable {
            reason: format!("a message can't be read: {reason}"),
        },
        DecodeError::Value { column, detail } => HaltReason::SchemaMismatch { column, detail },
        DecodeError::Overflow { column } => HaltReason::NumericOverflow { column },
    })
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
                let (read, _) = self.read(table, &m).await.map_err(failed)?;
                read.columns.map(|c| (c, read.key))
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
        let (read, writer) = self.read(schema.table(), message).await?;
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
        let columns = match (read.columns, writer) {
            (Some(c), Some(w)) => Some(self.columns_of(schema.table(), &w, c)),
            (c, _) => c.map(Arc::from),
        };
        Ok(Reading { decoded, columns })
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
        d.cache().insert(5, Arc::new(Parsed::Protobuf(schema)));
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
