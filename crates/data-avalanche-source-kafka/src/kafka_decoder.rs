//! [`KafkaDecoder`]: a topic's messages read as its table's changes, in `source.kafka.encoding`
//! and `source.kafka.envelope` (D-M21c.1–D-M21c.5, D-M21c.9).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use data_avalanche_codec::decode::{
    AvroSchema, Body, ChangeMessage, DecodeError, DecodeOptions, Envelope, avro_message, framed,
    json_message, key_fields, row_columns,
};
use data_avalanche_core::{
    ColumnSchema, HaltReason, LogicalType, SourceError, TableRef, TableSchema,
};
use data_avalanche_kafka::{
    RegisteredSchema, RegistryConfig, RegistryError, SchemaRegistry, SchemaType,
};

use crate::decode::{DecodeFailure, Decoded, Decoder, RawMessage, Reading};

/// How a topic's messages are encoded.
#[derive(Debug, Clone)]
pub enum Encoding {
    /// `JsonConverter` with `schemas.enable`: each message carries its schemas.
    Json,
    /// Confluent's `AvroConverter`: each message names its writer's schema in the registry.
    Avro(RegistryConfig),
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
}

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
}

impl KafkaDecoder {
    /// # Errors
    /// [`SourceError::Permanent`] for a registry client that can't be built.
    pub fn new(config: DecoderConfig) -> Result<Self, SourceError> {
        let registry = match &config.encoding {
            Encoding::Json => None,
            Encoding::Avro(r) => Some(
                SchemaRegistry::new(r)
                    .map_err(|e| SourceError::Permanent(format!("the schema registry: {e}")))?,
            ),
        };
        Ok(Self {
            config,
            registry,
            parsed: Mutex::new(HashMap::new()),
            options: Mutex::new(HashMap::new()),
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
        self.parse(&s)
    }

    /// `s` parsed, and kept by its id.
    fn parse(&self, s: &RegisteredSchema) -> Result<Arc<Parsed>, DecodeFailure> {
        if let Some(p) = self.cache().get(&s.id) {
            return Ok(Arc::clone(p));
        }
        let p = match (&self.config.encoding, s.kind) {
            (Encoding::Avro(_), SchemaType::Avro) => {
                Parsed::Avro(AvroSchema::parse(&s.text).map_err(halt)?)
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

    /// `m` read with its writer's schemas.
    async fn read(
        &self,
        table: &TableRef,
        m: &RawMessage<'_>,
    ) -> Result<ChangeMessage, DecodeFailure> {
        let opts = self.options(table);
        let Some(registry) = &self.registry else {
            return json_message(m.key, m.value, &opts).map_err(halt);
        };
        let key = match m.key {
            Some(k) => Some((self.framed(registry, k).await?, k)),
            None => None,
        };
        let value = match m.value {
            Some(v) => Some((self.framed(registry, v).await?, v)),
            None => None,
        };
        avro_message(avro(key.as_ref()), avro(value.as_ref()), &opts).map_err(halt)
    }

    /// The parsed writer's schema a framed side of a message names.
    async fn framed(
        &self,
        registry: &SchemaRegistry,
        bytes: &[u8],
    ) -> Result<Arc<Parsed>, DecodeFailure> {
        let (id, _) = framed(bytes).map_err(halt)?;
        self.parsed(registry, id).await
    }

    /// The table's identifier: its `tables.primary_key`, else its key schema's fields.
    fn identifier(
        &self,
        table: &TableRef,
        key: Option<Vec<String>>,
    ) -> Result<Vec<String>, HaltReason> {
        let configured = self
            .config
            .primary_key
            .get(&format!("{}.{}", table.schema, table.name));
        let identifier = configured.cloned().or(key).unwrap_or_default();
        if identifier.is_empty() && !self.config.keyless {
            return Err(HaltReason::NoIdentifier);
        }
        Ok(identifier)
    }

    /// The `(record, key)` names of `topic`'s schemas, for the record subject strategies.
    fn records(&self, topic: &str) -> (String, String) {
        let value = match self.config.options.envelope {
            Envelope::Debezium => format!("{topic}.Envelope"),
            Envelope::Upsert => format!("{topic}.Value"),
        };
        (value, format!("{topic}.Key"))
    }

    /// The fields of the registry's latest key schema of `topic`; `None` without one.
    async fn registered_key(
        &self,
        registry: &SchemaRegistry,
        topic: &str,
    ) -> Result<Option<Vec<String>>, DecodeFailure> {
        let (_, record) = self.records(topic);
        let subject = registry.strategy().subject(topic, &record, true);
        let Some(s) = registry.latest(&subject).await.map_err(registry_failure)? else {
            return Ok(None);
        };
        Ok(Some(match &*self.parse(&s)? {
            Parsed::Avro(a) => key_fields(a.connect()),
        }))
    }

    /// The registry's latest value schema of `topic` as the table's columns, and its key
    /// schema's fields; `None` without a value schema.
    async fn registered(
        &self,
        registry: &SchemaRegistry,
        table: &TableRef,
        topic: &str,
    ) -> Result<Option<(Vec<ColumnSchema>, Option<Vec<String>>)>, DecodeFailure> {
        let (record, _) = self.records(topic);
        let subject = registry.strategy().subject(topic, &record, false);
        let Some(value) = registry.latest(&subject).await.map_err(registry_failure)? else {
            return Ok(None);
        };
        let columns = match &*self.parse(&value)? {
            Parsed::Avro(a) => row_columns(a.connect(), &self.options(table)),
        }
        .map_err(halt)?;
        let key = self.registered_key(registry, topic).await?;
        Ok(Some((columns, key)))
    }
}

/// A side of a message as Avro: its writer's schema and its bytes.
fn avro<'a>(side: Option<&'a (Arc<Parsed>, &'a [u8])>) -> Option<(&'a AvroSchema, &'a [u8])> {
    side.map(|(p, b)| match &**p {
        Parsed::Avro(a) => (a, *b),
    })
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
/// that refuses halts the table.
fn registry_failure(e: RegistryError) -> DecodeFailure {
    if e.is_transient() {
        DecodeFailure::Retry(SourceError::Transient(format!("the schema registry: {e}")))
    } else {
        DecodeFailure::Halt(HaltReason::NotReplicable {
            reason: format!("the schema registry: {e}"),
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
        newest: Option<RawMessage<'_>>,
    ) -> Result<Option<TableSchema>, SourceError> {
        let failed = |f| source_error(table, f);
        let from_message = match newest {
            Some(m) => {
                let read = self.read(table, &m).await.map_err(failed)?;
                read.columns.map(|c| (c, read.key))
            }
            None => None,
        };
        let (columns, key) = match (from_message, &self.registry) {
            // A message without a key (a truncate's) says nothing of the key schema: the
            // registry's latest says it.
            (Some((columns, None)), Some(registry)) => {
                let key = self.registered_key(registry, topic).await.map_err(failed)?;
                (columns, key)
            }
            (Some(read), _) => read,
            (None, Some(registry)) => match self
                .registered(registry, table, topic)
                .await
                .map_err(failed)?
            {
                Some(registered) => registered,
                None => return Ok(None),
            },
            (None, None) => return Ok(None),
        };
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
        let read = self.read(schema.table(), message).await?;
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
        Ok(Reading {
            decoded,
            columns: read.columns.map(Arc::from),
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
                assert!(why.starts_with("the schema registry: "), "{why}");
            }
            other => panic!("{other:?}"),
        }
    }

    async fn schema_of(
        table: &TableRef,
        value: &str,
        d: &KafkaDecoder,
    ) -> Result<Option<TableSchema>, SourceError> {
        d.schema(
            table,
            "dbz.public.orders",
            Some(raw(None, value.as_bytes())),
        )
        .await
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
}
