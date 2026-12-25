//! A table's marker record (D-M20c.3): the value of its key in the markers topic, written in the
//! same Kafka transaction as the table's events. It holds the pipeline's marker (Data-Flow
//! Phase 4: the position, the pin, the snapshot step, the owner epoch), the append sequence, and
//! the table's topic, key, encoding and schema.

use std::io::Cursor;

use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::SchemaRef;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use data_avalanche_core::{
    CommitMarker, SnapshotStep, SourcePosition, TableRef, TxnPin, WriteMode,
};
use serde::{Deserialize, Serialize};

/// The record's format; another is refused, naming both.
pub const MARKER_VERSION: u32 = 1;

/// The record, as JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarkerRecord {
    pub version: u32,
    /// The pipeline that writes the table; another's append is refused.
    pub pipeline: String,
    /// The epoch of the last owner that wrote the record: the second fence, after the
    /// producer's (Kafka 3.x has no per-transaction epoch bump, §5.1).
    pub owner_epoch: u64,
    /// The appends committed with events.
    pub sequence: u64,
    /// The tagged committed position; `None` before the first append.
    pub position: Option<String>,
    pub pin: Option<PinDoc>,
    pub snapshot: Option<StepDoc>,
    /// The table's topic.
    pub topic: String,
    /// The key the table was created with; empty for a keyless table.
    pub identifier: Vec<String>,
    /// The messages' encoding the table was created with (`json`, `avro`, `protobuf`): it doesn't change.
    pub encoding: String,
    /// The table's write mode, `changelog` (its events) or `mirror` (an upsert topic): it doesn't
    /// change (config §9.4). A record written before M20f has none: `changelog`.
    #[serde(default = "changelog")]
    pub write_mode: String,
    /// The table's Hop 2 schema (its `upsert_schema` and every column `evolve` added), as an
    /// Arrow IPC schema message, base64.
    pub schema: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PinDoc {
    pub txn: String,
    pub events: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, untagged)]
pub enum StepDoc {
    Truncate {
        job: String,
    },
    Chunk {
        run: String,
        rows_before: u64,
        cursor: String,
    },
}

fn changelog() -> String {
    WriteMode::Changelog.as_str().to_owned()
}

/// A table's key in the markers topic: `["<pipeline>","<schema>","<table>"]`, so no name needs
/// escaping, and two pipelines' records never share a key (D-M20c.16).
pub fn marker_key(pipeline: &str, table: &TableRef) -> Vec<u8> {
    serde_json::to_vec(&[pipeline, &table.schema, &table.name]).expect("three strings serialize")
}

/// The pipeline and the table a markers-topic key names; `None` for a key that isn't one.
pub fn parse_marker_key(key: &[u8]) -> Option<(String, TableRef)> {
    let [pipeline, schema, name]: [String; 3] = serde_json::from_slice(key).ok()?;
    Some((pipeline, TableRef::new(&schema, &name)))
}

impl MarkerRecord {
    /// A new table's record: no position, no append yet.
    pub fn new(
        pipeline: &str,
        topic: &str,
        encoding: &str,
        write_mode: WriteMode,
        schema: &SchemaRef,
        identifier: &[String],
    ) -> Result<Self, String> {
        Ok(Self {
            version: MARKER_VERSION,
            pipeline: pipeline.to_owned(),
            owner_epoch: 0,
            sequence: 0,
            position: None,
            pin: None,
            snapshot: None,
            topic: topic.to_owned(),
            identifier: identifier.to_vec(),
            encoding: encoding.to_owned(),
            write_mode: write_mode.as_str().to_owned(),
            schema: schema_text(schema)?,
        })
    }

    /// Parses a stored record; a corrupt one, or one of another format, is an error.
    pub fn parse(bytes: &[u8]) -> Result<Self, String> {
        let r: Self = serde_json::from_slice(bytes)
            .map_err(|e| format!("the marker record isn't readable: {e}"))?;
        if r.version != MARKER_VERSION {
            return Err(format!(
                "the marker record's format is {}, this version reads {MARKER_VERSION}",
                r.version
            ));
        }
        r.marker()?;
        r.table_schema()?;
        Ok(r)
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a marker record serializes")
    }

    pub fn table_schema(&self) -> Result<SchemaRef, String> {
        let raw = STANDARD
            .decode(&self.schema)
            .map_err(|e| format!("the marker record's schema isn't base64: {e}"))?;
        let reader = StreamReader::try_new(Cursor::new(raw), None)
            .map_err(|e| format!("the marker record's schema isn't an Arrow schema: {e}"))?;
        Ok(reader.schema())
    }

    pub fn set_schema(&mut self, schema: &SchemaRef) -> Result<(), String> {
        self.schema = schema_text(schema)?;
        Ok(())
    }

    /// The pipeline's marker, `None` before the first append.
    pub fn marker(&self) -> Result<Option<CommitMarker>, String> {
        let Some(position) = &self.position else {
            return Ok(None);
        };
        let tagged = |s: &str| {
            SourcePosition::parse_tagged(s).map_err(|e| format!("the marker's position: {e}"))
        };
        Ok(Some(CommitMarker {
            owner_epoch: self.owner_epoch,
            committed_position: tagged(position)?,
            pipeline_id: self.pipeline.clone(),
            pin: self
                .pin
                .as_ref()
                .map(|p| {
                    Ok::<_, String>(TxnPin {
                        txn: tagged(&p.txn)?,
                        events: p.events,
                    })
                })
                .transpose()?,
            snapshot: self.snapshot.as_ref().map(StepDoc::step),
        }))
    }

    /// Records `marker`'s epoch, position, pin and snapshot step (the caller has done the union).
    pub fn set_marker(&mut self, marker: &CommitMarker) {
        self.owner_epoch = marker.owner_epoch;
        self.position = Some(marker.committed_position.to_tagged());
        self.pin = marker.pin.as_ref().map(|p| PinDoc {
            txn: p.txn.to_tagged(),
            events: p.events,
        });
        self.snapshot = marker.snapshot.as_ref().map(StepDoc::of);
    }
}

impl StepDoc {
    fn of(step: &SnapshotStep) -> Self {
        match step {
            SnapshotStep::Truncate { job } => Self::Truncate { job: job.clone() },
            SnapshotStep::Chunk {
                run,
                rows_before,
                cursor,
            } => Self::Chunk {
                run: run.clone(),
                rows_before: *rows_before,
                cursor: cursor.clone(),
            },
        }
    }

    fn step(&self) -> SnapshotStep {
        match self {
            Self::Truncate { job } => SnapshotStep::Truncate { job: job.clone() },
            Self::Chunk {
                run,
                rows_before,
                cursor,
            } => SnapshotStep::Chunk {
                run: run.clone(),
                rows_before: *rows_before,
                cursor: cursor.clone(),
            },
        }
    }
}

/// An Arrow IPC stream of `schema` and no batch, base64: the format keeps every field's type and
/// metadata (the logical tags).
fn schema_text(schema: &SchemaRef) -> Result<String, String> {
    let mut w = StreamWriter::try_new(Vec::new(), schema.as_ref())
        .map_err(|e| format!("the schema can't be written: {e}"))?;
    w.finish()
        .map_err(|e| format!("the schema can't be written: {e}"))?;
    let raw = w
        .into_inner()
        .map_err(|e| format!("the schema can't be written: {e}"))?;
    Ok(STANDARD.encode(raw))
}

#[cfg(test)]
mod tests {
    use data_avalanche_core::position::Lsn;
    use data_avalanche_core::{ColumnSchema, ColumnValueType as V, TableSchema, upsert_schema};

    use super::*;

    fn schema() -> SchemaRef {
        upsert_schema(
            &TableSchema::new(
                TableRef::new("public", "orders"),
                vec![
                    ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                    ColumnSchema::new("tag", V::Uuid, "uuid"),
                ],
                vec!["id".into()],
            )
            .unwrap(),
        )
    }

    #[test]
    fn a_record_round_trips_with_its_marker_and_schema() {
        let mut r = MarkerRecord::new(
            "p",
            "shop.public.orders",
            "json",
            WriteMode::Changelog,
            &schema(),
            &["id".into()],
        )
        .unwrap();
        assert_eq!(r.marker().unwrap(), None);
        let marker = CommitMarker {
            owner_epoch: 3,
            committed_position: SourcePosition::Pg(Lsn(0x30)),
            pipeline_id: "p".into(),
            pin: Some(TxnPin {
                txn: SourcePosition::Pg(Lsn(0x20)),
                events: 2,
            }),
            snapshot: Some(SnapshotStep::Truncate { job: "j".into() }),
        };
        r.set_marker(&marker);
        r.sequence = 7;
        let back = MarkerRecord::parse(&r.to_bytes()).unwrap();
        assert_eq!(back, r);
        assert_eq!(back.marker().unwrap(), Some(marker.clone()));
        assert_eq!(
            back.table_schema().unwrap(),
            schema(),
            "types and tags kept"
        );
        let chunk = CommitMarker {
            snapshot: Some(SnapshotStep::Chunk {
                run: "run-1".into(),
                rows_before: 500,
                cursor: "{\"id\":500}".into(),
            }),
            ..marker
        };
        r.set_marker(&chunk);
        let back = MarkerRecord::parse(&r.to_bytes()).unwrap();
        assert_eq!(back, r);
        assert_eq!(
            back.marker().unwrap(),
            Some(chunk),
            "a chunk is not a truncate"
        );
    }

    #[test]
    fn a_record_without_a_write_mode_is_a_changelog_s() {
        let r = MarkerRecord::new("p", "t", "json", WriteMode::Mirror, &schema(), &[]).unwrap();
        assert_eq!(r.write_mode, "mirror");
        let mut v: serde_json::Value = serde_json::from_slice(&r.to_bytes()).unwrap();
        v.as_object_mut().unwrap().remove("write_mode");
        let old = MarkerRecord::parse(&serde_json::to_vec(&v).unwrap()).unwrap();
        assert_eq!(
            old.write_mode, "changelog",
            "M20c's records are a changelog's"
        );
    }

    #[test]
    fn a_corrupt_record_is_an_error() {
        let good = MarkerRecord::new("p", "t", "json", WriteMode::Mirror, &schema(), &[]).unwrap();
        let mut other = good.clone();
        other.version = 2;
        assert!(
            MarkerRecord::parse(&other.to_bytes())
                .unwrap_err()
                .contains("format is 2")
        );
        let mut bad = good;
        bad.position = Some("nope".into());
        assert!(MarkerRecord::parse(&bad.to_bytes()).is_err());
        assert!(MarkerRecord::parse(b"{").is_err());
    }

    #[test]
    fn a_key_names_its_pipeline_and_table_whatever_their_characters() {
        let t = TableRef::new("sch.\"x\"", "a/b c");
        let key = marker_key("p,1", &t);
        assert_eq!(key, br#"["p,1","sch.\"x\"","a/b c"]"#);
        assert_eq!(parse_marker_key(&key), Some(("p,1".to_string(), t)));
        assert_eq!(parse_marker_key(b"not json"), None);
        assert_eq!(
            parse_marker_key(br#"["public","orders"]"#),
            None,
            "two names aren't a key"
        );
    }
}
