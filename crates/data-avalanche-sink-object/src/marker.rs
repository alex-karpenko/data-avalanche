//! A table's marker document (D-M19e.2): the table's schema and key, and the pipeline's marker
//! (Data-Flow Phase 4: the position, the pin, the snapshot step, the owner epoch), plus the files
//! an append is about to write and a claim count. Every write is a compare-and-swap on the
//! document's version.

use std::io::Cursor;
use std::sync::Arc;

use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{Schema, SchemaRef};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use data_avalanche_core::{CommitMarker, SnapshotStep, SourcePosition, TxnPin};
use serde::{Deserialize, Serialize};

/// The document's format; another is refused, naming both.
pub const MARKER_VERSION: u32 = 1;

/// The marker document, as JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarkerDoc {
    pub version: u32,
    /// The pipeline that writes the table; another's append is refused.
    pub pipeline: String,
    /// The epoch of the last owner that wrote the document: the fence.
    pub owner_epoch: u64,
    /// The count every claim raises, so a claim changes the bytes: S3's version is the content's
    /// hash (S-M19e.7).
    pub claims: u64,
    /// The appends committed; the next append's files carry `sequence + 1`.
    pub sequence: u64,
    /// The tagged committed position; `None` before the first append.
    pub position: Option<String>,
    pub pin: Option<PinDoc>,
    pub snapshot: Option<StepDoc>,
    /// The key the table was created with.
    pub identifier: Vec<String>,
    /// The table's Hop 2 schema (its `upsert_schema` and every column `evolve` added), as an
    /// Arrow IPC schema message, base64.
    pub schema: String,
    /// The files an append wrote or is writing, before its commit: a crashed or fenced attempt's,
    /// which the next append deletes.
    pub pending: Option<Pending>,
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

/// An append's files, recorded before it writes them (D-M19e.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pending {
    pub epoch: u64,
    pub sequence: u64,
    /// Keys relative to `sink.prefix`.
    pub files: Vec<String>,
}

impl MarkerDoc {
    /// A new table's document: no position, no append yet.
    pub fn new(pipeline: &str, schema: &SchemaRef, identifier: &[String]) -> Result<Self, String> {
        Ok(Self {
            version: MARKER_VERSION,
            pipeline: pipeline.to_owned(),
            owner_epoch: 0,
            claims: 0,
            sequence: 0,
            position: None,
            pin: None,
            snapshot: None,
            identifier: identifier.to_vec(),
            schema: schema_text(schema)?,
            pending: None,
        })
    }

    /// Parses a stored document; a corrupt one, or one of another format, is an error.
    pub fn parse(bytes: &[u8]) -> Result<Self, String> {
        let doc: Self =
            serde_json::from_slice(bytes).map_err(|e| format!("the marker isn't readable: {e}"))?;
        if doc.version != MARKER_VERSION {
            return Err(format!(
                "the marker's format is {}, this version reads {MARKER_VERSION}",
                doc.version
            ));
        }
        doc.marker()?;
        doc.table_schema()?;
        Ok(doc)
    }

    pub fn to_bytes(&self) -> bytes::Bytes {
        bytes::Bytes::from(serde_json::to_vec_pretty(self).expect("a marker serializes"))
    }

    pub fn table_schema(&self) -> Result<SchemaRef, String> {
        let raw = STANDARD
            .decode(&self.schema)
            .map_err(|e| format!("the marker's schema isn't base64: {e}"))?;
        let reader = StreamReader::try_new(Cursor::new(raw), None)
            .map_err(|e| format!("the marker's schema isn't an Arrow schema: {e}"))?;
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

    /// Records `marker`'s position, pin and snapshot step (the caller has done the union).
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
/// metadata (the logical tags), and it is stable across Arrow versions.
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

/// The schema `schema` with `fields` added at its end.
pub(crate) fn with_fields(schema: &Schema, fields: Vec<arrow_schema::Field>) -> SchemaRef {
    let mut all: Vec<_> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    all.extend(fields);
    Arc::new(Schema::new_with_metadata(all, schema.metadata().clone()))
}

#[cfg(test)]
mod tests {
    use data_avalanche_core::position::Lsn;
    use data_avalanche_core::{
        ColumnSchema, ColumnValueType as V, TableRef, TableSchema, upsert_schema,
    };

    use super::*;

    fn schema() -> SchemaRef {
        upsert_schema(
            &TableSchema::new(
                TableRef::new("public", "orders"),
                vec![
                    ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                    ColumnSchema::new("tag", V::Uuid, "uuid"),
                    ColumnSchema::new("tags", V::Array(Box::new(V::Text)), "text[]"),
                ],
                vec!["id".into()],
            )
            .unwrap(),
        )
    }

    #[test]
    fn a_marker_round_trips_with_its_schema_and_its_tags() {
        let mut doc = MarkerDoc::new("p", &schema(), &["id".into()]).unwrap();
        assert_eq!(doc.marker().unwrap(), None);
        let marker = CommitMarker {
            owner_epoch: 3,
            committed_position: SourcePosition::Pg(Lsn(0x30)),
            pipeline_id: "p".into(),
            pin: Some(TxnPin {
                txn: SourcePosition::Pg(Lsn(0x20)),
                events: 2,
            }),
            snapshot: Some(SnapshotStep::Chunk {
                run: "r".into(),
                rows_before: 10,
                cursor: "{}".into(),
            }),
        };
        doc.set_marker(&marker);
        doc.claims = 4;
        doc.pending = Some(Pending {
            epoch: 3,
            sequence: 1,
            files: vec!["public/orders/dt=2023-12-08/x".into()],
        });
        let back = MarkerDoc::parse(&doc.to_bytes()).unwrap();
        assert_eq!(back, doc);
        assert_eq!(back.marker().unwrap(), Some(marker));
        assert_eq!(
            back.table_schema().unwrap(),
            schema(),
            "types and tags kept"
        );
    }

    #[test]
    fn a_corrupt_marker_is_an_error() {
        let good = MarkerDoc::new("p", &schema(), &["id".into()]).unwrap();
        let mut other = good.clone();
        other.version = 2;
        assert!(
            MarkerDoc::parse(&other.to_bytes())
                .unwrap_err()
                .contains("format is 2")
        );
        let mut bad = good.clone();
        bad.position = Some("nope".into());
        assert!(MarkerDoc::parse(&bad.to_bytes()).is_err());
        let mut bad = good;
        bad.schema = "!!".into();
        assert!(MarkerDoc::parse(&bad.to_bytes()).is_err());
        assert!(MarkerDoc::parse(b"{").is_err());
    }
}
