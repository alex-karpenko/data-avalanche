//! A mirror's change set as an upsert topic's messages (D-M20f.1, probe K13): what Debezium 3.8
//! writes through its `ExtractNewRecordState` transform at its defaults. Each key's message is the
//! row alone, the envelope's `Value` struct as a required top-level struct (`<topic>.Value`), and
//! a delete is a tombstone (the key, a null value). The key is the `debezium` envelope's.
//!
//! The deletes come first, then the upserts: a change set holds each key once, and a key change
//! is the old key's delete and the new key's upsert, so the old key's tombstone precedes the new
//! key's row, as Debezium writes them. The value has the set's own columns, the source's at the
//! change, as Debezium's after-image and a changelog's events do (D-M20f.5): a column dropped
//! since is no longer in it. An unchanged (TOAST) cell is Debezium's placeholder (D-M20f.3).

use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::Field;
use data_avalanche_core::{LINEAGE_COLUMNS, TableChangeSet, UNCHANGED_MASK_PREFIX};

use crate::CodecError;
use crate::cell::{Cell, cell};
use crate::debezium::{
    ConnectSchema, DebeziumSource, debezium_topic, image_schema, key_schema, unavailable,
};

/// One message of an upsert topic: the key's values, and the row's (`None`: a tombstone).
pub(crate) struct Upsert<'a> {
    pub key: Vec<Cell<'a>>,
    pub row: Option<Vec<Cell<'a>>>,
}

/// A change set in an upsert topic's terms: its topic, its columns and its messages.
pub(crate) struct Upserts<'a> {
    /// `<name>.<schema>.<table>`.
    pub topic: String,
    /// The identifier's fields.
    pub key_columns: Vec<&'a Field>,
    /// The set's source columns (its schema without the lineage columns).
    pub value_columns: Vec<&'a Field>,
    /// The deletes' tombstones, then the upserts' rows.
    pub messages: Vec<Upsert<'a>>,
}

impl Upserts<'_> {
    /// The key's schema, `<topic>.Key`, as the `debezium` envelope's.
    pub fn key_schema(&self, table_in_key: bool) -> Result<ConnectSchema, CodecError> {
        key_schema(&self.key_columns, &self.topic, table_in_key)?
            .ok_or_else(|| CodecError::Shape("an upsert topic's table has no key".into()))
    }

    /// The value's schema, `<topic>.Value`, a required struct (K13).
    pub fn value_schema(&self) -> Result<ConnectSchema, CodecError> {
        image_schema(&self.value_columns, &self.key_columns, &self.topic, false)
    }
}

/// `cs` as an upsert topic's messages, its rows in the set's own columns.
///
/// # Errors
/// [`CodecError::Shape`] when the set has no identifier, or one that isn't among its columns; a
/// cell's errors otherwise.
pub(crate) fn upserts<'a>(
    cs: &'a TableChangeSet,
    source: &DebeziumSource,
) -> Result<Upserts<'a>, CodecError> {
    let value_columns: Vec<&Field> = cs
        .schema
        .fields()
        .iter()
        .map(AsRef::as_ref)
        .filter(|f| !LINEAGE_COLUMNS.contains(&f.name().as_str()))
        .collect();
    if cs.identifier.is_empty() {
        return Err(CodecError::Shape(
            "an upsert topic's table has no key".into(),
        ));
    }
    let key_at = cs
        .identifier
        .iter()
        .map(|id| {
            value_columns
                .iter()
                .position(|f| f.name() == id)
                .ok_or_else(|| {
                    CodecError::Shape(format!(
                        "the identifier column {id:?} isn't in the change set"
                    ))
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let key_columns: Vec<&Field> = key_at.iter().map(|&i| value_columns[i]).collect();
    let mut messages = Vec::new();
    for b in &cs.deletes {
        for row in 0..b.num_rows() {
            let key = key_columns
                .iter()
                .map(|f| cell(column(b, f.name())?, f, row, f.name()))
                .collect::<Result<_, _>>()?;
            messages.push(Upsert { key, row: None });
        }
    }
    for b in &cs.upserts {
        let columns = value_columns
            .iter()
            .map(|f| {
                let mask = b
                    .column_by_name(&format!("{UNCHANGED_MASK_PREFIX}{}", f.name()))
                    .and_then(|m| m.as_any().downcast_ref::<BooleanArray>());
                Ok((column(b, f.name())?, mask))
            })
            .collect::<Result<Vec<_>, CodecError>>()?;
        for row in 0..b.num_rows() {
            let cells = value_columns
                .iter()
                .zip(&columns)
                .map(|(f, (array, mask))| {
                    if mask.is_some_and(|m| m.is_valid(row) && m.value(row)) {
                        Ok(unavailable(f))
                    } else {
                        cell(array, f, row, f.name())
                    }
                })
                .collect::<Result<Vec<_>, CodecError>>()?;
            // A key column is never masked (`TableChangeSet::validate`).
            let key = key_at.iter().map(|&i| cells[i].clone()).collect();
            messages.push(Upsert {
                key,
                row: Some(cells),
            });
        }
    }
    Ok(Upserts {
        topic: debezium_topic(&cs.table, source),
        key_columns,
        value_columns,
        messages,
    })
}

fn column<'b>(b: &'b RecordBatch, name: &str) -> Result<&'b ArrayRef, CodecError> {
    b.column_by_name(name)
        .ok_or_else(|| CodecError::Shape(format!("a change set's batch without {name}")))
}

#[cfg(test)]
mod tests {
    use data_avalanche_core::position::Lsn;
    use data_avalanche_core::{
        CdcEvent, ColumnValue as C, Op as O, PositionRange, Row, SourcePosition, SourceSeq,
        TableChangeSet, TableSchema,
    };
    use data_avalanche_pipeline::{Lineage, TableBuffer};
    use serde_json::{Value, json};

    use crate::debezium_json::tests::{event, full, pg, table};
    use crate::{UpsertJson, upsert_json};

    /// `events` collapsed in one transaction, as a mirror's flush hands them to the sink.
    fn set(schema: &TableSchema, events: &[CdcEvent]) -> TableChangeSet {
        let mut b = TableBuffer::new(schema.clone(), &[]).unwrap();
        for (i, e) in events.iter().enumerate() {
            let e = CdcEvent {
                change_seq: SourceSeq::Pg(Lsn(90 + i as u64)),
                ..e.clone()
            };
            b.apply(&e).unwrap();
        }
        b.commit_txn();
        let lineage = Lineage {
            source_db: "127.0.0.1/shop".into(),
            pipeline: "p1".into(),
        };
        let range = PositionRange {
            start: SourcePosition::Pg(Lsn(1)),
            end: SourcePosition::Pg(Lsn(2000)),
            last_change: SourcePosition::Pg(Lsn(1000)),
        };
        b.flush(&lineage, range, None)
    }

    fn json(cs: &TableChangeSet, shared: bool) -> Vec<(Value, Option<Value>)> {
        let opts = UpsertJson {
            schemas: false,
            table_in_key: shared,
        };
        upsert_json(cs, &pg(), &opts)
            .unwrap()
            .into_iter()
            .map(|m| {
                let parse = |b: &[u8]| serde_json::from_slice::<Value>(b).unwrap();
                (parse(&m.key.unwrap()), m.value.as_deref().map(parse))
            })
            .collect()
    }

    fn key_of(id: i32) -> Row {
        Row(vec![("id".into(), C::Int32(id))])
    }

    #[test]
    fn deletes_come_first_as_tombstones_then_the_rows() {
        let t = table(&["id"]);
        let cs = set(
            &t,
            &[
                event(O::Insert, None, Some(full(2))),
                event(O::Delete, Some(key_of(1)), None),
            ],
        );
        let m = json(&cs, false);
        assert_eq!(m.len(), 2);
        assert_eq!(
            m[0],
            (json!({"id": 1}), None),
            "the delete's tombstone first"
        );
        assert_eq!(m[1].0, json!({"id": 2}));
        assert_eq!(
            m[1].1,
            Some(json!({"id": 2, "n": 7, "s": "x", "b": "AQI="})),
            "the row alone, no lineage column"
        );
    }

    #[test]
    fn the_value_has_the_set_s_own_columns() {
        let t = table(&["id"]);
        let mut cs = set(&t, &[event(O::Insert, None, Some(full(1)))]);
        // A column dropped at the source isn't in the set: the row lacks it, as Debezium's
        // after-image does (D-M20f.5), whatever the sink's table still holds.
        let without_s = |s: &arrow_schema::Schema| -> Vec<usize> {
            (0..s.fields().len())
                .filter(|&i| s.field(i).name() != "s")
                .collect()
        };
        cs.schema = std::sync::Arc::new(cs.schema.project(&without_s(&cs.schema)).unwrap());
        cs.upserts = cs
            .upserts
            .iter()
            .map(|b| b.project(&without_s(&b.schema())).unwrap())
            .collect();
        let opts = UpsertJson {
            schemas: false,
            table_in_key: false,
        };
        let m = upsert_json(&cs, &pg(), &opts).unwrap();
        assert_eq!(
            std::str::from_utf8(m[0].value.as_deref().unwrap()).unwrap(),
            r#"{"id":1,"n":7,"b":"AQI="}"#
        );
    }

    #[test]
    fn a_key_column_the_set_lacks_is_refused() {
        let t = table(&["id"]);
        let mut cs = set(&t, &[event(O::Insert, None, Some(full(1)))]);
        cs.identifier = vec!["nope".into()];
        let e = upsert_json(
            &cs,
            &pg(),
            &UpsertJson {
                schemas: false,
                table_in_key: false,
            },
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("\"nope\" isn't in the change set"), "{e}");
    }

    #[test]
    fn a_set_without_a_key_is_refused() {
        let t = table(&["id"]);
        let mut cs = set(&t, &[event(O::Insert, None, Some(full(1)))]);
        cs.identifier.clear();
        let e = upsert_json(
            &cs,
            &pg(),
            &UpsertJson {
                schemas: false,
                table_in_key: false,
            },
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("has no key"), "{e}");
    }

    #[test]
    fn a_shared_topic_s_key_names_its_table() {
        let t = table(&["id"]);
        let cs = set(&t, &[event(O::Delete, Some(key_of(1)), None)]);
        let m = json(&cs, true);
        assert_eq!(
            m[0],
            (
                json!({"id": 1, "__dbz__physicalTableIdentifier": "srv.public.t"}),
                None
            )
        );
    }
}
