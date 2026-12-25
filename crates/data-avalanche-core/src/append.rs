//! What every append sink checks and evolves the same way (the object-store and Kafka sinks): a
//! log's key and columns against the table's recorded schema, and a schema delta applied to that
//! schema (D-M19e.5). The reference sink (testkit `MemorySink`) applies the same rules.

use std::sync::Arc;

use arrow_schema::{Field, Schema, SchemaRef};

use crate::{
    EvolveOutcome, SchemaChange, SchemaDelta, SinkError, TableChangeLog, TableChangeSet, TableRef,
    added_column_field,
};

fn permanent(reason: String) -> SinkError {
    SinkError::Permanent { reason }
}

/// The log's key and columns against the table's: the identifier it was created with, and every
/// source column in the recorded schema with the same type. A refusal is `Permanent`.
pub fn check_log_columns(
    identifier: &[String],
    schema: &Schema,
    log: &TableChangeLog,
) -> Result<(), SinkError> {
    check_columns(
        identifier,
        schema,
        &log.identifier,
        &log.schema,
        &log.table,
        "log",
    )
}

/// A mirror's change set against the table's recorded schema, as [`check_log_columns`] checks a
/// log (the Kafka sink's upsert topics, M20f): the same identifier, and every column of the set
/// in the table with the same type (Data-Flow Phase 4's step 5).
pub fn check_set_columns(
    identifier: &[String],
    schema: &Schema,
    cs: &TableChangeSet,
) -> Result<(), SinkError> {
    check_columns(
        identifier,
        schema,
        &cs.identifier,
        &cs.schema,
        &cs.table,
        "change set",
    )
}

fn check_columns(
    identifier: &[String],
    schema: &Schema,
    their_identifier: &[String],
    their_schema: &Schema,
    table: &TableRef,
    what: &str,
) -> Result<(), SinkError> {
    if their_identifier != identifier {
        return Err(permanent(format!(
            "table {table}: the {what} is keyed by {their_identifier:?}, the table by {identifier:?}"
        )));
    }
    for f in their_schema.fields() {
        match schema.field_with_name(f.name()) {
            Ok(t) if t.data_type() == f.data_type() => {}
            Ok(t) => {
                return Err(permanent(format!(
                    "table {table}: column {:?} is {} in the table but {} in the {what}",
                    f.name(),
                    t.data_type(),
                    f.data_type()
                )));
            }
            Err(_) => {
                return Err(permanent(format!(
                    "table {table}: column {:?} isn't in the table (evolve first)",
                    f.name()
                )));
            }
        }
    }
    Ok(())
}

/// The schema `schema` with `fields` added at its end.
pub fn with_fields(schema: &Schema, fields: Vec<Field>) -> SchemaRef {
    let mut all: Vec<_> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    all.extend(fields);
    Arc::new(Schema::new_with_metadata(all, schema.metadata().clone()))
}

/// The recorded schema with `delta` applied, and the warnings of what it degraded; `Err` holds
/// the refusal. `unit` names what the sink writes (`files`, `messages`): a drop or a rename
/// changes the later ones only.
///
/// | Change | Outcome |
/// |---|---|
/// | add column | added, nullable; an existing column of another type is `Unsupported` |
/// | drop column | a warning: later `unit` don't carry it, earlier ones keep it |
/// | rename | the new name added, the old kept, a warning |
/// | not-null, an enum's added value, a change with no effect | nothing |
/// | anything else (a type change) | `Unsupported` |
pub fn appended_schema(
    schema: &Schema,
    delta: &SchemaDelta,
    unit: &str,
    sink: &str,
) -> Result<(Option<SchemaRef>, Vec<String>), EvolveOutcome> {
    let mut added: Vec<Field> = Vec::new();
    let mut warnings = Vec::new();
    let has = |name: &str, added: &[Field]| {
        schema
            .field_with_name(name)
            .ok()
            .cloned()
            .or_else(|| added.iter().find(|f| f.name() == name).cloned())
    };
    for change in &delta.changes {
        match change {
            SchemaChange::AddColumn(column) => {
                let field = added_column_field(column);
                match has(&column.name, &added) {
                    Some(existing) if existing.data_type() != field.data_type() => {
                        return Err(EvolveOutcome::Unsupported {
                            reason: format!(
                                "column {:?} exists as {}, the source added it as {}",
                                column.name,
                                existing.data_type(),
                                field.data_type()
                            ),
                        });
                    }
                    Some(_) => {}
                    None => added.push(field),
                }
            }
            SchemaChange::DropColumn(name) => {
                warnings.push(format!(
                    "column {name:?} dropped: later {unit} don't carry it, earlier ones keep it"
                ));
            }
            SchemaChange::RenameColumn { from, to, .. } => {
                let old = has(from, &added).ok_or_else(|| EvolveOutcome::Unsupported {
                    reason: format!("renamed column {from:?} isn't in the table"),
                })?;
                if has(to, &added).is_none() {
                    let mut new = old.clone().with_name(to).with_nullable(true);
                    new.set_metadata(old.metadata().clone());
                    added.push(new);
                }
                warnings.push(format!(
                    "column {from:?} renamed to {to:?}: later {unit} carry {to:?}, earlier ones {from:?}"
                ));
            }
            SchemaChange::SetNotNull(_)
            | SchemaChange::DropNotNull(_)
            | SchemaChange::EnumValuesAppended(_)
            | SchemaChange::NoTargetEffect(_) => {}
            other => {
                return Err(EvolveOutcome::Unsupported {
                    reason: format!("{other:?} isn't supported by the {sink} sink"),
                });
            }
        }
    }
    let schema = (!added.is_empty()).then(|| with_fields(schema, added));
    Ok((schema, warnings))
}

#[cfg(test)]
mod tests {
    use crate::{ColumnSchema, ColumnValueType as V, TableRef, TableSchema, upsert_schema};

    use super::*;

    fn schema() -> SchemaRef {
        upsert_schema(
            &TableSchema::new(
                TableRef::new("public", "items"),
                vec![
                    ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                    ColumnSchema::new("note", V::Text, "text"),
                ],
                vec!["id".into()],
            )
            .unwrap(),
        )
    }

    fn delta(change: SchemaChange) -> SchemaDelta {
        SchemaDelta {
            table: TableRef::new("public", "items"),
            changes: vec![change],
        }
    }

    #[test]
    fn a_drop_and_a_refusal_name_the_unit_and_the_sink() {
        let (none, warnings) = appended_schema(
            &schema(),
            &delta(SchemaChange::DropColumn("note".into())),
            "messages",
            "Kafka",
        )
        .unwrap();
        assert!(none.is_none(), "a drop adds no column");
        assert_eq!(
            warnings,
            ["column \"note\" dropped: later messages don't carry it, earlier ones keep it"]
        );
        let to = ColumnSchema::new("note", V::Int64, "bigint");
        let change = SchemaChange::ChangeType {
            column: "note".into(),
            from: ColumnSchema::new("note", V::Text, "text"),
            to,
            narrowed: false,
        };
        let Err(EvolveOutcome::Unsupported { reason }) =
            appended_schema(&schema(), &delta(change), "messages", "Kafka")
        else {
            panic!("a type change is refused")
        };
        assert!(
            reason.ends_with("isn't supported by the Kafka sink"),
            "{reason}"
        );
    }

    #[test]
    fn an_added_column_is_appended_once() {
        let add = delta(SchemaChange::AddColumn(ColumnSchema::new(
            "tag",
            V::Text,
            "text",
        )));
        let (added, warnings) = appended_schema(&schema(), &add, "files", "object-store").unwrap();
        let added = added.unwrap();
        assert!(warnings.is_empty());
        assert!(added.field_with_name("tag").unwrap().is_nullable());
        let (again, _) = appended_schema(&added, &add, "files", "object-store").unwrap();
        assert!(again.is_none(), "already there");
    }
}
