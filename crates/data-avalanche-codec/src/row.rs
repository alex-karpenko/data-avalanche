use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, StructArray};
use arrow_schema::extension::{Json, Uuid};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use data_avalanche_core::{
    LOGICAL_TAG, TableChangeLog, log_schema, unchanged_field, unchanged_names,
};

use crate::CodecError;

/// The row envelope's schema for a table whose upsert schema is `upsert`: the log's event schema
/// ([`log_schema`]: the source columns, nullable, the lineage columns, the before-image struct),
/// then [`data_avalanche_core::UNCHANGED_COLUMN`]. A Delta changelog table has these columns.
pub fn row_schema(upsert: &SchemaRef) -> SchemaRef {
    let mut fields: Vec<_> = log_schema(upsert).fields().iter().cloned().collect();
    fields.push(Arc::new(unchanged_field()));
    Arc::new(Schema::new(fields))
}

/// The log's event batches in the row envelope ([`row_schema`]), in source order: each batch's
/// log columns as they are, its unchanged masks as the list of the masked columns' names.
pub fn row_batches(log: &TableChangeLog) -> Result<Vec<RecordBatch>, CodecError> {
    let schema = row_schema(&log.schema);
    let base = log_schema(&log.schema);
    let n = base.fields().len();
    log.events
        .iter()
        .map(|b| {
            let fields = b.schema_ref().fields();
            if fields.len() < n || fields[..n] != base.fields()[..] {
                return Err(CodecError::Shape(format!(
                    "an event batch of {} doesn't start with the table's log schema",
                    log.table
                )));
            }
            let mut columns = b.columns()[..n].to_vec();
            columns.push(unchanged_names(b));
            RecordBatch::try_new(schema.clone(), columns)
                .map_err(|e| CodecError::Shape(e.to_string()))
        })
        .collect()
}

/// `field` with Arrow's canonical extension type where its logical tag names one (`uuid`, `json`),
/// at any depth: the Parquet and Avro writers then write the format's own `uuid` and `json` types.
fn annotated(field: &Field) -> Field {
    let tag = field.metadata().get(LOGICAL_TAG).map(String::as_str);
    let field = match field.data_type() {
        DataType::Struct(children) => field.clone().with_data_type(DataType::Struct(
            children.iter().map(|c| annotated(c)).collect::<Fields>(),
        )),
        _ => field.clone(),
    };
    match tag {
        Some("uuid") => field.with_extension_type(Uuid),
        Some("json") => field.with_extension_type(Json::default()),
        _ => field,
    }
}

/// The row batches with their schema [`annotated`], for the typed file writers.
pub fn typed(
    batches: &[RecordBatch],
    schema: &SchemaRef,
) -> Result<(SchemaRef, Vec<RecordBatch>), CodecError> {
    let schema: SchemaRef = Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| annotated(f))
            .collect::<Fields>(),
    ));
    let batches = batches
        .iter()
        .map(|b| {
            let columns = b
                .columns()
                .iter()
                .zip(schema.fields())
                .map(|(c, f)| retyped(c, f))
                .collect();
            RecordBatch::try_new(schema.clone(), columns)
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| CodecError::Shape(e.to_string()))?;
    Ok((schema, batches))
}

/// A struct column rebuilt over its [`annotated`] fields; any other column as it is.
fn retyped(array: &ArrayRef, field: &Field) -> ArrayRef {
    match field.data_type() {
        DataType::Struct(fields) => {
            let s = array.as_struct();
            let children = s
                .columns()
                .iter()
                .zip(fields)
                .map(|(c, f)| retyped(c, f))
                .collect();
            Arc::new(StructArray::new(
                fields.clone(),
                children,
                s.nulls().cloned(),
            ))
        }
        _ => array.clone(),
    }
}
