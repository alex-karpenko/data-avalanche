use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Time64MicrosecondType, TimestampMicrosecondType};
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, StringArray, StructArray};
use arrow_schema::extension::{Json, Uuid};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use data_avalanche_core::{
    LINEAGE_COLUMNS, LOGICAL_TAG, TableChangeLog, log_schema, time_text, unchanged_field,
    unchanged_names,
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

/// The typed file a row batch goes into (Hop 3c, D-M19e.1): each keeps Arrow's types, except
/// the ones its readers refuse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Target {
    Parquet,
    Avro,
}

/// The row batches in `target`'s types (D-M19e.1), at any depth: a `time` (`Time64(µs)`) becomes
/// its text (`[-]HH:MM:SS.ffffff`, as Hop 3b's Delta string), since no reader takes a time past a
/// day and Spark takes none by default (probe O3); in Parquet a `uuid` (`FixedSizeBinary(16)`)
/// becomes its hyphenated text, since Spark refuses a file with Parquet's `UUID` type. What stays
/// a `uuid`, and every `json`, gets Arrow's canonical extension type, so the writers use the
/// format's own type (Avro's `uuid` string, Parquet's `JSON`).
pub fn typed(
    batches: &[RecordBatch],
    schema: &SchemaRef,
    target: Target,
) -> Result<(SchemaRef, Vec<RecordBatch>), CodecError> {
    let fields: Fields = schema
        .fields()
        .iter()
        .map(|f| portable_field(f, target))
        .collect();
    let schema: SchemaRef = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    let batches = batches
        .iter()
        .map(|b| {
            let columns = b
                .columns()
                .iter()
                .zip(b.schema_ref().fields())
                .map(|(c, f)| portable_array(c, f, target))
                .collect();
            RecordBatch::try_new(schema.clone(), columns)
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| CodecError::Shape(e.to_string()))?;
    Ok((schema, batches))
}

/// `field` in `target`'s types ([`typed`]), its metadata kept.
fn portable_field(field: &Field, target: Target) -> Field {
    let data_type = match field.data_type() {
        DataType::Struct(children) => DataType::Struct(
            children
                .iter()
                .map(|c| portable_field(c, target))
                .collect::<Fields>(),
        ),
        DataType::List(element) => DataType::List(Arc::new(portable_field(element, target))),
        DataType::Time64(TimeUnit::Microsecond) => DataType::Utf8,
        DataType::FixedSizeBinary(16) if target == Target::Parquet => DataType::Utf8,
        // Every other type is kept, `LargeList` and `Map` included: no log builds them today,
        // so a `time` or `uuid` inside one isn't rewritten.
        other => other.clone(),
    };
    let tag = field.metadata().get(LOGICAL_TAG).map(String::as_str);
    let out = field.clone().with_data_type(data_type);
    match tag {
        Some("uuid") if matches!(out.data_type(), DataType::FixedSizeBinary(16)) => {
            out.with_extension_type(Uuid)
        }
        Some("json") => out.with_extension_type(Json::default()),
        _ => out,
    }
}

/// `array` (of `field`) in `target`'s types ([`typed`]).
fn portable_array(array: &ArrayRef, field: &Field, target: Target) -> ArrayRef {
    match field.data_type() {
        DataType::Struct(fields) => {
            let s = array.as_struct();
            let children = s
                .columns()
                .iter()
                .zip(fields)
                .map(|(c, f)| portable_array(c, f, target))
                .collect();
            let fields = fields
                .iter()
                .map(|f| portable_field(f, target))
                .collect::<Fields>();
            Arc::new(StructArray::new(fields, children, s.nulls().cloned()))
        }
        DataType::List(element) => {
            let l = array.as_list::<i32>();
            Arc::new(ListArray::new(
                Arc::new(portable_field(element, target)),
                l.offsets().clone(),
                portable_array(l.values(), element, target),
                l.nulls().cloned(),
            ))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let t = array.as_primitive::<Time64MicrosecondType>();
            Arc::new(t.iter().map(|v| v.map(time_text)).collect::<StringArray>())
        }
        DataType::FixedSizeBinary(16) if target == Target::Parquet => {
            let u = array.as_fixed_size_binary();
            Arc::new(
                u.iter()
                    .map(|v| {
                        v.map(|b| {
                            // A FixedSizeBinary(16) value is always 16 bytes.
                            uuid::Uuid::from_slice(b)
                                .expect("16 bytes")
                                .hyphenated()
                                .to_string()
                        })
                    })
                    .collect::<StringArray>(),
            )
        }
        // As in `portable_field`: `LargeList` and `Map` fall through unchanged.
        _ => array.clone(),
    }
}

/// The row batches split by the UTC day of their events' commit time (`_ts`): each day's rows in
/// source order, the days in order. A run of one day's rows is a slice of its batch, not a copy.
pub fn by_day(batches: &[RecordBatch]) -> Result<Vec<(i64, Vec<RecordBatch>)>, CodecError> {
    let mut days: std::collections::BTreeMap<i64, Vec<RecordBatch>> = Default::default();
    for b in batches {
        let ts = b
            .column_by_name(TS_COLUMN)
            .and_then(|c| c.as_primitive_opt::<TimestampMicrosecondType>())
            .ok_or_else(|| CodecError::Shape(format!("no {TS_COLUMN} column of microseconds")))?;
        let day = |i: usize| -> Result<i64, CodecError> {
            if ts.is_null(i) {
                return Err(CodecError::Shape(format!("an event without {TS_COLUMN}")));
            }
            Ok(ts.value(i).div_euclid(MICROS_PER_DAY))
        };
        let mut start = 0;
        while start < b.num_rows() {
            let d = day(start)?;
            let mut end = start + 1;
            while end < b.num_rows() && day(end)? == d {
                end += 1;
            }
            days.entry(d).or_default().push(b.slice(start, end - start));
            start = end;
        }
    }
    Ok(days.into_iter().collect())
}

/// The commit time's lineage column, as core names it (`_op, _ts, _lsn, …`).
const TS_COLUMN: &str = LINEAGE_COLUMNS[1];
const MICROS_PER_DAY: i64 = 86_400_000_000;

#[cfg(test)]
mod tests {
    use arrow_array::TimestampMicrosecondArray;

    use super::*;

    #[test]
    fn a_null_ts_is_a_shape_error() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            TS_COLUMN,
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        )]));
        let ts = TimestampMicrosecondArray::from(vec![Some(0), None]).with_timezone("UTC");
        let batch = RecordBatch::try_new(schema, vec![Arc::new(ts)]).unwrap();
        assert!(matches!(by_day(&[batch]), Err(CodecError::Shape(_))));
    }
}
