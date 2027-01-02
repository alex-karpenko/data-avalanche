//! `Schema_Change…` §8 for one table: what changed (channel C, then the §7.2 classification) and
//! the sink's evolve. A stream session runs them at a signal's position, with a flush in between.
//! Phase 0 runs them to baseline a table whose stream position was lost.

use std::collections::BTreeMap;

use arrow_schema::Schema;
use data_avalanche_core::{
    ColumnSchema, DeltaClass, EvolveOutcome, HaltReason, INTERNAL_COLUMN_PREFIX, LINEAGE_COLUMNS,
    SchemaChange, SchemaDelta, SchemaHint, Sink, SinkError, SourceConnector, SourceError, TableRef,
    TableSchema, classify, differ_by_case_alone,
};
use tracing::Instrument;
use tracing::field::Empty;

use crate::status::{Retries, Retrying};
use crate::{CommitGuard, Observer, WorkerError};

/// The sink table's columns `source` doesn't have, the lineage and internal columns aside:
/// soft-dropped, kept and written NULL (`data_avalanche_sink_soft_dropped_columns`).
pub(crate) fn soft_dropped(sink: &Schema, source: &TableSchema) -> usize {
    sink.fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|n| {
            !LINEAGE_COLUMNS.contains(n)
                && !n.starts_with(INTERNAL_COLUMN_PREFIX)
                && source.column(n).is_none()
        })
        .count()
}

/// What baselines a sink table the pipeline meets for the first time ([`missing_columns`]).
#[derive(Debug)]
pub(crate) struct Baseline {
    /// The source's columns the sink table lacks, to add before the copy.
    pub adds: Vec<SchemaChange>,
    /// The schema the session writes the table with.
    pub schema: TableSchema,
}

/// A table the sink holds while the pipeline has no schema cached for it (a wiped state,
/// DA-SNAP-13, or a table first tracked at a resume, DA-SNAP-22): the source's columns the sink
/// table lacks, by name, as the `AddColumn`s that baseline it before the copy. Names match
/// without case, Unicode's, as Delta's do ([`differ_by_case_alone`]). Where the source compares
/// names so too (`fold`, MySQL), a sink column that matches by case alone is the source's: the
/// session writes it under the sink's spelling, in the key too, as a cached schema keeps it
/// (DA-SNAP-23, DA-SRC-25). Elsewhere it can't sit beside the source's, so it halts, naming both
/// spellings. A column it holds as another type still surfaces at the first commit
/// (`SINK_REJECTED`); a nullable one the source lacks stays, soft-dropped. A key column it lacks
/// can't be added: the table is keyed otherwise, and halts. So does a non-null column the source
/// lacks: no row of the source's could fill it (DA-SNAP-22).
pub(crate) fn missing_columns(
    sink: &Schema,
    source: &TableSchema,
    fold: bool,
) -> Result<Baseline, HaltReason> {
    let mut adds = vec![];
    // The source's names the sink spells otherwise, by case alone, where names fold.
    let mut respelled: BTreeMap<&str, &str> = BTreeMap::new();
    for c in source.columns() {
        if sink.field_with_name(&c.name).is_ok() {
            continue;
        }
        if let Some(f) = sink
            .fields()
            .iter()
            .find(|f| differ_by_case_alone(f.name(), &c.name))
        {
            if fold {
                respelled.insert(&c.name, f.name());
                continue;
            }
            return Err(HaltReason::SchemaMismatch {
                column: c.name.clone(),
                detail: format!(
                    "the sink table holds this column as {}, the source as {}; they differ by \
                     case alone and the sink can't hold both: drop the sink table and \
                     re-snapshot the table",
                    f.name(),
                    c.name
                ),
            });
        }
        if source.is_identifier(&c.name) {
            return Err(HaltReason::SchemaMismatch {
                column: c.name.clone(),
                detail: "the sink table, which the pipeline meets for the first time (left by \
                         a state that's gone, or made by a job's copy), lacks this key column; \
                         drop the sink table and re-snapshot the table"
                    .into(),
            });
        }
        adds.push(SchemaChange::AddColumn(c.clone()));
    }
    // The case-only term can't decide the result: the loop above has already halted on such a pair.
    if let Some(f) = sink.fields().iter().find(|f| {
        !f.is_nullable()
            && !LINEAGE_COLUMNS.contains(&f.name().as_str())
            && !f.name().starts_with(INTERNAL_COLUMN_PREFIX)
            && !source
                .columns()
                .iter()
                .any(|c| c.name == *f.name() || differ_by_case_alone(f.name(), &c.name))
    }) {
        return Err(HaltReason::SchemaMismatch {
            column: f.name().clone(),
            detail: "the sink table, which the pipeline meets for the first time (left by a \
                     state that's gone, or made by a job's copy), holds this non-null column, \
                     which the source doesn't have: no row of the source's could fill it; drop \
                     the sink table and re-snapshot the table"
                .into(),
        });
    }
    if respelled.is_empty() {
        return Ok(Baseline {
            adds,
            schema: source.clone(),
        });
    }
    let name = |n: &str| respelled.get(n).map_or(n, |s| *s).to_owned();
    let columns = source
        .columns()
        .iter()
        .map(|c| ColumnSchema {
            name: name(&c.name),
            ..c.clone()
        })
        .collect();
    let identifier = source.identifier().iter().map(|k| name(k)).collect();
    let schema = TableSchema::new(source.table().clone(), columns, identifier)?;
    Ok(Baseline {
        adds,
        schema: match source.source_id() {
            Some(id) => schema.with_source_id(id),
            None => schema,
        },
    })
}

/// A change to apply: the table's new schema, and the changes the sink must evolve.
#[derive(Debug)]
pub(crate) struct Planned {
    pub now: TableSchema,
    pub safe: Vec<SchemaChange>,
}

pub(crate) struct Evolver<'a> {
    /// The pipeline's name, as the evolve's span names it.
    pub pipeline: &'a str,
    pub source: &'a dyn SourceConnector,
    pub sink: &'a dyn Sink,
    pub guard: &'a dyn CommitGuard,
    /// The lease epoch the sink's evolve is fenced with.
    pub owner_epoch: u64,
    pub tries: Retries,
    pub evolution: bool,
    /// Hears each evolve the sink applied, fully or degraded.
    pub observer: &'a dyn Observer,
}

impl Evolver<'_> {
    /// Channel C against the `cached` schema, then the classification. The inner `Err` halts the
    /// table: an unsafe change, a Safe one with evolution off, a dropped table, or a catalog read
    /// the source refuses for good (fail-safe, §3 C).
    ///
    /// # Errors
    /// The source's failure that says nothing of the table, a transient one after
    /// `augment_attempts` tries (or at a drain): the caller reads the signal again once the
    /// source answers.
    pub async fn plan(
        &self,
        cached: &TableSchema,
        hint: &SchemaHint,
    ) -> Result<Result<Planned, HaltReason>, SourceError> {
        let attempts = self.tries.tuning.augment_attempts.max(1);
        let mut attempt = 0;
        let (delta, now) = loop {
            match self.source.augment(cached, hint).await {
                Ok(found) => break found,
                Err(SourceError::TableHalt { reason, .. }) => return Ok(Err(reason)),
                Err(e) if e.is_transient() && attempt + 1 < attempts => {
                    let delay = self.tries.tuning.source_backoff.delay(attempt);
                    if self.tries.wait(delay).await.is_err() {
                        return Err(e);
                    }
                    attempt += 1;
                }
                Err(SourceError::Permanent(e)) => {
                    return Ok(Err(HaltReason::UnsafeDdl {
                        detail: format!("the catalog read for a schema change failed: {e}"),
                    }));
                }
                Err(e) => return Err(e),
            }
        };
        let Some(now) = now else {
            return Ok(Err(HaltReason::TableDropped));
        };
        let mut safe = vec![];
        for (change, class) in classify(cached, &delta) {
            match class {
                DeltaClass::Unsafe(reason) => return Ok(Err(reason)),
                DeltaClass::Safe => safe.push(change),
                DeltaClass::Ignorable => {}
            }
        }
        if !safe.is_empty() && !self.evolution {
            return Ok(Err(HaltReason::EvolutionDisabled));
        }
        Ok(Ok(Planned { now, safe }))
    }

    /// The sink's evolve of the Safe changes, retried while it fails transiently. `Ok(Some)` is a
    /// degraded apply's warning; `Ok(Err)` halts the table. A trace of its own, which records how
    /// it ended.
    pub async fn evolve(
        &self,
        table: &TableRef,
        safe: Vec<SchemaChange>,
    ) -> Result<Result<Option<String>, HaltReason>, WorkerError> {
        let span = tracing::info_span!(
            parent: None,
            "schema.apply",
            pipeline = %self.pipeline,
            table = %table,
            changes = safe.len(),
            outcome = Empty,
        );
        let changes = safe.clone();
        let applied = self.apply(table, safe).instrument(span.clone()).await;
        let outcome = match &applied {
            Ok(Ok(None)) => {
                self.observer.schema_evolved(table, &changes, None);
                "applied"
            }
            Ok(Ok(Some(warning))) => {
                self.observer
                    .schema_evolved(table, &changes, Some(warning.as_str()));
                "degraded"
            }
            Ok(Err(_)) => "halted",
            Err(_) => "failed",
        };
        span.record("outcome", outcome);
        applied
    }

    async fn apply(
        &self,
        table: &TableRef,
        safe: Vec<SchemaChange>,
    ) -> Result<Result<Option<String>, HaltReason>, WorkerError> {
        let delta = SchemaDelta {
            table: table.clone(),
            changes: safe,
        };
        // Shown while it is retried, cleared however it ends: applied, halted, fenced, a lost
        // lease (DA-OPS-17).
        let mut shown = Retrying::new(&self.tries.status);
        let mut attempt = 0;
        loop {
            if !self.guard.may_commit() {
                return Err(WorkerError::LeaseLost);
            }
            match self.sink.evolve(table, &delta, self.owner_epoch).await {
                Ok(EvolveOutcome::Applied) => return Ok(Ok(None)),
                Ok(EvolveOutcome::Degraded { warning }) => {
                    return Ok(Ok(Some(format!("table {table}: {warning}"))));
                }
                Ok(EvolveOutcome::Unsupported { reason }) => {
                    return Ok(Err(HaltReason::EvolutionUnsupported { detail: reason }));
                }
                Ok(EvolveOutcome::Fenced { current_epoch }) => {
                    return Err(WorkerError::Fenced {
                        table: table.clone(),
                        current_epoch,
                    });
                }
                Err(SinkError::Transient { reason }) => {
                    shown.failed(&format!("table {table}: {reason}"));
                    let delay = self.tries.tuning.sink_backoff.delay(attempt);
                    self.tries.wait(delay).await?;
                    attempt += 1;
                }
                Err(SinkError::Permanent { reason }) => {
                    return Ok(Err(HaltReason::SinkRejected { detail: reason }));
                }
                Err(e) => return Err(WorkerError::Sink(e)),
            }
        }
    }
}
