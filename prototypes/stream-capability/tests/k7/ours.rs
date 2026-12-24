//! Our own source on a probe's fixture (K7, K12): resolve, prepare, open the stream, and read
//! each table's events into a `TableLog` committed per transaction.

use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use data_avalanche_core::{
    ChangeStream, Checkpoint, ColumnSchema, ColumnValueType, PositionRange, SchemaHint,
    SourceConnector, SourcePosition, StartPlan, StreamItem, TableChangeLog, TableRef, TableSchema,
};
use data_avalanche_pipeline::{Lineage, TableLog};

/// Resolve, prepare (a first start: creates PostgreSQL's slot and publication), open the stream
/// at the plan's position, as `source-pg/tests/pg/common.rs` does.
pub async fn start_ours(
    c: &dyn SourceConnector,
) -> Result<(Box<dyn ChangeStream>, Vec<TableSchema>, SourcePosition)> {
    let r = c.resolve_tables().await?;
    if !r.halted.is_empty() || !r.skipped.is_empty() {
        bail!("tables halted {:?}, skipped {:?}", r.halted, r.skipped);
    }
    let refs: Vec<TableRef> = r.tables.iter().map(|t| t.table().clone()).collect();
    let p = c.prepare(None, &refs).await?;
    let StartPlan::Snapshot { from, .. } = p.plan else {
        bail!("a first start snapshots: {:?}", p.plan)
    };
    let at = Checkpoint {
        position: from.clone(),
        server: p.server.clone(),
    };
    let s = c.open_stream(&at, &r.tables).await?;
    Ok((s, r.tables, from))
}

/// Reads until `commits` transactions with changes have committed, each table's events in a
/// `TableLog` committed per transaction, then flushes each table's log.
pub async fn read_ours(
    s: &mut Box<dyn ChangeStream>,
    tables: &[TableSchema],
    from: &SourcePosition,
    lineage: &Lineage,
    commits: usize,
    timeout: Duration,
) -> Result<Vec<TableChangeLog>> {
    let mut logs: Vec<(TableRef, TableLog, Option<SourcePosition>)> = tables
        .iter()
        .map(|t| (t.table().clone(), TableLog::new(t.clone()), None))
        .collect();
    let (mut txn, mut seen, mut last) = (None, 0, from.clone());
    let deadline = tokio::time::Instant::now() + timeout;
    while seen < commits {
        let item = tokio::time::timeout_at(deadline, s.next())
            .await
            .map_err(|_| anyhow!("{seen}/{commits} commits of ours after {timeout:?}"))??;
        match item {
            StreamItem::KeepAlive(_) => {}
            StreamItem::Begin { txn: t, .. } => txn = Some(t),
            StreamItem::Change(e) => {
                let (_, log, _) = logs
                    .iter_mut()
                    .find(|(t, _, _)| *t == e.table)
                    .ok_or_else(|| anyhow!("a change of {} isn't a fixture's", e.table))?;
                log.apply(&e)?;
            }
            StreamItem::Commit(b) => {
                let t = txn
                    .take()
                    .ok_or_else(|| anyhow!("a commit without a begin"))?;
                let mut wrote = false;
                for (_, log, last_change) in &mut logs {
                    if log.open_events() > 0 {
                        wrote = true;
                        *last_change = Some(b.commit_pos.clone());
                    }
                    log.commit_txn(&t, &b.commit_pos, true);
                }
                last = b.commit_pos;
                seen += usize::from(wrote);
            }
            // PostgreSQL signals at every Relation message of a `REPLICA IDENTITY FULL` table;
            // the worker re-describes it and finds nothing changed. Here: the same names and
            // types as resolved, or the fixture changed under the probe.
            StreamItem::SchemaSignal {
                table,
                hint: SchemaHint::Columns(cols),
                ..
            } => {
                let (_, log, _) = logs
                    .iter()
                    .find(|(t, _, _)| *t == table)
                    .ok_or_else(|| anyhow!("a signal for {table} isn't a fixture's"))?;
                let shape = |c: &[ColumnSchema]| -> Vec<(String, ColumnValueType)> {
                    c.iter()
                        .map(|c| (c.name.clone(), c.value_type.clone()))
                        .collect()
                };
                if shape(&cols) != shape(log.schema().columns()) {
                    bail!("{table}'s shape changed: {cols:?}");
                }
            }
            other => bail!("our stream sent {other:?}"),
        }
    }
    Ok(logs
        .into_iter()
        .map(|(_, mut log, last_change)| {
            let range = PositionRange {
                start: from.clone(),
                end: last.clone(),
                last_change: last_change.unwrap_or_else(|| from.clone()),
            };
            log.flush(lineage, range, None)
        })
        .collect())
}
