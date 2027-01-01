//! `PgConnector`: the PostgreSQL source of one pipeline.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use async_trait::async_trait;
use data_avalanche_config::{
    Pipeline, Postgres, SlotOnOrphan, SourceChangeAction, SourceType, Tables, WriteMode,
    check_column_keys, check_table_set, check_unbounded_numeric,
};
use data_avalanche_core::{
    ChangeStream, Checkpoint, Chunk, HaltReason, HaltedTables, InFlightTxn, KeysetCursor,
    Preflight, Prepared, RescanReport, ResolvedTables, RetainedLog, Row, SchemaDelta, SchemaHint,
    SnapshotRead, SourceCapabilities, SourceConnector, SourceDetail, SourceEngine, SourceError,
    SourceOrigin, SourcePosition, TableRef, TableSchema,
};
use tokio::sync::Mutex;

use crate::catalog::{self, Described, Notes, table_key, table_schema};
use crate::connect::Connector;
use crate::position::parse_lsn;
use crate::types::TypeCatalog;

/// The oldest server the source supports (P-8).
pub const MIN_SERVER_VERSION: i32 = 140_000;

/// The settings a reload changes while the connector runs (config §1.2, class R).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Live {
    /// The replication connection's status interval, from the next stream.
    pub heartbeat: Duration,
    /// From the next prepare.
    pub slot_on_orphan: SlotOnOrphan,
    /// From the next prepare.
    pub source_change_action: SourceChangeAction,
    /// At the teardown.
    pub auto_cleanup: bool,
    /// `tables.include` and `tables.exclude`, from the next resolve: in place only while the
    /// table set they resolve to is the same (the pipeline restarts otherwise).
    pub include: Vec<String>,
    pub exclude: Vec<String>,
}

impl Live {
    fn of(pg: &Postgres, tables: &Tables) -> Self {
        Self {
            heartbeat: pg.heartbeat,
            slot_on_orphan: pg.slot_on_orphan,
            source_change_action: pg.source_change_action,
            auto_cleanup: pg.auto_cleanup,
            include: tables.include.clone(),
            exclude: tables.exclude.clone(),
        }
    }
}

/// The PostgreSQL source of one pipeline (roadmap §3.6). Built from the resolved pipeline
/// configuration; connections open on first use.
#[derive(Debug)]
pub struct PgConnector {
    pub(crate) pipeline: Pipeline,
    /// As built: a reload's settings are in `live`.
    pub(crate) pg: Postgres,
    pub(crate) conn: Connector,
    /// `pg_type` rows fetched so far.
    pub(crate) types: Mutex<TypeCatalog>,
    live: std::sync::Mutex<Live>,
    /// The last `re_query` fetch gave up waiting to see its transaction: the next ones wait a
    /// short time only, until one sees its own.
    pub(crate) unseen: AtomicBool,
}

impl PgConnector {
    /// Refuses a pipeline whose source isn't PostgreSQL, and TLS material that doesn't parse.
    pub fn new(pipeline: &Pipeline) -> Result<Self, SourceError> {
        let source = &pipeline.source;
        let pg = match (source.kind, &source.postgres) {
            (SourceType::Postgres, Some(pg)) => pg.clone(),
            _ => {
                return Err(SourceError::Permanent(format!(
                    "pipeline {}: the source isn't PostgreSQL",
                    pipeline.name
                )));
            }
        };
        Ok(Self {
            pipeline: pipeline.clone(),
            live: std::sync::Mutex::new(Live::of(&pg, &pipeline.tables)),
            unseen: AtomicBool::new(false),
            pg,
            conn: Connector::new(source)?,
            types: Mutex::new(TypeCatalog::new()),
        })
    }

    /// Whether a table without an identifier is tracked: in a changelog pipeline only, which logs
    /// its changes and never snapshots it.
    pub(crate) fn keyless(&self) -> bool {
        self.pipeline.sink.write_mode == WriteMode::Changelog
    }

    /// The reloadable settings in force.
    pub(crate) fn live(&self) -> Live {
        self.live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The pipeline-level start checks (config §11.2, `Schema_Change…` §9): the server is
    /// PostgreSQL 14 or newer with `wal_level = logical` (or `replica` on 19 and later), the
    /// database encoding is UTF8 (D-M5.8), the server is not a standby (in recovery), and the user
    /// can read the catalogs channels A/C/D query. A user without the `REPLICATION` attribute
    /// warns: a managed service may grant replication another way.
    pub async fn preflight(&self) -> Result<Preflight, SourceError> {
        let client = self.conn.client().await?;
        let row = self
            .conn
            .command(
                "preflight",
                client.query_one(
                    "SELECT current_setting('server_version_num')::int,
                            current_setting('server_version'),
                            current_setting('wal_level'),
                            pg_encoding_to_char(d.encoding),
                            r.rolreplication OR r.rolsuper,
                            has_table_privilege('pg_catalog.pg_class', 'SELECT')
                              AND has_table_privilege('pg_catalog.pg_attribute', 'SELECT')
                              AND has_table_privilege('pg_catalog.pg_index', 'SELECT')
                              AND has_table_privilege('pg_catalog.pg_type', 'SELECT')
                              AND has_table_privilege('pg_catalog.pg_namespace', 'SELECT'),
                            pg_is_in_recovery()
                       FROM pg_catalog.pg_database d, pg_catalog.pg_roles r
                      WHERE d.datname = current_database() AND r.rolname = current_user",
                    &[],
                ),
            )
            .await?;
        let (num, version, wal_level_setting, encoding, replication, catalogs, recovery): (
            i32,
            String,
            String,
            String,
            bool,
            bool,
            bool,
        ) = (
            row.get(0),
            row.get(1),
            row.get(2),
            row.get(3),
            row.get(4),
            row.get(5),
            row.get(6),
        );
        let refuse = |m: String| Err(SourceError::Permanent(m));
        if num < MIN_SERVER_VERSION {
            return refuse(format!(
                "PostgreSQL {version}: the source needs 14 or newer"
            ));
        }
        if let Err(m) = wal_level(num, &wal_level_setting) {
            return refuse(m);
        }
        if encoding != "UTF8" {
            return refuse(format!(
                "the database encoding is {encoding}; the source reads UTF8 databases only"
            ));
        }
        if !catalogs {
            return refuse(
                "the user can't SELECT from the system catalogs the schema channels read".into(),
            );
        }
        let mut warnings = vec![];
        if let Err(m) = standby(recovery) {
            return refuse(m);
        }
        if !replication {
            warnings.push(
                "the user has neither the REPLICATION attribute nor superuser; the replication connection may be refused".into(),
            );
        }
        let (id, timeline) = self
            .conn
            .command(
                "read the server's identity",
                crate::slot::server_identity(&client),
            )
            .await?;
        Ok(Preflight {
            server_version: version,
            warnings,
            server: Some(crate::slot::parse_identity(&id, &timeline)?),
            origin: Some(SourceOrigin {
                engine: SourceEngine::Postgres,
                server_id: None,
                binlog_base: None,
                topics: None,
            }),
        })
    }

    /// Describes `oids` and builds their schemas, fetching the types they use.
    pub(crate) async fn schemas(
        &self,
        oids: &[u32],
    ) -> Result<BTreeMap<u32, (Described, Result<(TableSchema, Notes), HaltReason>)>, SourceError>
    {
        let client = self.conn.client().await?;
        let described = self
            .conn
            .command("describe tables", catalog::describe(&client, oids))
            .await?;
        let mut types = self.types.lock().await;
        let type_oids: Vec<u32> = described
            .values()
            .flat_map(|d| d.columns.iter().map(|c| c.type_oid))
            .collect();
        self.conn
            .command(
                "load types",
                catalog::load_types(&client, type_oids, &mut types),
            )
            .await?;
        Ok(described
            .into_iter()
            .map(|(oid, d)| {
                let s = table_schema(&d, &self.pipeline.tables, &types, self.keyless());
                (oid, (d, s))
            })
            .collect())
    }

    /// Channel A (`Schema_Change…` §3): the include/exclude globs against the live catalog, each
    /// table checked (config §11.2). A table without an identifier (in a mirror pipeline), or a
    /// keyless one without REPLICA IDENTITY FULL or an index (in a changelog pipeline,
    /// [`KEYLESS_IDENTITY`](crate::KEYLESS_IDENTITY)), is skipped with a warning when a glob
    /// found it, and halts when its name was listed; every other problem halts the table.
    pub async fn resolve_tables(&self) -> Result<ResolvedTables, SourceError> {
        let relations = self.relations().await?;
        let live = self.live();
        let selection = catalog::select(&live.include, &live.exclude, &relations);
        let (mut out, unconstrained) = self.described(selection).await?;
        self.halt_filtered_tables(&mut out).await?;
        // Halted tables are in the set: their per-table config keys aren't stale (V-106).
        let resolved: Vec<TableRef> = out
            .tables
            .iter()
            .map(|s| s.table().clone())
            .chain(out.halted.iter().map(|(t, _)| t.clone()))
            .collect();
        let mut report = check_table_set(&self.pipeline, &resolved);
        report.extend(check_unbounded_numeric(&self.pipeline, &unconstrained));
        for s in &out.tables {
            let columns: Vec<&str> = s.columns().iter().map(|c| c.name.as_str()).collect();
            report.extend(check_column_keys(
                &self.pipeline,
                &table_key(s.table()),
                &columns,
            ));
        }
        // Every error, not the first (DA-SRC-17).
        if let Some(refusal) = report.refusal() {
            return Err(SourceError::Permanent(refusal));
        }
        out.warnings.extend(
            report
                .warnings
                .iter()
                .map(|w| format!("{} {}: {}", w.rule, w.path, w.message)),
        );
        Ok(out)
    }

    /// The tables of `selection`, described: each with its schema, or halted, or skipped (a
    /// table without an identifier that a glob found, or a keyless one with the
    /// [`KEYLESS_IDENTITY`](crate::KEYLESS_IDENTITY) refusal). Returns the unconstrained numeric
    /// columns too, for V-079.
    async fn described(
        &self,
        selection: catalog::Selection,
    ) -> Result<(ResolvedTables, Vec<(TableRef, String)>), SourceError> {
        let oids: Vec<u32> = selection.tables.iter().map(|(r, _)| r.oid).collect();
        let mut schemas = self.schemas(&oids).await?;
        let mut out = ResolvedTables {
            skipped: selection.skipped,
            halted: selection.halted,
            warnings: selection.warnings,
            ..ResolvedTables::default()
        };
        let mut unconstrained = vec![];
        for (relation, explicit) in selection.tables {
            let Some((_, result)) = schemas.remove(&relation.oid) else {
                continue; // dropped since it was listed
            };
            match result {
                Ok((schema, notes)) => {
                    let key = table_key(schema.table());
                    for (column, ty) in notes.read_as_text {
                        out.warnings
                            .push(format!("{key}.{column}: {ty} is read as text"));
                    }
                    for (column, collation) in notes.c_ordered_keys {
                        out.warnings.push(format!(
                            "{key}.{column}: the key's collation {collation} is nondeterministic, \
                             so snapshot chunks order it by \"C\": each chunk scans the table \
                             unless an index has ({column} COLLATE \"C\")"
                        ));
                    }
                    for (column, collation) in notes.index_ordered_otherwise {
                        out.warnings.push(format!(
                            "{key}.{column}: the key's index sorts it in {collation}, not in the \
                             column's own collation, which snapshot chunks order by: \
                             each chunk scans the table unless an index has ({column}) in its \
                             own collation"
                        ));
                    }
                    unconstrained.extend(
                        notes
                            .unconstrained
                            .into_iter()
                            .map(|c| (schema.table().clone(), c)),
                    );
                    out.tables.push(schema);
                }
                Err(HaltReason::NoIdentifier) if !explicit => out.skipped.push((
                    relation.table,
                    "no primary key and no tables.primary_key entry".into(),
                )),
                // A keyless table a glob found, whose replica identity would fail the source's
                // writes once published. Only an unlogged table and `KEYLESS_IDENTITY` give this
                // code here, and a glob-found table skips for either (config §11.2).
                Err(HaltReason::NotReplicable { reason }) if !explicit => {
                    out.skipped.push((relation.table, reason))
                }
                Err(reason) => out.halted.push((relation.table, reason)),
            }
        }
        Ok((out, unconstrained))
    }

    /// An on-demand snapshot's tables, by exact name (Data-Flow §On-Demand Snapshot): the
    /// config's patterns and its table-set checks don't apply.
    pub async fn describe_tables(
        &self,
        tables: &[TableRef],
    ) -> Result<ResolvedTables, SourceError> {
        let relations = self.relations().await?;
        Ok(self.described(catalog::named(tables, &relations)).await?.0)
    }

    async fn relations(&self) -> Result<Vec<catalog::Relation>, SourceError> {
        let client = self.conn.client().await?;
        self.conn
            .command("list tables", catalog::relations(&client))
            .await
            .map_err(Into::into)
    }

    /// `pg_class.reltuples` of `tables`, once the table was analyzed or vacuumed: before that it
    /// is `-1` (PostgreSQL 14 and later), and the table is left out, as one that isn't there.
    pub async fn row_estimates(
        &self,
        tables: &[TableRef],
    ) -> Result<BTreeMap<TableRef, u64>, SourceError> {
        if tables.is_empty() {
            return Ok(BTreeMap::new());
        }
        let schemas: Vec<&str> = tables.iter().map(|t| t.schema.as_str()).collect();
        let names: Vec<&str> = tables.iter().map(|t| t.name.as_str()).collect();
        let client = self.conn.client().await?;
        let rows = self
            .conn
            .command(
                "estimate the tables' rows",
                client.query(
                    "SELECT n.nspname, c.relname, c.reltuples::float8
                       FROM pg_catalog.pg_class c
                       JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                       JOIN unnest($1::text[], $2::text[]) AS w(s, t)
                         ON w.s = n.nspname AND w.t = c.relname
                      WHERE c.relkind IN ('r', 'p') AND c.reltuples >= 0",
                    &[&schemas, &names],
                ),
            )
            .await?;
        Ok(rows
            .iter()
            .map(|r| {
                let rows: f64 = r.get(2);
                (
                    TableRef::new(r.get::<_, String>(0), r.get::<_, String>(1)),
                    rows.round() as u64,
                )
            })
            .collect())
    }

    /// `pg_current_wal_lsn()`: a snapshot chunk's watermark (Snapshot_Resumability §1).
    pub async fn current_position(&self) -> Result<SourcePosition, SourceError> {
        let client = self.conn.client().await?;
        let row = self
            .conn
            .command(
                "current position",
                client.query_one("SELECT pg_current_wal_lsn()::text", &[]),
            )
            .await?;
        Ok(SourcePosition::Pg(parse_lsn(row.get(0))?))
    }
}

/// The first PostgreSQL version whose first logical slot turns logical decoding on at
/// `wal_level = replica` (`effective_wal_level`).
pub(crate) const REPLICA_DECODING_VERSION: i32 = 190_000;

/// `wal_level` for a logical source (DA-SRC-40): `logical` everywhere; `replica` from PostgreSQL
/// 19, where creating a logical slot (the pipeline's own included) raises `effective_wal_level`
/// to `logical` and dropping the last one lowers it (measured, `Source_Version_Support.md`
/// §2.1); `minimal` never. Older servers keep the old message word for word.
fn wal_level(server_version_num: i32, wal_level: &str) -> Result<(), String> {
    let replica_ok = server_version_num >= REPLICA_DECODING_VERSION;
    match wal_level {
        "logical" => Ok(()),
        "replica" if replica_ok => Ok(()),
        other => Err(format!(
            "wal_level is {other}; logical replication needs wal_level = logical{}",
            if replica_ok {
                ", or replica on PostgreSQL 19 and later"
            } else {
                ""
            }
        )),
    }
}

/// A standby (in recovery) as a source (DA-SRC-17), on every version: the source reads the
/// primary's WAL position (`pg_current_wal_lsn()`, refused during recovery) for the snapshot
/// watermark and the lag, and a managed publication's DDL fails on a read-only server. Refused by
/// name here, not by the server's error at the first chunk.
fn standby(in_recovery: bool) -> Result<(), String> {
    if in_recovery {
        return Err(
            "the server is a standby (in recovery); point the pipeline at its primary: the source \
             reads the primary's WAL position and may change the publication, which a standby \
             can't"
                .into(),
        );
    }
    Ok(())
}

/// The trait is the inherent methods of the modules: `catalog` and here (channel A), `slot`
/// (the lifecycle), `snapshot`, `stream`, `schema` (channels C and D).
#[async_trait]
impl SourceConnector for PgConnector {
    /// Keyset chunks; `re_query` reads the rows an UPDATE left TOASTed values unchanged in.
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            snapshot: SnapshotRead::Keyset,
            fetch_rows: true,
            unchanged_values: true,
        }
    }

    async fn preflight(&self) -> Result<Preflight, SourceError> {
        PgConnector::preflight(self).await
    }

    async fn resolve_tables(&self) -> Result<ResolvedTables, SourceError> {
        PgConnector::resolve_tables(self).await
    }

    async fn describe_tables(&self, tables: &[TableRef]) -> Result<ResolvedTables, SourceError> {
        PgConnector::describe_tables(self, tables).await
    }

    async fn prepare(
        &self,
        checkpoint: Option<&Checkpoint>,
        tables: &[TableRef],
    ) -> Result<Prepared, SourceError> {
        PgConnector::prepare(self, checkpoint, tables).await
    }

    async fn prepare_marked(
        &self,
        checkpoint: Option<&Checkpoint>,
        tables: &[TableRef],
        marked: Option<&SourcePosition>,
        _halted: &HaltedTables,
    ) -> Result<Prepared, SourceError> {
        PgConnector::prepare_marked(self, checkpoint, tables, marked).await
    }

    async fn reset_position(&self, lost: &Checkpoint) -> Result<Checkpoint, SourceError> {
        PgConnector::reset_position(self, lost).await
    }

    async fn retained(&self) -> Result<Option<RetainedLog>, SourceError> {
        PgConnector::retained(self).await
    }

    async fn detail(&self) -> Result<Option<SourceDetail>, SourceError> {
        PgConnector::detail(self).await
    }

    async fn current_position(&self) -> Result<SourcePosition, SourceError> {
        PgConnector::current_position(self).await
    }

    async fn in_flight(&self) -> Result<Option<Vec<InFlightTxn>>, SourceError> {
        PgConnector::in_flight(self).await
    }

    async fn row_estimates(
        &self,
        tables: &[TableRef],
    ) -> Result<BTreeMap<TableRef, u64>, SourceError> {
        PgConnector::row_estimates(self, tables).await
    }

    async fn read_chunk(
        &self,
        table: &TableSchema,
        after: Option<&KeysetCursor>,
        limit: usize,
    ) -> Result<Chunk, SourceError> {
        PgConnector::read_chunk(self, table, after, limit).await
    }

    async fn fetch_rows(
        &self,
        table: &TableSchema,
        keys: &[Row],
        xid: Option<u64>,
    ) -> Result<Vec<Row>, SourceError> {
        PgConnector::fetch_rows(self, table, keys, xid).await
    }

    async fn open_stream(
        &self,
        from: &Checkpoint,
        tables: &[TableSchema],
    ) -> Result<Box<dyn ChangeStream>, SourceError> {
        Ok(PgConnector::open_stream_at(self, from, tables).await?)
    }

    async fn end_other_reader(&self) -> Result<bool, SourceError> {
        PgConnector::end_other_reader(self).await
    }

    async fn augment(
        &self,
        cached: &TableSchema,
        hint: &SchemaHint,
    ) -> Result<(SchemaDelta, Option<TableSchema>), SourceError> {
        PgConnector::augment(self, cached, hint).await
    }

    async fn rescan(&self, known: &[TableSchema]) -> Result<RescanReport, SourceError> {
        PgConnector::rescan(self, known).await
    }

    async fn teardown(&self) -> Result<(), SourceError> {
        PgConnector::teardown(self).await
    }

    fn reconfigure(&self, pipeline: &dyn Any) {
        if let Some(p) = pipeline.downcast_ref::<Pipeline>()
            && let Some(pg) = p.source.postgres.as_ref()
        {
            *self.live.lock().unwrap_or_else(PoisonError::into_inner) = Live::of(pg, &p.tables);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use data_avalanche_config::SlotOnOrphan;

    use super::*;
    use crate::test_support::pipeline;

    /// `logical` everywhere; `replica` from PostgreSQL 19, whose first logical slot turns logical
    /// decoding on (DA-SRC-40); `minimal` never. Older servers keep the old message word for word.
    #[test]
    fn the_wal_level_is_logical_or_replica_from_19() {
        assert_eq!(wal_level(180_000, "logical"), Ok(()));
        assert_eq!(wal_level(190_000, "logical"), Ok(()));
        assert_eq!(wal_level(190_000, "replica"), Ok(()));
        assert_eq!(wal_level(200_000, "replica"), Ok(()));
        assert_eq!(
            wal_level(180_000, "replica"),
            Err("wal_level is replica; logical replication needs wal_level = logical".into())
        );
        assert_eq!(
            wal_level(140_000, "minimal"),
            Err("wal_level is minimal; logical replication needs wal_level = logical".into())
        );
        assert_eq!(
            wal_level(190_000, "minimal"),
            Err(
                "wal_level is minimal; logical replication needs wal_level = logical, \
                 or replica on PostgreSQL 19 and later"
                    .into()
            )
        );
    }

    #[test]
    fn a_standby_is_refused() {
        assert_eq!(standby(false), Ok(()));
        let e = standby(true).unwrap_err();
        assert!(
            e.starts_with("the server is a standby (in recovery)"),
            "{e}"
        );
        assert!(!e.contains("  "), "no run of spaces: {e}");
    }

    /// The declared capabilities (M21a): keyset chunks, rows read back, TOAST's unchanged values.
    #[test]
    fn a_connector_declares_keyset_chunks_and_re_query() {
        let c = PgConnector::new(&pipeline("public.t")).unwrap();
        assert_eq!(
            c.capabilities(),
            SourceCapabilities {
                snapshot: SnapshotRead::Keyset,
                fetch_rows: true,
                unchanged_values: true,
            }
        );
    }

    #[test]
    fn a_connector_is_a_source_connector() {
        let c: Box<dyn SourceConnector> =
            Box::new(PgConnector::new(&pipeline("public.t")).unwrap());
        drop(c);
    }

    #[test]
    fn only_postgres_pipelines() {
        let mut p = pipeline("public.t");
        assert!(PgConnector::new(&p).is_ok());
        p.source.postgres = None;
        let e = PgConnector::new(&p).unwrap_err();
        assert_eq!(
            e,
            SourceError::Permanent("pipeline p: the source isn't PostgreSQL".into())
        );
    }

    /// A reload's heartbeat, orphan policy, cleanup and table patterns reach the running
    /// connector; the slot, restart-only, stays, and what isn't a pipeline is ignored.
    #[test]
    fn a_reload_reaches_the_reloadable_settings() {
        let p = pipeline("public.t");
        let c = PgConnector::new(&p).unwrap();
        let mut next = p.clone();
        let pg = next.source.postgres.as_mut().unwrap();
        pg.heartbeat = Duration::from_secs(7);
        pg.slot_on_orphan = SlotOnOrphan::AdoptResnapshot;
        pg.source_change_action = SourceChangeAction::ReSnapshot;
        pg.auto_cleanup = true;
        pg.slot = "another_slot".into();
        next.tables.include = vec!["public.t".into(), "public.u".into()];
        next.tables.exclude = vec!["public.v".into()];
        c.reconfigure(&next);
        let live = Live {
            heartbeat: Duration::from_secs(7),
            slot_on_orphan: SlotOnOrphan::AdoptResnapshot,
            source_change_action: SourceChangeAction::ReSnapshot,
            auto_cleanup: true,
            include: vec!["public.t".into(), "public.u".into()],
            exclude: vec!["public.v".into()],
        };
        assert_eq!(c.live(), live);
        assert_eq!(c.pg.slot, "p_slot");
        c.reconfigure(&next.source);
        assert_eq!(c.live(), live, "a source block isn't a pipeline");
    }

    /// A teardown after a reload turned `auto_cleanup` off keeps the slot: it doesn't even
    /// connect (the server here doesn't answer).
    #[tokio::test]
    async fn a_teardown_after_a_reload_takes_its_auto_cleanup() {
        let mut p = pipeline("public.t");
        p.source.port = 1;
        p.source.postgres.as_mut().unwrap().auto_cleanup = true;
        let c = PgConnector::new(&p).unwrap();
        assert!(c.teardown().await.is_err(), "it connects to clean up");
        let mut next = p.clone();
        next.source.postgres.as_mut().unwrap().auto_cleanup = false;
        c.reconfigure(&next);
        c.teardown().await.unwrap();
    }
}
