//! Catalog reads over `information_schema` (`Schema_Change…` §3 channels A, C, D; config §11.2):
//! which tables of `source.db` the globs select, their columns and primary key, and each table's
//! schema and decode plans. MySQL table patterns and per-table keys are bare names (V-064).

use std::collections::BTreeMap;

use data_avalanche_config::{
    Tables, Tinyint1Detection, WriteMode, check_column_keys, check_partitioning, check_table_set,
    column_override, glob_match,
};
use data_avalanche_core::{
    ColumnSchema, HaltReason, ResolvedTables, SourceError, TableRef, TableSchema,
    first_reserved_collision,
};
use mysql_async::prelude::Queryable;

use crate::connector::MySqlConnector;
use crate::snapshot::ident;
use crate::types::{CatalogColumn, ColumnPlan, plan_column};

/// `ER_TABLEACCESS_DENIED_ERROR`, and `ER_NO_SUCH_TABLE`.
const DENIED: u16 = 1142;
const NO_SUCH_TABLE: u16 = 1146;

/// The status's word beside a `TABLE_DROPPED` halt of a table the server hides rather than
/// denies exists ([`MySqlConnector::hidden`], DA-SRC-36).
pub(crate) fn hidden_note(table: &TableRef) -> String {
    format!(
        "table {table}: it is gone from information_schema and the server refuses to read it \
         (1142): it was dropped, or the pipeline's user lost SELECT on it, and the server hides \
         which. It halts TABLE_DROPPED; if it still exists, grant SELECT on it again and \
         re-snapshot it with a snapshot job"
    )
}

/// A table the globs can select: `BASE TABLE`, or MariaDB's `SYSTEM VERSIONED`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    pub table: TableRef,
    pub versioned: bool,
}

/// What the globs selected.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Selection {
    /// Each table with `true` when a pattern without `*` named it.
    pub tables: Vec<(Listed, bool)>,
    pub skipped: Vec<(TableRef, String)>,
    pub halted: Vec<(TableRef, HaltReason)>,
    pub warnings: Vec<String>,
}

/// Why a system-versioned table isn't replicated.
const VERSIONED: &str = "a MariaDB system-versioned table: its history rows and period columns \
    aren't replicated (DROP SYSTEM VERSIONING, or exclude it)";

/// The tables an on-demand snapshot names, each by its exact name (Data-Flow §On-Demand
/// Snapshot), in the order given. A table of another database than `db` (`source.db`) isn't the
/// source's, a name the database lacks is skipped (`no such table`), and a system-versioned
/// table halts.
pub fn named(db: &str, tables: &[TableRef], listed: &[Listed]) -> Selection {
    let mut out = Selection::default();
    for t in tables {
        if t.schema != db {
            out.skipped
                .push((t.clone(), format!("not in source.db {db}")));
            continue;
        }
        let Some(l) = listed.iter().find(|l| &l.table == t) else {
            out.skipped.push((t.clone(), "no such table".into()));
            continue;
        };
        if l.versioned {
            out.halted.push((
                l.table.clone(),
                HaltReason::NotReplicable {
                    reason: VERSIONED.into(),
                },
            ));
        } else {
            out.tables.push((l.clone(), true));
        }
    }
    out
}

/// The table's config key: its bare name (V-064).
pub fn table_key(t: &TableRef) -> &str {
    &t.name
}

/// Applies `include` minus `exclude` to the database's tables. A system-versioned table halts
/// (`TABLE_NOT_REPLICABLE`) when its name was listed and is skipped with a warning when a glob
/// found it. An include pattern that matches nothing warns.
pub fn select(include: &[String], exclude: &[String], listed: &[Listed]) -> Selection {
    let mut out = Selection::default();
    for p in include {
        if !listed.iter().any(|l| glob_match(p, &l.table.name)) {
            out.warnings
                .push(format!("tables.include {p} matches no table"));
        }
    }
    for l in listed {
        let named = include
            .iter()
            .filter(|p| glob_match(p, &l.table.name))
            .map(|p| !p.contains('*'))
            .reduce(|a, b| a || b);
        let Some(explicit) = named else { continue };
        if exclude.iter().any(|p| glob_match(p, &l.table.name)) {
            continue;
        }
        if l.versioned {
            match explicit {
                true => out.halted.push((
                    l.table.clone(),
                    HaltReason::NotReplicable {
                        reason: VERSIONED.into(),
                    },
                )),
                false => out.skipped.push((l.table.clone(), VERSIONED.into())),
            }
            continue;
        }
        out.tables.push((l.clone(), explicit));
    }
    out
}

/// A table as the catalog describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Described {
    pub table: TableRef,
    /// In `ORDINAL_POSITION` order.
    pub columns: Vec<CatalogColumn>,
    pub primary_key: Vec<String>,
}

/// What planning a table noticed that isn't a halt.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Notes {
    /// Decimals wider than 38 digits kept as text: `(column, type)`.
    pub read_as_text: Vec<(String, String)>,
}

/// A planned table: its schema, and each column's decode plan in schema order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Planned {
    pub schema: TableSchema,
    pub plans: Vec<ColumnPlan>,
    pub notes: Notes,
}

/// A table's schema and plans, checked in this order (config §11.2): every column plans
/// ([`plan_column`]: overrides, charsets, decimal caps); the identifier (the
/// `tables.primary_key` entry, else the primary key) is non-empty, unless `keyless` (a changelog
/// pipeline's: the binlog's full row images carry a keyless table's rows whole, so it needs no
/// other rule; a mirror's keyless table halts on a reserved column name first, else
/// `NoIdentifier`); it passes [`TableSchema::new`] (reserved names, usable identifier columns);
/// `tables.partitioning` fits the columns. An override
/// or a `primary_key` entry names its column without case, as MySQL compares column names
/// (DA-SRC-35); the schema keeps the catalog's spelling.
pub fn plan_table(
    d: &Described,
    tables: &Tables,
    tinyint1_as_bool: bool,
    keyless: bool,
) -> Result<Planned, HaltReason> {
    let key = table_key(&d.table);
    let catalog = |name: &String| {
        d.columns
            .iter()
            .find(|c| c.name.to_lowercase() == name.to_lowercase())
            .map_or_else(|| name.clone(), |c| c.name.clone())
    };
    let identifier: Vec<String> = match tables.primary_key.get(key) {
        Some(entry) => entry.iter().map(catalog).collect(),
        None => d.primary_key.clone(),
    };
    let mut notes = Notes::default();
    let mut columns = Vec::with_capacity(d.columns.len());
    let mut plans = Vec::with_capacity(d.columns.len());
    for c in &d.columns {
        let over = column_override(tables, key, &c.name, true);
        let p = plan_column(
            c,
            tinyint1_as_bool,
            tables.numeric_overflow_action,
            over,
            identifier.contains(&c.name),
        )?;
        if let Some(t) = &p.read_as_text {
            notes.read_as_text.push((c.name.clone(), t.clone()));
        }
        columns.push(ColumnSchema {
            name: c.name.clone(),
            value_type: p.value_type.clone(),
            logical: p.logical.clone(),
            nullable: c.nullable,
            source_type: c.source_type(),
            source_ordinal: Some(c.ordinal as i32),
        });
        plans.push(p);
    }
    // A mirror needs a key: what TableSchema::new checks first (a reserved name) still comes first.
    if identifier.is_empty() && !keyless {
        return Err(
            match first_reserved_collision(columns.iter().map(|c| c.name.as_str())) {
                Some(column) => HaltReason::ReservedColumnCollision {
                    column: column.to_owned(),
                },
                None => HaltReason::NoIdentifier,
            },
        );
    }
    let schema = TableSchema::new(d.table.clone(), columns, identifier)?;
    if let Some(fields) = tables.partitioning.get(key) {
        check_partitioning(&schema, fields)?;
    }
    Ok(Planned {
        schema,
        plans,
        notes,
    })
}

/// `information_schema` rows of one table name per query: an `IN` list this long at most.
const NAMES_PER_QUERY: usize = 500;

impl MySqlConnector {
    /// `tinyint1_as_bool` with `tinyint1_detection: information_schema` (config §9.2.2).
    pub(crate) fn tinyint1_as_bool(&self) -> bool {
        self.mysql.tinyint1_as_bool
            && self.mysql.tinyint1_detection == Tinyint1Detection::InformationSchema
    }

    /// Whether a table without an identifier is tracked: in a changelog pipeline only, which logs
    /// its changes and never snapshots it.
    pub(crate) fn keyless(&self) -> bool {
        self.pipeline.sink.write_mode == WriteMode::Changelog
    }

    /// The tables of `source.db` the globs can select.
    pub async fn list_tables(&self) -> Result<Vec<Listed>, SourceError> {
        let db = self.pipeline.source.db().to_owned();
        let rows: Vec<(String, String)> = self
            .conn
            .command("list tables", move |c| {
                Box::pin(async move {
                    c.exec(
                        "SELECT TABLE_NAME, TABLE_TYPE FROM information_schema.TABLES
                          WHERE TABLE_SCHEMA = ? AND TABLE_TYPE IN ('BASE TABLE', 'SYSTEM VERSIONED')
                          ORDER BY TABLE_NAME",
                        (db,),
                    )
                    .await
                })
            })
            .await?;
        Ok(rows
            .into_iter()
            .map(|(name, kind)| Listed {
                table: TableRef::new(self.pipeline.source.db().to_owned(), name),
                versioned: kind == "SYSTEM VERSIONED",
            })
            .collect())
    }

    /// The columns and primary keys of the tables named `names` in `source.db`; a table that
    /// isn't there (dropped since it was listed) is left out.
    pub async fn describe(
        &self,
        names: &[String],
    ) -> Result<BTreeMap<String, Described>, SourceError> {
        let mut out: BTreeMap<String, Described> = BTreeMap::new();
        for chunk in names.chunks(NAMES_PER_QUERY) {
            let db = self.pipeline.source.db().to_owned();
            let list = vec!["?"; chunk.len()].join(", ");
            let mut params: Vec<mysql_async::Value> = vec![db.clone().into()];
            params.extend(chunk.iter().map(|n| n.clone().into()));
            let keys_params = params.clone();
            let (columns, keys): (Vec<mysql_async::Row>, Vec<(String, String)>) = self
                .conn
                .command("describe tables", move |c| {
                    Box::pin(async move {
                        let columns = c
                            .exec(
                                format!(
                                    "SELECT TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION, DATA_TYPE,
                                            COLUMN_TYPE, CHARACTER_SET_NAME, NUMERIC_PRECISION,
                                            NUMERIC_SCALE, DATETIME_PRECISION,
                                            CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE, COLLATION_NAME
                                       FROM information_schema.COLUMNS
                                      WHERE TABLE_SCHEMA = ? AND TABLE_NAME IN ({list})
                                      ORDER BY TABLE_NAME, ORDINAL_POSITION"
                                ),
                                params,
                            )
                            .await?;
                        let keys = c
                            .exec(
                                format!(
                                    "SELECT TABLE_NAME, COLUMN_NAME
                                       FROM information_schema.KEY_COLUMN_USAGE
                                      WHERE TABLE_SCHEMA = ? AND TABLE_NAME IN ({list})
                                        AND CONSTRAINT_NAME = 'PRIMARY'
                                      ORDER BY TABLE_NAME, ORDINAL_POSITION"
                                ),
                                keys_params,
                            )
                            .await?;
                        Ok((columns, keys))
                    })
                })
                .await?;
            for r in columns {
                let table: String = r.get(0).unwrap_or_default();
                let d = out.entry(table.clone()).or_insert_with(|| Described {
                    table: TableRef::new(db.clone(), table),
                    columns: vec![],
                    primary_key: vec![],
                });
                d.columns.push(CatalogColumn {
                    name: r.get(1).unwrap_or_default(),
                    ordinal: r.get(2).unwrap_or_default(),
                    data_type: r
                        .get::<String, _>(3)
                        .unwrap_or_default()
                        .to_ascii_lowercase(),
                    // As the server spells it: ENUM and SET labels keep their case.
                    column_type: r.get(4).unwrap_or_default(),
                    charset: r.get(5).flatten(),
                    precision: r.get(6).flatten(),
                    scale: r.get(7).flatten(),
                    fsp: r.get(8).flatten(),
                    max_length: r.get(9).flatten(),
                    nullable: r.get::<String, _>(10).is_some_and(|n| n == "YES"),
                    collation: r.get(11).flatten(),
                });
            }
            for (table, column) in keys {
                if let Some(d) = out.get_mut(&table) {
                    d.primary_key.push(column);
                }
            }
        }
        Ok(out)
    }

    /// Whether `table`, gone from `information_schema`, may only be hidden from the pipeline's
    /// user: the server refuses a `SELECT` on it (1142) rather than saying it doesn't exist
    /// (1146). For a user without a database-level privilege MySQL and MariaDB answer 1142 for a
    /// dropped table too, so the two can't be told apart then (measured on MySQL 8.4 and MariaDB
    /// 11.8, DA-SRC-36). The probe only decides whether to add a warning, so it never fails: any
    /// other answer (1049 for a dropped schema, 1044, a lost connection) reads as not hidden and
    /// is logged, and the table is reported dropped all the same.
    pub(crate) async fn hidden(&self, table: &TableRef) -> bool {
        let sql = format!(
            "SELECT 1 FROM {}.{} LIMIT 0",
            ident(&table.schema),
            ident(&table.name)
        );
        let probed = self
            .conn
            .command("probe a table gone from the catalog", move |c| {
                Box::pin(async move {
                    match c.query_drop(sql).await {
                        Err(mysql_async::Error::Server(e)) if e.code == DENIED => Ok(true),
                        Err(mysql_async::Error::Server(e)) if e.code == NO_SUCH_TABLE => Ok(false),
                        // Readable after all: the catalog was read before a create.
                        Ok(()) => Ok(false),
                        Err(e) => Err(e),
                    }
                })
            })
            .await;
        probed.unwrap_or_else(|e| {
            tracing::warn!(%table, error = %e, "the probe of a table gone from the catalog failed: not reported as hidden");
            false
        })
    }

    /// Channel A: the configured table set, resolved against the catalog and checked (config
    /// §11.2): a table a glob found without a primary key (and no `tables.primary_key` entry) is
    /// skipped with a warning; one named without a glob halts.
    pub async fn resolve_tables(&self) -> Result<ResolvedTables, SourceError> {
        let listed = self.list_tables().await?;
        let live = self.live();
        let selection = select(&live.include, &live.exclude, &listed);
        let mut out = self.described(selection).await?;
        // Halted tables are in the set: their per-table config keys aren't stale (V-106).
        let resolved: Vec<TableRef> = out
            .tables
            .iter()
            .map(|s| s.table().clone())
            .chain(out.halted.iter().map(|(t, _)| t.clone()))
            .collect();
        let report = check_table_set(&self.pipeline, &resolved);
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
    /// table without a primary key that a glob found).
    async fn described(&self, selection: Selection) -> Result<ResolvedTables, SourceError> {
        let names: Vec<String> = selection
            .tables
            .iter()
            .map(|(l, _)| l.table.name.clone())
            .collect();
        let mut described = self.describe(&names).await?;
        let mut out = ResolvedTables {
            skipped: selection.skipped,
            halted: selection.halted,
            warnings: selection.warnings,
            ..ResolvedTables::default()
        };
        for (listed, explicit) in selection.tables {
            let Some(d) = described.remove(&listed.table.name) else {
                continue; // dropped since it was listed
            };
            match plan_table(
                &d,
                &self.pipeline.tables,
                self.tinyint1_as_bool(),
                self.keyless(),
            ) {
                Ok(p) => {
                    let columns: Vec<&str> =
                        p.schema.columns().iter().map(|c| c.name.as_str()).collect();
                    let keys =
                        check_column_keys(&self.pipeline, table_key(&listed.table), &columns);
                    out.warnings.extend(
                        keys.iter()
                            .map(|w| format!("{} {}: {}", w.rule, w.path, w.message)),
                    );
                    for (column, ty) in p.notes.read_as_text {
                        out.warnings.push(format!(
                            "{}.{column}: {ty} is wider than 38 digits and is read as text",
                            listed.table.name
                        ));
                    }
                    out.tables.push(p.schema);
                }
                Err(HaltReason::NoIdentifier) if !explicit => out.skipped.push((
                    listed.table,
                    "no primary key and no tables.primary_key entry".into(),
                )),
                Err(reason) => out.halted.push((listed.table, reason)),
            }
        }
        Ok(out)
    }

    /// `information_schema.TABLES.TABLE_ROWS` of the tables of `source.db` among `tables`: InnoDB's
    /// is a sampled estimate, which MySQL may cache (`information_schema_stats_expiry`). A table of
    /// another database, or with none (NULL), is left out.
    pub async fn row_estimates(
        &self,
        tables: &[TableRef],
    ) -> Result<BTreeMap<TableRef, u64>, SourceError> {
        let db = self.pipeline.source.db().to_owned();
        let names: Vec<String> = tables
            .iter()
            .filter(|t| t.schema == db)
            .map(|t| t.name.clone())
            .collect();
        let mut out = BTreeMap::new();
        for chunk in names.chunks(NAMES_PER_QUERY) {
            let list = vec!["?"; chunk.len()].join(", ");
            let mut params: Vec<mysql_async::Value> = vec![db.clone().into()];
            params.extend(chunk.iter().map(|n| n.clone().into()));
            let rows: Vec<(String, Option<u64>)> = self
                .conn
                .command("estimate the tables' rows", move |c| {
                    Box::pin(async move {
                        c.exec(
                            format!(
                                "SELECT TABLE_NAME, TABLE_ROWS FROM information_schema.TABLES
                                  WHERE TABLE_SCHEMA = ? AND TABLE_NAME IN ({list})"
                            ),
                            params,
                        )
                        .await
                    })
                })
                .await?;
            out.extend(
                rows.into_iter()
                    .filter_map(|(name, rows)| Some((TableRef::new(db.clone(), name), rows?))),
            );
        }
        Ok(out)
    }

    /// An on-demand snapshot's tables, by exact name (Data-Flow §On-Demand Snapshot): the
    /// config's patterns and its table-set checks don't apply.
    pub async fn describe_tables(
        &self,
        tables: &[TableRef],
    ) -> Result<ResolvedTables, SourceError> {
        let listed = self.list_tables().await?;
        self.described(named(self.pipeline.source.db(), tables, &listed))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listed(name: &str, versioned: bool) -> Listed {
        Listed {
            table: TableRef::new("shop", name),
            versioned,
        }
    }

    fn strings(s: &[&str]) -> Vec<String> {
        s.iter().map(|x| x.to_string()).collect()
    }

    #[test]
    fn globs_select_bare_names() {
        let all = [
            listed("orders", false),
            listed("order_items", false),
            listed("audit", false),
            listed("history", true),
        ];
        let s = select(
            &strings(&["order*", "audit", "nope"]),
            &strings(&["*_items"]),
            &all,
        );
        assert_eq!(
            s.tables,
            vec![
                (listed("orders", false), false),
                (listed("audit", false), true)
            ]
        );
        assert_eq!(s.warnings, ["tables.include nope matches no table"]);
        // A system-versioned table: halted when named, skipped when a glob found it.
        let named = select(&strings(&["history"]), &[], &all);
        assert!(matches!(
            named.halted[0].1,
            HaltReason::NotReplicable { .. }
        ));
        let globbed = select(&strings(&["*"]), &[], &all);
        assert_eq!(globbed.skipped.len(), 1);
        assert_eq!(globbed.tables.len(), 3);
    }

    /// `tables` of a pipeline reading `shop.t`, with no other key.
    fn tables() -> Tables {
        let yaml = r#"
config_version: 1
globals:
  state: { bucket: app-state }
pipelines:
  p:
    id: p
    source: { type: mysql, host: db.example.com, db: shop, user: cdc, password: pw, mysql: {} }
    tables: { include: [t] }
    sink: { type: delta, bucket: lake, delta: {} }
"#;
        let keys = data_avalanche_config::FingerprintKey::from_bytes([1; 32]);
        data_avalanche_config::load_str(yaml, &BTreeMap::new(), &keys)
            .unwrap_or_else(|r| panic!("test pipeline: {r:?}"))
            .config
            .pipelines
            .into_values()
            .next()
            .unwrap()
            .tables
    }

    /// `shop.t` without a primary key, of `int` columns named `names`.
    fn keyless_table(names: &[&str]) -> Described {
        let columns = names
            .iter()
            .enumerate()
            .map(|(i, name)| CatalogColumn {
                name: (*name).into(),
                data_type: "int".into(),
                column_type: "int".into(),
                ordinal: i as u32 + 1,
                nullable: true,
                ..CatalogColumn::default()
            })
            .collect();
        Described {
            table: TableRef::new("shop", "t"),
            columns,
            primary_key: vec![],
        }
    }

    /// M20a: a mirror (`keyless = false`) halts a table without a primary key on a column named
    /// like a lineage column before the missing key, as `TableSchema::new` checks a reserved name
    /// first; without such a column, on the missing key. As the PostgreSQL test of this name.
    #[test]
    fn a_mirrors_keyless_table_halts_on_a_reserved_name_before_the_missing_key() {
        let reserved = keyless_table(&["a", "_op"]);
        assert_eq!(
            plan_table(&reserved, &tables(), true, false).unwrap_err(),
            HaltReason::ReservedColumnCollision {
                column: "_op".into()
            }
        );
        let plain = keyless_table(&["a"]);
        assert_eq!(
            plan_table(&plain, &tables(), true, false).unwrap_err(),
            HaltReason::NoIdentifier
        );
        // A changelog pipeline tracks the plain one keyless.
        let planned = plan_table(&plain, &tables(), true, true).unwrap();
        assert!(planned.schema.is_keyless());
    }

    /// An on-demand snapshot names its tables exactly, whatever the config's patterns say; a
    /// table of another database isn't the source's.
    #[test]
    fn named_tables_are_selected_by_their_exact_names() {
        let all = [listed("orders", false), listed("history", true)];
        let s = named(
            "shop",
            &[
                TableRef::new("shop", "orders"),
                TableRef::new("shop", "history"),
                TableRef::new("shop", "gone"),
                TableRef::new("other", "orders"),
            ],
            &all,
        );
        assert_eq!(s.tables, vec![(listed("orders", false), true)]);
        assert!(matches!(s.halted[0].1, HaltReason::NotReplicable { .. }));
        assert_eq!(
            s.skipped,
            vec![
                (TableRef::new("shop", "gone"), "no such table".to_string()),
                (
                    TableRef::new("other", "orders"),
                    "not in source.db shop".to_string()
                ),
            ]
        );
    }
}
