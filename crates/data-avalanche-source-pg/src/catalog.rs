//! Catalog reads (`Schema_Change…` §3 channels A, C, D; config §11.2): which tables the globs
//! select, their columns, identifier and replica identity, and the `pg_type` rows the planner needs.

use std::collections::{BTreeMap, HashMap};

use data_avalanche_config::{Tables, check_partitioning};
use data_avalanche_core::{
    ColumnSchema, HaltReason, TableRef, TableSchema, first_reserved_collision,
};
use tokio_postgres::Client;

use crate::types::{TypeCatalog, TypeInfo, missing, plan_column};
use crate::value::Decode;

pub use data_avalanche_config::glob_match;

/// A PostgreSQL include/exclude pattern (`schema.table`, V-117) against a table.
pub fn pattern_matches(pattern: &str, table: &TableRef) -> bool {
    match pattern.split_once('.') {
        Some((s, t)) => glob_match(s, &table.schema) && glob_match(t, &table.name),
        None => false,
    }
}

/// A `pg_class` row the globs can select.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    pub oid: u32,
    pub table: TableRef,
    /// `r` table (including a leaf partition), `p` partitioned table.
    pub kind: u8,
    /// `relpersistence = 'p'`. PostgreSQL doesn't replicate an unlogged table.
    pub logged: bool,
}

/// What the globs selected.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Selection {
    /// Tables to describe; `true` when a pattern without `*` named the table.
    pub tables: Vec<(Relation, bool)>,
    pub skipped: Vec<(TableRef, String)>,
    /// Named tables the source can't replicate.
    pub halted: Vec<(TableRef, HaltReason)>,
    pub warnings: Vec<String>,
}

/// Applies `include` minus `exclude` to the catalog's tables. A partitioned parent isn't a table
/// of its own (Q-M5-5): it is skipped with a warning naming its partitions as the way to track
/// it. An unlogged table isn't replicated by PostgreSQL: skipped with a warning when a glob found
/// it, halted (`TABLE_NOT_REPLICABLE`) when its name was listed. An include pattern that matches
/// nothing warns.
pub fn select(include: &[String], exclude: &[String], relations: &[Relation]) -> Selection {
    let mut out = Selection::default();
    for p in include {
        if !relations.iter().any(|r| pattern_matches(p, &r.table)) {
            out.warnings
                .push(format!("tables.include {p} matches no table"));
        }
    }
    for r in relations {
        let named = include
            .iter()
            .filter(|p| pattern_matches(p, &r.table))
            .map(|p| !p.contains('*'))
            .reduce(|a, b| a || b);
        let Some(explicit) = named else { continue };
        if exclude.iter().any(|p| pattern_matches(p, &r.table)) {
            continue;
        }
        if r.kind == b'p' {
            out.skipped.push((r.table.clone(), PARTITIONED.into()));
            continue;
        }
        if !r.logged {
            let why = UNLOGGED;
            if explicit {
                out.halted.push((
                    r.table.clone(),
                    HaltReason::NotReplicable { reason: why.into() },
                ));
            } else {
                out.skipped.push((r.table.clone(), why.into()));
            }
            continue;
        }
        out.tables.push((r.clone(), explicit));
    }
    out
}

/// The tables an on-demand snapshot names, each by its exact name (Data-Flow §On-Demand
/// Snapshot), in the order given. A name the catalog lacks is skipped (`no such table`), a
/// partitioned parent is skipped as [`select`] skips it, and an unlogged table halts.
pub fn named(tables: &[TableRef], relations: &[Relation]) -> Selection {
    let mut out = Selection::default();
    for t in tables {
        let Some(r) = relations.iter().find(|r| &r.table == t) else {
            out.skipped.push((t.clone(), "no such table".into()));
            continue;
        };
        if r.kind == b'p' {
            out.skipped.push((r.table.clone(), PARTITIONED.into()));
        } else if !r.logged {
            out.halted.push((
                r.table.clone(),
                HaltReason::NotReplicable {
                    reason: UNLOGGED.into(),
                },
            ));
        } else {
            out.tables.push((r.clone(), true));
        }
    }
    out
}

/// Why a partitioned parent isn't a table of its own.
const PARTITIONED: &str =
    "a partitioned table: its changes arrive under its partitions; include those";

/// One live, stored column (`attnum > 0`, not dropped, not generated: generated columns aren't in
/// the stream).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attribute {
    pub attnum: i16,
    pub name: String,
    pub type_oid: u32,
    pub typmod: i32,
    pub not_null: bool,
    /// `format_type(atttypid, atttypmod)`.
    pub type_text: String,
    /// The column's collation when it is nondeterministic: a snapshot orders such a key column
    /// by `"C"` (Snapshot_Resumability §2).
    pub nondeterministic: Option<String>,
}

/// Why an unlogged table isn't replicated.
const UNLOGGED: &str =
    "an unlogged table: PostgreSQL doesn't replicate it (ALTER TABLE … SET LOGGED)";

/// Why a keyless table whose replica identity is the default (no primary key to send) or `NOTHING`
/// isn't replicated: published, its UPDATEs and DELETEs would fail at the source.
pub const KEYLESS_IDENTITY: &str = "a table without a primary key needs REPLICA IDENTITY FULL or \
     USING INDEX: published without it, its UPDATEs and DELETEs fail at the source (ALTER TABLE … \
     REPLICA IDENTITY FULL)";

/// A table as the catalog describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Described {
    pub oid: u32,
    pub table: TableRef,
    /// `relreplident`: `d` default (the primary key), `n` nothing, `f` full, `i` index.
    pub replica_identity: u8,
    /// `relpersistence = 'p'`: an unlogged table isn't replicated, so it doesn't plan.
    pub logged: bool,
    pub columns: Vec<Attribute>,
    pub primary_key: Vec<String>,
    /// The columns of the `REPLICA IDENTITY USING INDEX` index.
    pub identity_index: Vec<String>,
    /// The key columns the primary key's or the replica identity's index sorts in another
    /// collation than the column's own: `(column, the index's collation)`.
    pub index_collations: Vec<(String, String)>,
}

/// The table's config keys: `schema.table` (config §9.3).
pub fn table_key(t: &TableRef) -> String {
    format!("{}.{}", t.schema, t.name)
}

/// What building a schema noticed that isn't a halt.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Notes {
    /// Columns of types kept as text with a warning: `(column, type)`.
    pub read_as_text: Vec<(String, String)>,
    /// `numeric` columns without a declared precision (V-079).
    pub unconstrained: Vec<String>,
    /// Identifier columns in a nondeterministic collation: `(column, collation)`. Snapshot chunks
    /// order them by `"C"`, which their index doesn't serve.
    pub c_ordered_keys: Vec<(String, String)>,
    /// Identifier columns in a deterministic collation that their key index sorts in another
    /// (`COLLATE "C"`): `(column, the index's collation)`. Snapshot chunks order them by
    /// their own, which that index doesn't serve (DA-SRC-15).
    pub index_ordered_otherwise: Vec<(String, String)>,
}

/// The replica identity's columns.
fn identity_columns(d: &Described) -> Vec<&str> {
    match d.replica_identity {
        b'f' => d.columns.iter().map(|c| c.name.as_str()).collect(),
        b'i' => d.identity_index.iter().map(String::as_str).collect(),
        b'd' => d.primary_key.iter().map(String::as_str).collect(),
        _ => vec![],
    }
}

/// A table's schema, checked in this order (config §11.2): every column plans
/// ([`plan_column`]: overrides, numeric caps); the identifier (the `tables.primary_key` entry,
/// else the primary key): no identifier column is a `bit`, `varbit` or PostGIS one, whose value
/// doesn't read back as its type's text for a snapshot's cursor (DA-SRC-14; a `string` override
/// reads it as text, which does); the identifier is non-empty, unless `keyless` (a changelog
/// pipeline's: the table is then tracked without one; a mirror's keyless table halts on a reserved
/// column name first, else `NoIdentifier`); it passes [`TableSchema::new`] (reserved names, usable
/// identifier columns); a keyless table's REPLICA IDENTITY is FULL or an index, else it is
/// [`KEYLESS_IDENTITY`]; the identifier is inside the REPLICA IDENTITY; partition columns exist
/// and temporal transforms name temporal columns.
pub fn table_schema(
    d: &Described,
    tables: &Tables,
    types: &TypeCatalog,
    keyless: bool,
) -> Result<(TableSchema, Notes), HaltReason> {
    if !d.logged {
        return Err(HaltReason::NotReplicable {
            reason: UNLOGGED.into(),
        });
    }
    let key = table_key(&d.table);
    let mut notes = Notes::default();
    let mut columns = Vec::with_capacity(d.columns.len());
    let mut uncursored = vec![];
    for a in &d.columns {
        let over = tables
            .column_type_overrides
            .get(&format!("{key}.{}", a.name));
        let p = plan_column(
            &a.name,
            a.type_oid,
            a.typmod,
            types,
            tables.numeric_overflow_action,
            over,
        )?;
        if let Some(t) = p.read_as_text {
            notes.read_as_text.push((a.name.clone(), t));
        }
        if p.unconstrained_numeric {
            notes.unconstrained.push(a.name.clone());
        }
        if matches!(p.decode, Decode::Bit | Decode::VarBit | Decode::HexBytes) {
            uncursored.push((a.name.as_str(), a.type_text.as_str()));
        }
        columns.push(ColumnSchema {
            name: a.name.clone(),
            value_type: p.value_type,
            logical: p.logical,
            nullable: !a.not_null,
            source_type: a.type_text.clone(),
            source_ordinal: Some(i32::from(a.attnum)),
        });
    }
    let identifier = tables
        .primary_key
        .get(&key)
        .cloned()
        .unwrap_or_else(|| d.primary_key.clone());
    if let Some((column, kind)) = uncursored
        .iter()
        .find(|(c, _)| identifier.iter().any(|k| k == c))
    {
        return Err(HaltReason::IdentifierNotUsable {
            column: (*column).to_owned(),
            reason: format!(
                "a {kind} key can't resume a snapshot: its value doesn't read back as {kind}; key \
                 the table by other columns (tables.primary_key), or read the column as text \
                 (column_type_overrides: string)"
            ),
        });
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
    let schema =
        TableSchema::new(d.table.clone(), columns, identifier)?.with_source_id(d.oid.into());
    // FULL sends the whole old row; USING INDEX the index's columns.
    if schema.is_keyless() && !matches!(d.replica_identity, b'f' | b'i') {
        return Err(HaltReason::NotReplicable {
            reason: KEYLESS_IDENTITY.into(),
        });
    }
    let identity = identity_columns(d);
    let missing: Vec<String> = schema
        .identifier()
        .iter()
        .filter(|c| !identity.contains(&c.as_str()))
        .cloned()
        .collect();
    if !missing.is_empty() {
        return Err(HaltReason::IdentifierNotInReplicaIdentity { missing });
    }
    for k in schema.identifier() {
        let Some(a) = d.columns.iter().find(|a| &a.name == k) else {
            continue;
        };
        match &a.nondeterministic {
            Some(collation) => notes.c_ordered_keys.push((k.clone(), collation.clone())),
            None => {
                if let Some((_, other)) = d.index_collations.iter().find(|(c, _)| c == k) {
                    notes
                        .index_ordered_otherwise
                        .push((k.clone(), other.clone()));
                }
            }
        }
    }
    if let Some(fields) = tables.partitioning.get(&key) {
        check_partitioning(&schema, fields)?;
    }
    Ok((schema, notes))
}

/// The tables the globs can select: plain and partitioned tables outside the system schemas.
pub async fn relations(client: &Client) -> Result<Vec<Relation>, tokio_postgres::Error> {
    let rows = client
        .query(
            "SELECT c.oid, n.nspname, c.relname, c.relkind::text, c.relpersistence = 'p'
               FROM pg_catalog.pg_class c
               JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
              WHERE c.relkind IN ('r', 'p')
                AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
              ORDER BY n.nspname, c.relname",
            &[],
        )
        .await?;
    Ok(rows
        .iter()
        .map(|r| Relation {
            oid: r.get(0),
            table: TableRef::new(r.get::<_, String>(1), r.get::<_, String>(2)),
            kind: r.get::<_, String>(3).as_bytes()[0],
            logged: r.get(4),
        })
        .collect())
}

/// The OIDs of `tables` that still exist, by name.
pub async fn oids_by_name(
    client: &Client,
    tables: &[TableRef],
) -> Result<HashMap<TableRef, u32>, tokio_postgres::Error> {
    let schemas: Vec<&str> = tables.iter().map(|t| t.schema.as_str()).collect();
    let names: Vec<&str> = tables.iter().map(|t| t.name.as_str()).collect();
    let rows = client
        .query(
            "SELECT c.oid, n.nspname, c.relname
               FROM pg_catalog.pg_class c
               JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
               JOIN unnest($1::text[], $2::text[]) AS w(s, t) ON w.s = n.nspname AND w.t = c.relname
              WHERE c.relkind IN ('r', 'p')",
            &[&schemas, &names],
        )
        .await?;
    Ok(rows
        .iter()
        .map(|r| {
            (
                TableRef::new(r.get::<_, String>(1), r.get::<_, String>(2)),
                r.get(0),
            )
        })
        .collect())
}

/// Whether the column `a` (a `pg_attribute` row) holds no NULL. PostgreSQL 18 sets `attnotnull`
/// under a `NOT NULL … NOT VALID` constraint too, though rows from before it may still be NULL; an
/// unvalidated constraint counts as nullable. Before 18 no not-null constraint is catalogued, so
/// the test never matches.
pub(crate) const NOT_NULL: &str = "(a.attnotnull AND NOT EXISTS (
    SELECT 1 FROM pg_catalog.pg_constraint nn
     WHERE nn.conrelid = a.attrelid AND nn.contype = 'n' AND NOT nn.convalidated
       AND nn.conkey[1] = a.attnum))";

/// Describes the tables with these OIDs in one statement, so each table's columns and keys are of
/// one snapshot of the catalog: a column renamed between two would leave a key naming a column the
/// table doesn't have (DA-SRC-57). An OID with no table is left out (the table was dropped).
///
/// An index's key columns are its first `indnkeyatts`: `INCLUDE` columns follow them (DA-SRC-52).
pub async fn describe(
    client: &Client,
    oids: &[u32],
) -> Result<BTreeMap<u32, Described>, tokio_postgres::Error> {
    let rows = client
        .query(
            &format!(
                "SELECT c.oid, n.nspname, c.relname, c.relreplident::text, c.relpersistence = 'p',
                        cols.attnums, cols.names, cols.type_oids, cols.typmods, cols.not_null,
                        cols.type_texts, cols.nondeterministic,
                        k.indisprimary, k.indisreplident, k.key, k.columns, k.collations
                   FROM pg_catalog.pg_class c
                   JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                  CROSS JOIN LATERAL (
                       SELECT array_agg(a.attnum ORDER BY a.attnum) AS attnums,
                              array_agg(a.attname::text ORDER BY a.attnum) AS names,
                              array_agg(a.atttypid ORDER BY a.attnum) AS type_oids,
                              array_agg(a.atttypmod ORDER BY a.attnum) AS typmods,
                              array_agg({NOT_NULL} ORDER BY a.attnum) AS not_null,
                              array_agg(pg_catalog.format_type(a.atttypid, a.atttypmod)
                                        ORDER BY a.attnum) AS type_texts,
                              array_agg(CASE WHEN NOT co.collisdeterministic
                                             THEN co.collname::text END
                                        ORDER BY a.attnum) AS nondeterministic
                         FROM pg_catalog.pg_attribute a
                         LEFT JOIN pg_catalog.pg_collation co ON co.oid = a.attcollation
                        WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                          AND a.attgenerated = '') AS cols
                   LEFT JOIN LATERAL (
                       SELECT i.indisprimary, i.indisreplident, o.key, o.columns, o.collations
                         FROM pg_catalog.pg_index i
                        CROSS JOIN LATERAL (
                             SELECT array_agg(a.attname::text ORDER BY x.ord) AS key,
                                    array_agg(a.attname::text ORDER BY x.ord)
                                      FILTER (WHERE x.coll <> a.attcollation) AS columns,
                                    array_agg(co.collname::text ORDER BY x.ord)
                                      FILTER (WHERE x.coll <> a.attcollation) AS collations
                               FROM unnest(i.indkey::int2[], i.indcollation::oid[])
                                    WITH ORDINALITY AS x(attnum, coll, ord)
                               JOIN pg_catalog.pg_attribute a
                                 ON a.attrelid = i.indrelid AND a.attnum = x.attnum
                               LEFT JOIN pg_catalog.pg_collation co ON co.oid = x.coll
                              WHERE x.ord <= i.indnkeyatts) AS o
                        WHERE i.indrelid = c.oid AND (i.indisprimary OR i.indisreplident)) AS k
                     ON true
                  WHERE c.oid = ANY($1)"
            ),
            &[&oids],
        )
        .await?;
    let mut out: BTreeMap<u32, Described> = BTreeMap::new();
    for r in &rows {
        let oid: u32 = r.get(0);
        let d = out.entry(oid).or_insert_with(|| Described {
            oid,
            table: TableRef::new(r.get::<_, String>(1), r.get::<_, String>(2)),
            replica_identity: r.get::<_, String>(3).as_bytes()[0],
            logged: r.get(4),
            columns: attributes(r),
            primary_key: vec![],
            identity_index: vec![],
            index_collations: vec![],
        });
        // A table without a key or an identity index has one row, its index columns NULL.
        let Some(primary) = r.get::<_, Option<bool>>(12) else {
            continue;
        };
        let key: Vec<String> = r.get::<_, Option<_>>(14).unwrap_or_default();
        let other: Vec<String> = r.get::<_, Option<_>>(15).unwrap_or_default();
        let collations: Vec<String> = r.get::<_, Option<_>>(16).unwrap_or_default();
        for (column, collation) in other.into_iter().zip(collations) {
            if !d.index_collations.iter().any(|(c, _)| *c == column) {
                d.index_collations.push((column, collation));
            }
        }
        if primary {
            d.primary_key = key.clone();
        }
        if r.get(13) {
            d.identity_index = key;
        }
    }
    Ok(out)
}

/// The columns of a [`describe`] row, from its parallel arrays; none for a table without columns.
fn attributes(r: &tokio_postgres::Row) -> Vec<Attribute> {
    let attnums: Vec<i16> = r.get::<_, Option<_>>(5).unwrap_or_default();
    if attnums.is_empty() {
        return vec![];
    }
    let names: Vec<String> = r.get(6);
    let type_oids: Vec<u32> = r.get(7);
    let typmods: Vec<i32> = r.get(8);
    let not_null: Vec<bool> = r.get(9);
    let type_texts: Vec<String> = r.get(10);
    let nondeterministic: Vec<Option<String>> = r.get(11);
    attnums
        .into_iter()
        .zip(names)
        .zip(type_oids)
        .zip(typmods)
        .zip(not_null)
        .zip(type_texts)
        .zip(nondeterministic)
        .map(
            |((((((attnum, name), type_oid), typmod), not_null), type_text), nondeterministic)| {
                Attribute {
                    attnum,
                    name,
                    type_oid,
                    typmod,
                    not_null,
                    type_text,
                    nondeterministic,
                }
            },
        )
        .collect()
}

/// Adds the `pg_type` rows of `oids` and of everything they refer to (array elements, domain
/// bases) to `types`. Only types the planner doesn't know by OID are fetched.
pub async fn load_types(
    client: &Client,
    oids: impl IntoIterator<Item = u32>,
    types: &mut TypeCatalog,
) -> Result<(), tokio_postgres::Error> {
    let mut wanted: Vec<u32> = oids.into_iter().filter_map(|o| missing(o, types)).collect();
    wanted.sort_unstable();
    wanted.dedup();
    if wanted.is_empty() {
        return Ok(());
    }
    for r in client
        .query(
            "WITH RECURSIVE t(oid) AS (
                 SELECT unnest($1::oid[])
                 UNION
                 SELECT v.x FROM pg_catalog.pg_type p JOIN t ON p.oid = t.oid,
                        LATERAL (VALUES (p.typelem), (p.typbasetype)) AS v(x)
                  WHERE v.x <> 0)
             SELECT p.oid, p.typname, n.nspname, p.typtype::text, p.typcategory::text,
                    p.typelem, p.typbasetype, p.typtypmod, p.typdelim::text
               FROM pg_catalog.pg_type p
               JOIN pg_catalog.pg_namespace n ON n.oid = p.typnamespace
              WHERE p.oid IN (SELECT oid FROM t)",
            &[&wanted],
        )
        .await?
    {
        let info = TypeInfo {
            oid: r.get(0),
            name: r.get(1),
            schema: r.get(2),
            kind: r.get::<_, String>(3).as_bytes()[0],
            category: r.get::<_, String>(4).as_bytes()[0],
            element: r.get(5),
            base: r.get(6),
            base_typmod: r.get(7),
            delimiter: r.get::<_, String>(8).as_bytes()[0],
        };
        types.insert(info.oid, info);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::pipeline_with;
    use data_avalanche_config::PartitionTransform;
    use data_avalanche_core::ColumnValueType as V;

    fn rel(oid: u32, s: &str, t: &str, kind: u8) -> Relation {
        Relation {
            oid,
            table: TableRef::new(s, t),
            kind,
            logged: true,
        }
    }

    #[test]
    fn patterns_match_schema_and_table() {
        let t = TableRef::new("public", "orders");
        assert!(pattern_matches("public.*", &t));
        assert!(pattern_matches("*.orders", &t));
        assert!(!pattern_matches("*", &t), "a pattern needs its schema part");
        assert!(
            !pattern_matches("pub*orders", &t),
            "`*` doesn't cross the dot"
        );
    }

    #[test]
    fn selection() {
        let relations = [
            rel(1, "public", "orders", b'r'),
            rel(2, "public", "order_items", b'r'),
            rel(3, "public", "events", b'p'),
            rel(4, "public", "events_2024", b'r'),
            rel(5, "audit", "orders", b'r'),
            rel(6, "public", "tmp_x", b'r'),
        ];
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let sel = select(
            &s(&["public.*", "audit.orders", "public.missing"]),
            &s(&["public.tmp_*"]),
            &relations,
        );
        let got: Vec<(u32, bool)> = sel.tables.iter().map(|(r, e)| (r.oid, *e)).collect();
        assert_eq!(got, vec![(1, false), (2, false), (4, false), (5, true)]);
        assert_eq!(sel.skipped.len(), 1);
        assert_eq!(sel.skipped[0].0, TableRef::new("public", "events"));
        assert_eq!(
            sel.warnings,
            vec!["tables.include public.missing matches no table"]
        );
        let explicit = select(&s(&["public.*", "public.orders"]), &[], &relations[..1]);
        assert!(explicit.tables[0].1, "an exact name wins over a glob");
    }

    #[test]
    fn unlogged_tables_are_skipped_or_halted() {
        let unlogged = |oid, t| Relation {
            logged: false,
            ..rel(oid, "public", t, b'r')
        };
        let relations = [
            rel(1, "public", "orders", b'r'),
            unlogged(2, "cache"),
            unlogged(3, "cache_named"),
        ];
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let sel = select(&s(&["public.*", "public.cache_named"]), &[], &relations);
        let got: Vec<u32> = sel.tables.iter().map(|(r, _)| r.oid).collect();
        assert_eq!(got, [1]);
        assert_eq!(sel.skipped.len(), 1, "a glob-matched unlogged table");
        assert_eq!(sel.skipped[0].0, TableRef::new("public", "cache"));
        assert_eq!(sel.halted.len(), 1, "a named unlogged table");
        assert_eq!(sel.halted[0].0, TableRef::new("public", "cache_named"));
        assert_eq!(sel.halted[0].1.code(), "TABLE_NOT_REPLICABLE");
    }

    fn attr(
        attnum: i16,
        name: &str,
        type_oid: u32,
        typmod: i32,
        not_null: bool,
        text: &str,
    ) -> Attribute {
        Attribute {
            attnum,
            name: name.into(),
            type_oid,
            typmod,
            not_null,
            type_text: text.into(),
            nondeterministic: None,
        }
    }

    fn orders(replica_identity: u8) -> Described {
        Described {
            oid: 1,
            table: TableRef::new("public", "orders"),
            replica_identity,
            logged: true,
            columns: vec![
                attr(1, "id", 20, -1, true, "bigint"),
                attr(2, "code", 25, -1, true, "text"),
                attr(4, "amount", 1700, -1, false, "numeric"),
                attr(5, "at", 1184, -1, false, "timestamp with time zone"),
            ],
            primary_key: vec!["id".into()],
            identity_index: vec!["code".into()],
            index_collations: vec![],
        }
    }

    fn schema_of(d: &Described, tables: &str) -> Result<(TableSchema, Notes), HaltReason> {
        table_schema(
            d,
            &pipeline_with("public.orders", tables).tables,
            &TypeCatalog::new(),
            false,
        )
    }

    /// As a changelog pipeline plans it: a table without a key is tracked keyless.
    fn changelog_schema_of(d: &Described) -> Result<(TableSchema, Notes), HaltReason> {
        table_schema(
            d,
            &pipeline_with("public.orders", "").tables,
            &TypeCatalog::new(),
            true,
        )
    }

    #[test]
    fn a_keyless_table_needs_a_changelog_pipeline_and_a_full_identity() {
        let keyless = |replica_identity| {
            let mut d = orders(replica_identity);
            d.primary_key.clear();
            d
        };
        assert_eq!(
            schema_of(&keyless(b'f'), "").unwrap_err(),
            HaltReason::NoIdentifier,
            "a mirror needs a key"
        );
        for identity in *b"fi" {
            let (s, _) = changelog_schema_of(&keyless(identity)).unwrap();
            assert!(s.is_keyless(), "{}", identity as char);
        }
        // The default (no primary key to send) and NOTHING: published, the table's UPDATEs and
        // DELETEs would fail at the source.
        for identity in *b"dn" {
            assert_eq!(
                changelog_schema_of(&keyless(identity)).unwrap_err(),
                HaltReason::NotReplicable {
                    reason: KEYLESS_IDENTITY.into()
                },
                "{}",
                identity as char
            );
        }
        // A table with a key plans as in a mirror.
        assert_eq!(
            changelog_schema_of(&orders(b'd')).unwrap().0.identifier(),
            ["id"]
        );
    }

    #[test]
    fn a_mirrors_keyless_table_halts_on_a_reserved_name_before_the_missing_key() {
        let mut d = orders(b'f');
        d.primary_key.clear();
        d.columns.push(attr(6, "_op", 25, -1, false, "text"));
        assert_eq!(
            schema_of(&d, "").unwrap_err(),
            HaltReason::ReservedColumnCollision {
                column: "_op".into()
            }
        );
    }

    #[test]
    fn a_table_schema_from_the_catalog() {
        let (s, notes) = schema_of(&orders(b'd'), "").unwrap();
        assert_eq!(s.identifier(), ["id"]);
        let names: Vec<&str> = s.columns().iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "code", "amount", "at"]);
        let at = s.column("at").unwrap();
        assert_eq!(at.value_type, V::Timestamp { with_tz: true });
        assert_eq!(at.source_ordinal, Some(5), "attnum, gaps and all");
        assert!(at.nullable);
        assert!(!s.column("id").unwrap().nullable);
        assert_eq!(
            s.column("amount").unwrap().value_type,
            V::Text,
            "bare numeric under `string`"
        );
        assert_eq!(notes.unconstrained, ["amount"]);
        assert!(notes.c_ordered_keys.is_empty());
    }

    #[test]
    fn a_bit_key_is_refused_unless_read_as_text() {
        let mut d = orders(b'd');
        d.columns[0] = attr(1, "id", 1560, 8, true, "bit(8)");
        let e = schema_of(&d, "").unwrap_err();
        assert!(
            matches!(&e, HaltReason::IdentifierNotUsable { column, reason }
                if column == "id" && reason.starts_with("a bit(8) key can't resume a snapshot")),
            "{e:?}"
        );
        d.columns[0] = attr(1, "id", 1562, -1, true, "bit varying");
        assert_eq!(
            schema_of(&d, "").unwrap_err().code(),
            "IDENTIFIER_NOT_USABLE"
        );
        let over = "      column_type_overrides: { public.orders.id: string }";
        assert!(schema_of(&d, over).is_ok(), "read as text, it reads back");
        let mut other = orders(b'f');
        other
            .columns
            .push(attr(6, "flags", 1560, 8, false, "bit(8)"));
        assert!(schema_of(&other, "").is_ok(), "not a key");
    }

    #[test]
    fn an_unlogged_table_doesnt_plan() {
        let mut d = orders(b'd');
        d.logged = false;
        assert_eq!(
            schema_of(&d, "").unwrap_err().code(),
            "TABLE_NOT_REPLICABLE"
        );
    }

    #[test]
    fn keys_in_a_nondeterministic_collation_are_noted() {
        let mut d = orders(b'i');
        d.columns[1].nondeterministic = Some("ci".into());
        let over = "      primary_key: { public.orders: [code] }";
        let (_, notes) = schema_of(&d, over).unwrap();
        assert_eq!(notes.c_ordered_keys, [("code".into(), "ci".into())]);
        let mut full = orders(b'f');
        full.columns[1].nondeterministic = Some("ci".into());
        let (_, notes) = schema_of(&full, "").unwrap();
        assert!(notes.c_ordered_keys.is_empty(), "only identifier columns");
    }

    #[test]
    fn a_key_index_in_another_collation_is_noted() {
        let mut d = orders(b'i');
        d.index_collations = vec![("code".into(), "C".into())];
        let over = "      primary_key: { public.orders: [code] }";
        let (_, notes) = schema_of(&d, over).unwrap();
        assert_eq!(notes.index_ordered_otherwise, [("code".into(), "C".into())]);
        assert!(notes.c_ordered_keys.is_empty());
        let mut other = orders(b'd');
        other.index_collations = vec![("code".into(), "C".into())];
        let (_, notes) = schema_of(&other, "").unwrap();
        assert!(
            notes.index_ordered_otherwise.is_empty(),
            "only identifier columns"
        );
    }

    #[test]
    fn identifiers_and_replica_identity() {
        // The identifier must be inside the replica identity.
        assert_eq!(
            schema_of(&orders(b'n'), "").unwrap_err(),
            HaltReason::IdentifierNotInReplicaIdentity {
                missing: vec!["id".into()]
            }
        );
        assert!(
            schema_of(&orders(b'f'), "").is_ok(),
            "FULL holds every column"
        );
        // REPLICA IDENTITY USING INDEX on `code` and the override naming it.
        let over = "      primary_key: { public.orders: [code] }";
        assert_eq!(
            schema_of(&orders(b'i'), over).unwrap().0.identifier(),
            ["code"]
        );
        assert_eq!(
            schema_of(&orders(b'i'), "").unwrap_err(),
            HaltReason::IdentifierNotInReplicaIdentity {
                missing: vec!["id".into()]
            }
        );
        // No primary key, no override.
        let mut no_pk = orders(b'f');
        no_pk.primary_key.clear();
        assert_eq!(schema_of(&no_pk, "").unwrap_err(), HaltReason::NoIdentifier);
        // An override on a nullable column.
        let e = schema_of(
            &orders(b'f'),
            "      primary_key: { public.orders: [amount] }",
        )
        .unwrap_err();
        assert_eq!(e.code(), "IDENTIFIER_NOT_USABLE");
    }

    #[test]
    fn overrides_and_numeric_policy() {
        let t = "      column_type_overrides: { public.orders.amount: \"decimal(38,10)\", public.orders.code: string }";
        let (s, notes) = schema_of(&orders(b'd'), t).unwrap();
        assert_eq!(
            s.column("amount").unwrap().value_type,
            V::Numeric {
                precision: 38,
                scale: 10
            }
        );
        assert!(notes.unconstrained.is_empty());
        let e = schema_of(
            &orders(b'd'),
            "      column_type_overrides: { public.orders.at: int64 }",
        )
        .unwrap_err();
        assert_eq!(e.code(), "SCHEMA_MISMATCH");
        let (s, _) = schema_of(&orders(b'd'), "      numeric_overflow_action: error").unwrap();
        assert_eq!(
            s.column("amount").unwrap().value_type,
            V::Numeric {
                precision: 38,
                scale: 18
            }
        );
    }

    #[test]
    fn reserved_names_halt() {
        let mut d = orders(b'd');
        d.columns.push(attr(6, "_OP", 25, -1, false, "text"));
        assert_eq!(
            schema_of(&d, "").unwrap_err().code(),
            "RESERVED_COLUMN_COLLISION"
        );
    }

    #[test]
    fn partition_columns() {
        use data_avalanche_config::PartitionField;
        // Built directly: a Delta pipeline's config refuses temporal transforms (V-086), but the
        // start check is sink-neutral.
        let check = |column: &str, transform| {
            let mut tables = pipeline_with("public.orders", "").tables;
            tables.partitioning.insert(
                "public.orders".into(),
                vec![PartitionField {
                    column: column.into(),
                    transform,
                }],
            );
            table_schema(&orders(b'd'), &tables, &TypeCatalog::new(), false).map(|_| ())
        };
        use PartitionTransform as P;
        assert!(check("code", P::Identity).is_ok());
        assert!(check("at", P::Day).is_ok());
        assert!(check("_ts", P::Hour).is_ok());
        assert_eq!(
            check("nope", P::Identity).unwrap_err().code(),
            "SCHEMA_MISMATCH"
        );
        let not_temporal = check("code", P::Month).unwrap_err();
        assert!(
            not_temporal.to_string().contains("date or timestamp"),
            "{not_temporal}"
        );
    }

    /// An on-demand snapshot names its tables exactly, whatever the config's patterns say
    /// (Data-Flow §On-Demand Snapshot).
    #[test]
    fn named_tables_are_selected_by_their_exact_names() {
        let relations = [
            rel(1, "public", "orders", b'r'),
            rel(2, "public", "events", b'p'),
            Relation {
                logged: false,
                ..rel(3, "public", "cache", b'r')
            },
            rel(4, "audit", "orders", b'r'),
        ];
        let t = TableRef::new;
        let sel = named(
            &[
                t("audit", "orders"),
                t("public", "events"),
                t("public", "cache"),
                t("public", "missing"),
            ],
            &relations,
        );
        let got: Vec<(u32, bool)> = sel.tables.iter().map(|(r, e)| (r.oid, *e)).collect();
        assert_eq!(got, [(4, true)]);
        let skipped: Vec<&TableRef> = sel.skipped.iter().map(|(t, _)| t).collect();
        assert_eq!(skipped, [&t("public", "events"), &t("public", "missing")]);
        assert_eq!(sel.skipped[1].1, "no such table");
        assert_eq!(sel.halted.len(), 1, "an unlogged table can't be read");
        assert_eq!(sel.halted[0].0, t("public", "cache"));
        assert!(sel.warnings.is_empty());
    }
}
