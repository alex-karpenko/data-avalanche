//! Preflight and channel A: the globs against a live catalog (config §11.2).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use data_avalanche_config::WriteMode;
use data_avalanche_core::{
    ColumnValueType as V, HaltReason, LogicalType, SourceConnector, SourcePosition, TableRef,
};
use data_avalanche_source_pg::KEYLESS_IDENTITY;
use data_avalanche_testkit::require_it;

use crate::common::{admin, cleanup, connector, fresh, pipeline, resolved};

#[tokio::test]
async fn preflight_accepts_the_test_server() {
    require_it!();
    let a = admin().await;
    let n = fresh(&a, "preflight", "").await;
    let c = connector(&pipeline(&n, &["*"], "", ""));
    let p = c.preflight().await.expect("preflight");
    assert!(!p.server_version.is_empty());
    assert!(p.warnings.is_empty(), "{:?}", p.warnings);
    cleanup(&a, &n).await;
}

#[tokio::test]
async fn preflight_refuses_a_user_who_cant_log_in() {
    require_it!();
    let a = admin().await;
    let n = fresh(&a, "preflight_auth", "").await;
    let mut p = pipeline(&n, &["*"], "", "");
    p.source.credentials = Some(data_avalanche_config::Credentials::Inline {
        user: "nobody_here".into(),
        password: data_avalanche_config::Secret::new(
            "x",
            &data_avalanche_config::FingerprintKey::from_bytes([1; 32]),
        ),
    });
    let e = connector(&p).preflight().await.unwrap_err();
    assert!(
        matches!(&e, data_avalanche_core::SourceError::Permanent(m) if m.contains("SQLSTATE 28")),
        "an authentication failure is permanent: {e:?}"
    );
    cleanup(&a, &n).await;
}

const DDL: &str = "
    CREATE TYPE mood AS ENUM ('sad', 'ok');
    CREATE DOMAIN price AS numeric(10,2);
    CREATE TABLE orders (id bigint PRIMARY KEY, gone int, note text, amount numeric(10,2),
                         at timestamptz);
    ALTER TABLE orders DROP COLUMN gone;
    CREATE TABLE typed (id int PRIMARY KEY, m mood, p price, tags text[], ms mood[], wide numeric,
                        doubled int GENERATED ALWAYS AS (id * 2) STORED);
    CREATE TABLE nopk (a int);
    CREATE TABLE nopk_named (a int);
    CREATE TABLE nothing (id int PRIMARY KEY);
    ALTER TABLE nothing REPLICA IDENTITY NOTHING;
    CREATE TABLE by_index (id int PRIMARY KEY, code text NOT NULL UNIQUE);
    ALTER TABLE by_index REPLICA IDENTITY USING INDEX by_index_code_key;
    CREATE TABLE reserved (id int PRIMARY KEY, \"_OP\" text);
    CREATE TABLE events (id int, at date, PRIMARY KEY (id, at)) PARTITION BY RANGE (at);
    CREATE TABLE events_2024 PARTITION OF events FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
    CREATE TABLE tmp_x (id int PRIMARY KEY);
    CREATE UNLOGGED TABLE cache (id int PRIMARY KEY);
    CREATE UNLOGGED TABLE cache_named (id int PRIMARY KEY);
";

#[tokio::test]
async fn channel_a_resolves_checks_and_skips() {
    require_it!();
    let a = admin().await;
    let n = fresh(&a, "resolve", DDL).await;
    let s = &n.schema;
    let tables = format!(
        "      exclude: [{s}.tmp_*]\n      primary_key: {{ {s}.by_index: [code], {s}.nothing: [id] }}"
    );
    let c = connector(&pipeline(
        &n,
        &["*", "nopk_named", "cache_named", "missing"],
        &tables,
        "",
    ));
    let r = resolved(&c).await;

    let names: Vec<&str> = r.tables.iter().map(|t| t.table().name.as_str()).collect();
    assert_eq!(names, ["by_index", "events_2024", "orders", "typed"]);
    let orders = &r.tables[2];
    let columns: Vec<(&str, Option<i32>)> = orders
        .columns()
        .iter()
        .map(|c| (c.name.as_str(), c.source_ordinal))
        .collect();
    assert_eq!(
        columns,
        [
            ("id", Some(1)),
            ("note", Some(3)),
            ("amount", Some(4)),
            ("at", Some(5))
        ],
        "the dropped column is gone, its attnum isn't reused"
    );
    assert_eq!(
        orders.column("amount").unwrap().source_type,
        "numeric(10,2)"
    );
    assert_eq!(
        orders.column("at").unwrap().value_type,
        V::Timestamp { with_tz: true }
    );
    assert_eq!(
        r.tables[0].identifier(),
        ["code"],
        "REPLICA IDENTITY USING INDEX + override"
    );
    assert_eq!(
        r.tables[1].identifier(),
        ["id", "at"],
        "a leaf partition is a table"
    );

    let typed = &r.tables[3];
    let t: Vec<(&str, &V)> = typed
        .columns()
        .iter()
        .map(|c| (c.name.as_str(), &c.value_type))
        .collect();
    assert_eq!(
        t,
        [
            ("id", &V::Int32),
            ("m", &V::Text),
            (
                "p",
                &V::Numeric {
                    precision: 10,
                    scale: 2
                }
            ),
            ("tags", &V::Array(Box::new(V::Text))),
            ("ms", &V::Array(Box::new(V::Text))),
            ("wide", &V::Text),
        ],
        "generated columns aren't in the stream, so they aren't in the schema"
    );
    assert_eq!(typed.column("wide").unwrap().logical, LogicalType::String);
    let wide = format!("{s}.typed.wide: numeric is read as text");
    assert!(r.warnings.contains(&wide), "{:?}", r.warnings);
    let missing = format!("tables.include {s}.missing matches no table");
    assert!(r.warnings.contains(&missing), "{:?}", r.warnings);
    assert!(
        !r.warnings.iter().any(|w| w.starts_with("V-106")),
        "a halted table's primary_key entry isn't stale: {:?}",
        r.warnings
    );

    let halted: Vec<(&str, &str)> = r
        .halted
        .iter()
        .map(|(t, h)| (t.name.as_str(), h.code()))
        .collect();
    assert_eq!(
        halted,
        [
            ("cache_named", "TABLE_NOT_REPLICABLE"),
            ("nopk_named", "NO_IDENTIFIER"),
            ("nothing", "IDENTIFIER_NOT_IN_REPLICA_IDENTITY"),
            ("reserved", "RESERVED_COLUMN_COLLISION"),
        ]
    );
    assert_eq!(
        r.halted[2].1,
        HaltReason::IdentifierNotInReplicaIdentity {
            missing: vec!["id".into()]
        }
    );
    let skipped: Vec<&str> = r.skipped.iter().map(|(t, _)| t.name.as_str()).collect();
    assert_eq!(
        skipped,
        ["cache", "events", "nopk"],
        "a glob-matched unlogged table, a partitioned parent and a glob-matched PK-less table"
    );
    cleanup(&a, &n).await;
}

#[tokio::test]
async fn unconstrained_numerics_under_error_warn_v079() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "v079",
        "CREATE TABLE t (id int PRIMARY KEY, n numeric, w numeric(50,2));",
    )
    .await;
    let c = connector(&pipeline(
        &n,
        &["*"],
        "      numeric_overflow_action: error",
        "",
    ));
    let r = resolved(&c).await;
    assert!(r.tables.is_empty());
    assert_eq!(
        r.halted,
        [(
            n.table("t"),
            HaltReason::NumericOverflow { column: "w".into() }
        )],
        "numeric(50,2) can't be a decimal: the table halts"
    );
    let c = connector(&pipeline(
        &n,
        &["*"],
        &format!(
            "      numeric_overflow_action: error\n      column_type_overrides: {{ {}.t.w: \"decimal(38,2)\" }}",
            n.schema
        ),
        "",
    ));
    let r = resolved(&c).await;
    assert_eq!(
        r.tables[0].column("n").unwrap().value_type,
        V::Numeric {
            precision: 38,
            scale: 18
        }
    );
    assert!(
        r.warnings.iter().any(|w| w.starts_with("V-079")),
        "{:?}",
        r.warnings
    );
    // An override whose column part is spelled in another case names no column: PostgreSQL's
    // names are case-sensitive, so it changes nothing and warns (V-127, DA-SRC-35).
    let c = connector(&pipeline(
        &n,
        &["*"],
        &format!(
            "      column_type_overrides: {{ {s}.t.W: \"decimal(38,2)\", {s}.t.n: string }}",
            s = n.schema
        ),
        "",
    ));
    let r = resolved(&c).await;
    assert_eq!(r.tables[0].column("n").unwrap().value_type, V::Text);
    let v127: Vec<&String> = r
        .warnings
        .iter()
        .filter(|w| w.starts_with("V-127"))
        .collect();
    assert_eq!(v127.len(), 1, "{:?}", r.warnings);
    assert!(v127[0].contains(".t.W"), "{v127:?}");
    cleanup(&a, &n).await;
}

#[tokio::test]
async fn the_current_position_moves_with_writes() {
    require_it!();
    let a = admin().await;
    let n = fresh(&a, "position", "CREATE TABLE t (id int PRIMARY KEY);").await;
    let c = connector(&pipeline(&n, &["*"], "", ""));
    let before = c.current_position().await.unwrap();
    a.execute(&format!("INSERT INTO {}.t VALUES (1)", n.schema), &[])
        .await
        .unwrap();
    let after = c.current_position().await.unwrap();
    let (SourcePosition::Pg(b), SourcePosition::Pg(f)) = (before, after) else {
        panic!("PostgreSQL positions")
    };
    assert!(f > b, "{f} after {b}");
    cleanup(&a, &n).await;
}

/// A reload's table patterns take the connector's next resolve (config §1.2: in place while the
/// set they resolve to stays the same).
#[tokio::test]
async fn a_reloaded_include_takes_the_next_resolve() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "resolve_reload",
        "CREATE TABLE a (id int PRIMARY KEY); CREATE TABLE b (id int PRIMARY KEY);",
    )
    .await;
    let c = connector(&pipeline(&n, &["*"], "", ""));
    let names = |r: data_avalanche_core::ResolvedTables| -> Vec<TableRef> {
        r.tables.iter().map(|s| s.table().clone()).collect()
    };
    let t = |name: &str| TableRef::new(&n.schema, name);
    assert_eq!(names(c.resolve_tables().await.unwrap()), [t("a"), t("b")]);
    c.reconfigure(&pipeline(&n, &["a"], "", ""));
    assert_eq!(names(c.resolve_tables().await.unwrap()), [t("a")]);
    cleanup(&a, &n).await;
}

/// An on-demand snapshot's tables, by exact name (Data-Flow §On-Demand Snapshot): one outside the
/// config's patterns is described, one without an identifier halts, one that isn't there is
/// skipped. Nothing of the config's table-set checks applies.
#[tokio::test]
async fn named_tables_are_described_whatever_the_config_includes() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "describe_named",
        "CREATE TABLE orders (id bigint PRIMARY KEY, note text);
         CREATE TABLE extra (id int PRIMARY KEY, v text);
         CREATE TABLE nopk (a int);",
    )
    .await;
    let c = connector(&pipeline(&n, &["orders"], "", ""));
    let t = |name: &str| n.table(name);
    let r = c
        .describe_tables(&[t("extra"), t("nopk"), t("missing"), t("orders")])
        .await
        .expect("describe");
    let names: Vec<TableRef> = r.tables.iter().map(|s| s.table().clone()).collect();
    assert_eq!(names, [t("extra"), t("orders")]);
    assert_eq!(r.tables[0].identifier(), ["id"]);
    assert!(r.tables[0].source_id().is_some(), "the table's oid");
    assert_eq!(r.halted, [(t("nopk"), HaltReason::NoIdentifier)]);
    assert_eq!(r.skipped, [(t("missing"), "no such table".to_string())]);
    cleanup(&a, &n).await;
}

/// M20a: a changelog pipeline tracks a table without a primary key, keyless, when its REPLICA
/// IDENTITY sends whole rows; the default identity (no key to send) would fail the table's UPDATEs
/// and DELETEs once published: skipped when a glob found it, halted when listed.
#[tokio::test]
async fn a_changelog_pipeline_tracks_a_keyless_table_with_a_full_identity() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "resolve_keyless",
        "CREATE TABLE log_full (msg text);
         ALTER TABLE log_full REPLICA IDENTITY FULL;
         CREATE TABLE log_plain (msg text);
         CREATE TABLE plain (msg text);",
    )
    .await;
    let mut p = pipeline(&n, &["log_*", "plain"], "", "");
    p.sink.write_mode = WriteMode::Changelog;
    let r = connector(&p).resolve_tables().await.expect("resolve");
    let t = |name: &str| n.table(name);
    let names: Vec<TableRef> = r.tables.iter().map(|s| s.table().clone()).collect();
    assert_eq!(names, [t("log_full")]);
    assert!(r.tables[0].is_keyless());
    let identity = HaltReason::NotReplicable {
        reason: KEYLESS_IDENTITY.into(),
    };
    assert_eq!(r.halted, [(t("plain"), identity)]);
    assert_eq!(r.skipped, [(t("log_plain"), KEYLESS_IDENTITY.to_string())]);
    // A mirror pipeline skips the globbed ones and halts the listed one, as before.
    let r = connector(&pipeline(&n, &["log_*", "plain"], "", ""))
        .resolve_tables()
        .await
        .expect("resolve");
    assert!(r.tables.is_empty());
    assert_eq!(r.halted, [(t("plain"), HaltReason::NoIdentifier)]);
    // A mirror skips both for the missing key, before their identity is looked at.
    let no_key = "no primary key and no tables.primary_key entry".to_string();
    assert_eq!(
        r.skipped,
        [(t("log_full"), no_key.clone()), (t("log_plain"), no_key)]
    );
    cleanup(&a, &n).await;
}

/// M20a: a table without a primary key whose REPLICA IDENTITY is a unique index (on a NOT NULL
/// column) sends that index's columns of the old row: a changelog pipeline tracks it keyless,
/// with nothing skipped or halted.
#[tokio::test]
async fn a_changelog_pipeline_tracks_a_keyless_table_with_an_index_identity() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "resolve_keyless_index",
        "CREATE TABLE log_indexed (code text NOT NULL, msg text);
         CREATE UNIQUE INDEX log_indexed_code ON log_indexed (code);
         ALTER TABLE log_indexed REPLICA IDENTITY USING INDEX log_indexed_code;",
    )
    .await;
    let mut p = pipeline(&n, &["log_indexed"], "", "");
    p.sink.write_mode = WriteMode::Changelog;
    let r = connector(&p).resolve_tables().await.expect("resolve");
    let names: Vec<TableRef> = r.tables.iter().map(|s| s.table().clone()).collect();
    assert_eq!(names, [n.table("log_indexed")]);
    assert!(r.tables[0].is_keyless());
    assert!(r.tables[0].identifier().is_empty());
    assert!(r.skipped.is_empty(), "{:?}", r.skipped);
    assert!(r.halted.is_empty(), "{:?}", r.halted);
    cleanup(&a, &n).await;
}

/// An index's `INCLUDE` columns aren't its key (DA-SRC-52): the identifier is the primary key's own
/// columns, a nullable included column halts nothing, and the identity index reads the same way. A
/// `tables.primary_key` that names an included column isn't inside the replica identity.
#[tokio::test]
async fn an_index_s_included_columns_arent_its_key() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "resolve_include",
        "CREATE TABLE t (id int, name text COLLATE \"C\", PRIMARY KEY (id) INCLUDE (name));
         CREATE TABLE k (code text COLLATE \"C\" NOT NULL, region int NOT NULL, note text);
         CREATE UNIQUE INDEX k_code ON k (region, code COLLATE \"POSIX\") INCLUDE (note);
         ALTER TABLE k REPLICA IDENTITY USING INDEX k_code;
         CREATE TABLE named (id int, name text COLLATE \"C\" NOT NULL,
                             PRIMARY KEY (id) INCLUDE (name));",
    )
    .await;
    let p = pipeline(
        &n,
        &["t", "k", "named"],
        &format!(
            "      primary_key: {{ {s}.k: [region, code], {s}.named: [id, name] }}",
            s = n.schema
        ),
        "",
    );
    let r = connector(&p).resolve_tables().await.expect("resolve");
    assert_eq!(
        r.halted,
        [(
            n.table("named"),
            HaltReason::IdentifierNotInReplicaIdentity {
                missing: vec!["name".into()]
            }
        )]
    );
    let identifier = |name: &str| {
        let t = r.tables.iter().find(|s| s.table() == &n.table(name));
        t.expect("tracked").identifier().to_vec()
    };
    assert_eq!(identifier("t"), ["id"]);
    assert_eq!(identifier("k"), ["region", "code"]);
    cleanup(&a, &n).await;
}

/// A table's columns and its key are read in one statement (DA-SRC-57): while its key column is renamed
/// back and forth, no read pairs the columns of one moment with the key of another.
#[tokio::test]
async fn a_rename_never_splits_a_table_s_description() {
    require_it!();
    let a = admin().await;
    let n = fresh(
        &a,
        "resolve_rename",
        "CREATE TABLE t (id int PRIMARY KEY, name text);",
    )
    .await;
    let stop = Arc::new(AtomicBool::new(false));
    let renames = tokio::spawn({
        let (stop, schema) = (Arc::clone(&stop), n.schema.clone());
        async move {
            let a = admin().await;
            let (mut from, mut to) = ("id", "key");
            while !stop.load(Ordering::Relaxed) {
                a.batch_execute(&format!(
                    "ALTER TABLE {schema}.t RENAME COLUMN {from} TO {to}"
                ))
                .await
                .expect("the rename");
                std::mem::swap(&mut from, &mut to);
            }
        }
    });
    let c = connector(&pipeline(&n, &["t"], "", ""));
    for i in 0..300 {
        let r = c.resolve_tables().await.expect("resolve");
        assert!(r.halted.is_empty(), "read {i}: {:?}", r.halted);
        let t = &r.tables[0];
        assert!(t.column(&t.identifier()[0]).is_some(), "read {i}");
    }
    stop.store(true, Ordering::Relaxed);
    renames.await.expect("the renames");
    cleanup(&a, &n).await;
}
