//! Channel A against the target server: the globs select the table set, identifiers decide what
//! halts and what is skipped, and each column plans per `Type_Mapping.md` (config §11.2).

use data_avalanche_config::{NumericOverflowAction, WriteMode};
use data_avalanche_core::{ColumnValueType as V, HaltReason, SourceConnector, TableRef};
use data_avalanche_source_mysql::{CatalogColumn, Flavour, plan_column, plan_table};
use data_avalanche_testkit::require_it;

use crate::common::{cleanup, connector, fresh, pipeline, target};

#[tokio::test]
async fn globs_and_identifiers_decide_the_table_set() {
    require_it!();
    let (n, _a) = fresh(
        "resolve_set",
        "CREATE TABLE orders (id INT PRIMARY KEY);
         CREATE TABLE order_items (id INT PRIMARY KEY);
         CREATE TABLE order_log (msg TEXT);
         CREATE TABLE audit (msg TEXT);
         CREATE TABLE keyed (k INT NOT NULL, v INT);
         CREATE VIEW order_view AS SELECT id FROM orders;",
    )
    .await;
    let p = pipeline(
        &n,
        &["order*", "audit", "keyed", "nothing"],
        "      exclude: [order_items]\n      primary_key: { keyed: [k], gone: [id] }",
        "",
    );
    let r = connector(&p).resolve_tables().await.expect("resolve");
    let t = |name: &str| TableRef::new(&n.db, name);
    let names: Vec<_> = r.tables.iter().map(|s| s.table().clone()).collect();
    assert_eq!(names, [t("keyed"), t("orders")], "a view isn't a table");
    assert_eq!(r.halted, [(t("audit"), HaltReason::NoIdentifier)]);
    assert_eq!(r.skipped.len(), 1);
    assert_eq!(r.skipped[0].0, t("order_log"));
    let keyed = r.tables.iter().find(|s| s.table() == &t("keyed")).unwrap();
    assert_eq!(keyed.identifier(), ["k"], "the tables.primary_key entry");
    assert!(
        r.warnings
            .iter()
            .any(|w| w.contains("nothing matches no table")),
        "{:?}",
        r.warnings
    );
    assert!(
        r.warnings
            .iter()
            .any(|w| w.starts_with("V-106") && w.contains("gone")),
        "{:?}",
        r.warnings
    );
    cleanup(&n).await;
}

/// M20a: a changelog pipeline tracks a table without a primary key, keyless, found by a glob or
/// listed; the binlog's full row images carry its rows whole.
#[tokio::test]
async fn a_changelog_pipeline_tracks_a_keyless_table() {
    require_it!();
    let (n, _a) = fresh(
        "resolve_keyless",
        "CREATE TABLE order_log (msg TEXT);
         CREATE TABLE audit (msg TEXT);",
    )
    .await;
    let mut p = pipeline(&n, &["order*", "audit"], "", "");
    p.sink.write_mode = WriteMode::Changelog;
    let r = connector(&p).resolve_tables().await.expect("resolve");
    let t = |name: &str| TableRef::new(&n.db, name);
    let names: Vec<_> = r.tables.iter().map(|s| s.table().clone()).collect();
    assert_eq!(names, [t("audit"), t("order_log")]);
    assert!(r.tables.iter().all(|s| s.is_keyless()));
    assert!(r.halted.is_empty(), "{:?}", r.halted);
    assert!(r.skipped.is_empty(), "{:?}", r.skipped);
    cleanup(&n).await;
}

#[tokio::test]
async fn columns_plan_per_the_type_table() {
    require_it!();
    let (n, _a) = fresh(
        "resolve_types",
        "CREATE TABLE t (
            id BIGINT UNSIGNED NOT NULL PRIMARY KEY, b TINYINT(1), ti TINYINT, siu SMALLINT UNSIGNED,
            mi MEDIUMINT, iu INT UNSIGNED, f FLOAT, d DOUBLE, dec1 DECIMAL(10,2),
            c CHAR(3) CHARACTER SET latin1, vc VARCHAR(10), vb VARBINARY(4), bn BINARY(4),
            dt DATE, tm TIME(3), dtm DATETIME(6), ts TIMESTAMP NULL, yr YEAR,
            en ENUM('a','b'), st SET('x','y'), bt BIT(3), g POINT)",
    )
    .await;
    let r = connector(&pipeline(&n, &["t"], "", ""))
        .resolve_tables()
        .await
        .unwrap();
    let s = &r.tables[0];
    let types: Vec<(String, V, bool)> = s
        .columns()
        .iter()
        .map(|c| (c.name.clone(), c.value_type.clone(), c.nullable))
        .collect();
    let want = [
        ("id", V::UInt64, false),
        ("b", V::Bool, true),
        ("ti", V::Int16, true),
        ("siu", V::Int32, true),
        ("mi", V::Int32, true),
        ("iu", V::Int64, true),
        ("f", V::Float32, true),
        ("d", V::Float64, true),
        (
            "dec1",
            V::Numeric {
                precision: 10,
                scale: 2,
            },
            true,
        ),
        ("c", V::Text, true),
        ("vc", V::Text, true),
        ("vb", V::Bytes, true),
        ("bn", V::Bytes, true),
        ("dt", V::Date, true),
        ("tm", V::Time, true),
        ("dtm", V::Timestamp { with_tz: false }, true),
        ("ts", V::Timestamp { with_tz: true }, true),
        ("yr", V::Int32, true),
        ("en", V::Text, true),
        ("st", V::Array(Box::new(V::Text)), true),
        ("bt", V::Bytes, true),
        ("g", V::Bytes, true),
    ];
    let want: Vec<(String, V, bool)> = want.into_iter().map(|(a, b, c)| (a.into(), b, c)).collect();
    assert_eq!(types, want);
    // MySQL drops the display width, MariaDB keeps it: `smallint(5) unsigned`.
    let siu = &s.column("siu").unwrap().source_type;
    assert!(
        siu.starts_with("smallint") && siu.ends_with(" unsigned"),
        "{siu}"
    );
    assert_eq!(s.column("tm").unwrap().source_ordinal, Some(15));
    assert!(
        s.column("c")
            .unwrap()
            .source_type
            .ends_with(" character set latin1"),
        "{:?}",
        s.column("c").unwrap().source_type
    );
    // The schema alone plans every column as the catalog does: the stream decodes by it.
    let c = connector(&pipeline(&n, &["t"], "", ""));
    let described = c.describe(&["t".to_owned()]).await.unwrap();
    let planned = plan_table(
        &described["t"],
        &pipeline(&n, &["t"], "", "").tables,
        true,
        false,
    )
    .unwrap();
    for (col, plan) in planned.schema.columns().iter().zip(&planned.plans) {
        let again = plan_column(
            &CatalogColumn::from_schema(col),
            true,
            NumericOverflowAction::String,
            None,
            plan.identifier,
        )
        .unwrap();
        assert_eq!(
            (&again.value_type, &again.decode),
            (&col.value_type, &plan.decode),
            "{}",
            col.name
        );
    }
    // tinyint1_as_bool off: TINYINT(1) is an integer.
    let r = connector(&pipeline(&n, &["t"], "", ", tinyint1_as_bool: false"))
        .resolve_tables()
        .await
        .unwrap();
    assert_eq!(r.tables[0].column("b").unwrap().value_type, V::Int16);
    cleanup(&n).await;
}

/// DA-SRC-35: MySQL compares column names without case, so an override or a `primary_key` entry
/// spelled in another case applies, the schema keeps the catalog's spelling, and a key that names
/// no column warns (V-127).
#[tokio::test]
async fn column_keys_name_columns_without_case() {
    require_it!();
    let (n, _a) = fresh(
        "column_keys_case",
        "CREATE TABLE t (Id INT NOT NULL, Amount DECIMAL(10,2), v TEXT, UNIQUE KEY (Id));",
    )
    .await;
    let tables = "      column_type_overrides: { t.AMOUNT: string, t.gone: string }\n      primary_key: { t: [ID] }";
    let r = connector(&pipeline(&n, &["t"], tables, ""))
        .resolve_tables()
        .await
        .unwrap();
    assert!(r.halted.is_empty() && r.skipped.is_empty(), "{r:?}");
    let s = &r.tables[0];
    assert_eq!(s.identifier(), ["Id"], "the catalog's spelling");
    assert_eq!(
        s.column("Amount").unwrap().value_type,
        V::Text,
        "the override applies"
    );
    assert_eq!(
        r.warnings
            .iter()
            .filter(|w| w.starts_with("V-127") && w.contains("t.gone"))
            .count(),
        1,
        "{:?}",
        r.warnings
    );
    assert!(
        !r.warnings.iter().any(|w| w.contains("t.AMOUNT")),
        "{:?}",
        r.warnings
    );
    cleanup(&n).await;
}

#[tokio::test]
async fn overrides_charsets_wide_decimals_and_reserved_names() {
    require_it!();
    let (n, _a) = fresh(
        "resolve_halts",
        "CREATE TABLE ok (id INT PRIMARY KEY, d DATE, i INT);
         CREATE TABLE sjis (id INT PRIMARY KEY, s VARCHAR(5) CHARACTER SET sjis);
         CREATE TABLE wide (id INT PRIMARY KEY, w DECIMAL(65,30));
         CREATE TABLE reserved (id INT PRIMARY KEY, _op INT);
         CREATE TABLE fkey (id INT PRIMARY KEY, f DOUBLE NOT NULL);",
    )
    .await;
    let tables = "      column_type_overrides: { ok.d: string, ok.i: int64 }\n      primary_key: { fkey: [f] }\n      numeric_overflow_action: error";
    let r = connector(&pipeline(
        &n,
        &["ok", "sjis", "wide", "reserved", "fkey"],
        tables,
        "",
    ))
    .resolve_tables()
    .await
    .unwrap();
    let ok = r.tables.iter().find(|s| s.table().name == "ok").unwrap();
    assert_eq!(ok.column("d").unwrap().value_type, V::Text);
    assert_eq!(ok.column("i").unwrap().value_type, V::Int64);
    let halted = |name: &str| {
        r.halted
            .iter()
            .find(|(t, _)| t.name == name)
            .map(|(_, h)| h.code())
    };
    assert_eq!(halted("sjis"), Some("SCHEMA_MISMATCH"));
    assert_eq!(
        halted("wide"),
        Some("NUMERIC_OVERFLOW"),
        "numeric_overflow_action: error"
    );
    assert_eq!(halted("reserved"), Some("RESERVED_COLUMN_COLLISION"));
    assert_eq!(
        halted("fkey"),
        Some("IDENTIFIER_NOT_USABLE"),
        "a floating key"
    );
    // The string action keeps the wide decimal as text, with a warning.
    let r = connector(&pipeline(
        &n,
        &["wide"],
        "      numeric_overflow_action: string",
        "",
    ))
    .resolve_tables()
    .await
    .unwrap();
    assert_eq!(r.tables[0].column("w").unwrap().value_type, V::Text);
    assert!(
        r.warnings.iter().any(|w| w.contains("decimal(65,30)")),
        "{:?}",
        r.warnings
    );
    cleanup(&n).await;
}

#[tokio::test]
async fn mariadb_types_and_system_versioned_tables() {
    require_it!();
    if target().flavour != Flavour::Mariadb {
        eprintln!("skipped: MariaDB only");
        return;
    }
    let (n, _a) = fresh(
        "resolve_maria",
        "CREATE TABLE m (id INT PRIMARY KEY, u UUID, i4 INET4, i6 INET6, j JSON);
         CREATE TABLE hist (id INT PRIMARY KEY, v INT) WITH SYSTEM VERSIONING;",
    )
    .await;
    let r = connector(&pipeline(&n, &["m", "hist"], "", ""))
        .resolve_tables()
        .await
        .unwrap();
    let m = &r.tables[0];
    assert_eq!(m.column("u").unwrap().value_type, V::Uuid);
    assert_eq!(m.column("i4").unwrap().value_type, V::Text);
    assert_eq!(m.column("i6").unwrap().value_type, V::Text);
    assert_eq!(
        m.column("j").unwrap().value_type,
        V::Text,
        "MariaDB JSON is LONGTEXT"
    );
    assert_eq!(r.halted.len(), 1);
    assert_eq!(r.halted[0].1.code(), "TABLE_NOT_REPLICABLE");
    let r = connector(&pipeline(&n, &["'*'"], "", ""))
        .resolve_tables()
        .await
        .unwrap();
    assert_eq!(r.skipped.len(), 1, "a glob skips it");
    cleanup(&n).await;
}

/// A reload's table patterns take the connector's next resolve (config §1.2: in place while the
/// set they resolve to stays the same).
#[tokio::test]
async fn a_reloaded_include_takes_the_next_resolve() {
    require_it!();
    let (n, _a) = fresh(
        "resolve_reload",
        "CREATE TABLE a (id INT PRIMARY KEY); CREATE TABLE b (id INT PRIMARY KEY);",
    )
    .await;
    let c = connector(&pipeline(&n, &["a", "b"], "", ""));
    let names = |r: data_avalanche_core::ResolvedTables| -> Vec<TableRef> {
        r.tables.iter().map(|s| s.table().clone()).collect()
    };
    let t = |name: &str| TableRef::new(&n.db, name);
    assert_eq!(names(c.resolve_tables().await.unwrap()), [t("a"), t("b")]);
    c.reconfigure(&pipeline(&n, &["a"], "", ""));
    assert_eq!(names(c.resolve_tables().await.unwrap()), [t("a")]);
    cleanup(&n).await;
}

/// An on-demand snapshot's tables, by exact name (Data-Flow §On-Demand Snapshot): one outside the
/// config's patterns is described, one without a primary key halts, one that isn't there is
/// skipped.
#[tokio::test]
async fn named_tables_are_described_whatever_the_config_includes() {
    require_it!();
    let (n, _a) = fresh(
        "describe_named",
        "CREATE TABLE orders (id INT PRIMARY KEY);
         CREATE TABLE extra (id INT PRIMARY KEY, v TEXT);
         CREATE TABLE nopk (msg TEXT);",
    )
    .await;
    let c = connector(&pipeline(&n, &["orders"], "", ""));
    let t = |name: &str| TableRef::new(&n.db, name);
    let r = c
        .describe_tables(&[t("extra"), t("nopk"), t("missing"), t("orders")])
        .await
        .expect("describe");
    let names: Vec<_> = r.tables.iter().map(|s| s.table().clone()).collect();
    assert_eq!(names, [t("extra"), t("orders")]);
    assert_eq!(r.tables[0].identifier(), ["id"]);
    assert_eq!(r.halted, [(t("nopk"), HaltReason::NoIdentifier)]);
    assert_eq!(r.skipped, [(t("missing"), "no such table".to_string())]);
    cleanup(&n).await;
}
