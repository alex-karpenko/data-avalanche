//! The reload diff (config §12) and the mutability classes (§1.2).

mod support;

use data_avalanche_config::{
    Fingerprints, Mutability, PipelineChange, ResolvedConfig, diff, diff_with, load_str,
};
use support::{Files, MINIMAL, env, fp_key};

fn load(yaml: &str) -> ResolvedConfig {
    load_str(yaml, &env(&[("PW", "pw")]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"))
        .config
}

fn unknown(
    _: &data_avalanche_config::Pipeline,
    _: &data_avalanche_config::Pipeline,
) -> Option<bool> {
    None
}

fn modified(
    d: &data_avalanche_config::ConfigDiff,
) -> (bool, Vec<(String, Mutability)>, Option<String>) {
    match d.pipelines.as_slice() {
        [
            PipelineChange::Modified {
                restart,
                fields,
                renamed_from,
                ..
            },
        ] => (
            *restart,
            fields.iter().map(|f| (f.path.clone(), f.class)).collect(),
            renamed_from.clone(),
        ),
        other => panic!("expected one modified pipeline, got {other:#?}"),
    }
}

#[test]
fn identical_configs_have_no_changes() {
    let d = diff(&load(MINIMAL), &load(MINIMAL), &unknown);
    assert!(d.is_empty() && !d.is_rejected());
}

#[test]
fn r_change_applies_in_place() {
    let new = MINIMAL.replace("delta: {}", "delta: {}\n      flush: { rows: 5000 }");
    let (restart, fields, _) = modified(&diff(&load(MINIMAL), &load(&new), &unknown));
    assert!(!restart);
    assert_eq!(
        fields,
        [(
            "pipelines.orders.sink.flush.rows".to_string(),
            Mutability::R
        )]
    );
}

#[test]
fn a_threshold_change_applies_in_place() {
    let new = MINIMAL
        .replace(
            "state: { bucket: app-state }",
            "state: { bucket: app-state }\n  console: { attention: { wal_share: 0.8 } }",
        )
        .replace("    id: orders\n", "    id: orders\n    lag_target: 2m\n");
    let d = diff(&load(MINIMAL), &load(&new), &unknown);
    assert!(!d.is_rejected());
    let globals: Vec<(&str, Mutability)> = d
        .globals
        .iter()
        .map(|g| (g.path.as_str(), g.class))
        .collect();
    assert_eq!(
        globals,
        [("globals.console.attention.wal_share", Mutability::R)]
    );
    let (restart, fields, _) = modified(&d);
    assert!(!restart);
    assert_eq!(
        fields,
        [("pipelines.orders.lag_target".to_string(), Mutability::R)]
    );
}

/// A node's MERGE limit is class R (§6.9): a reload applies it to the MERGEs not yet started.
#[test]
fn a_merge_concurrency_change_applies_in_place() {
    let new = MINIMAL.replace(
        "state: { bucket: app-state }",
        "state: { bucket: app-state }\n  sink: { delta: { merge_concurrency: 2 } }",
    );
    let d = diff(&load(MINIMAL), &load(&new), &unknown);
    assert!(!d.is_rejected());
    let globals: Vec<(&str, Mutability)> = d
        .globals
        .iter()
        .map(|g| (g.path.as_str(), g.class))
        .collect();
    assert_eq!(
        globals,
        [("globals.sink.delta.merge_concurrency", Mutability::R)]
    );
    assert!(d.pipelines.is_empty(), "{:#?}", d.pipelines);
}

#[test]
fn pr_change_restarts_the_pipeline() {
    let new = MINIMAL.replace("db.example.com", "db2.example.com");
    let (restart, fields, _) = modified(&diff(&load(MINIMAL), &load(&new), &unknown));
    assert!(restart);
    assert_eq!(
        fields,
        [("pipelines.orders.source.host".to_string(), Mutability::Pr)]
    );
}

#[test]
fn proc_change_rejects_the_reload_with_v061() {
    let new = MINIMAL.replace(
        "state: { bucket: app-state }",
        "state: { bucket: app-state }\n  cluster: { tokens: 64 }",
    );
    let d = diff(&load(MINIMAL), &load(&new), &unknown);
    assert!(d.is_rejected());
    let e = &d.report.errors[0];
    assert_eq!(
        (e.rule.as_str(), e.path.as_str()),
        ("V-061", "globals.cluster.tokens")
    );
    assert_eq!(d.globals[0].class, Mutability::Proc);
    assert_eq!(d.fixed(), ["globals.cluster.tokens"], "the anchor pins it");
    assert!(e.message.contains("new globals.state"), "{}", e.message);
}

/// DA-OPS-12: a restart-only field a restart can change isn't fixed; where the state lives and
/// what the anchor pins are.
#[test]
fn only_the_cluster_s_own_fields_are_fixed() {
    let with = |cluster: &str| {
        MINIMAL.replace(
            "state: { bucket: app-state }",
            &format!("state: {{ bucket: app-state }}\n  cluster: {cluster}"),
        )
    };
    let renew = diff(
        &load(MINIMAL),
        &load(&with("{ lease_renewal_interval: 4s }")),
        &unknown,
    );
    assert!(renew.is_rejected());
    assert!(renew.fixed().is_empty(), "{:?}", renew.globals);
    let message = &renew.report.errors[0].message;
    assert!(message.contains("?restart=accept"), "{message}");
    let moved = MINIMAL.replace("bucket: app-state", "bucket: other-state");
    let d = diff(&load(MINIMAL), &load(&moved), &unknown);
    assert_eq!(d.fixed(), ["globals.state.bucket"]);
    // The storage account holds `globals.state` on Azure: another one is another cluster.
    let azure = |account: &str| {
        MINIMAL.replace(
            "state: { bucket: app-state }",
            &format!("cloud: azure\n  azure: {{ account_name: {account} }}\n  state: {{ bucket: app-state }}"),
        )
    };
    let d = diff(&load(&azure("one")), &load(&azure("two")), &unknown);
    assert_eq!(d.fixed(), ["globals.azure.account_name"]);
}

#[test]
fn log_level_is_hot() {
    let new = MINIMAL.replace(
        "state: { bucket: app-state }",
        "state: { bucket: app-state }\n  log: { level: debug }",
    );
    let d = diff(&load(MINIMAL), &load(&new), &unknown);
    assert!(!d.is_rejected());
    assert_eq!(d.globals[0].path, "globals.log.level");
    assert_eq!(d.globals[0].class, Mutability::R);
}

#[test]
fn rotated_credentials_file_is_detected_without_a_text_change() {
    let files = Files::new();
    let path = files.write("creds.json", r#"{"user": "cdc", "password": "old"}"#);
    let yaml = MINIMAL.replace(
        "user: cdc\n      password: ${PW}",
        &format!("credentials_file: {}", path.display()),
    );
    let old = load(&yaml);
    files.write("creds.json", r#"{"user": "cdc", "password": "new"}"#);
    let new = load(&yaml);
    let d = diff(&old, &new, &unknown);
    let (restart, fields, _) = modified(&d);
    assert!(restart, "source credentials are PR");
    assert_eq!(fields[0].0, "pipelines.orders.source.credentials.password");
    let json = serde_json::to_string(&d).unwrap();
    assert!(
        !json.contains("old") && !json.contains("new\""),
        "values never appear: {json}"
    );
}

/// A candidate a caller posts (`POST /v1/config/validate`) is diffed with the fingerprints
/// ignored: whether its secret is the running one isn't told, or the diff would be an oracle.
#[test]
fn a_secret_s_change_is_not_told_when_fingerprints_are_ignored() {
    let with = |pw: &str| {
        load_str(MINIMAL, &env(&[("PW", pw)]), &fp_key())
            .unwrap_or_else(|r| panic!("{r:#?}"))
            .config
    };
    let (running, guess) = (with("pw"), with("a-guess"));
    let ignored = diff_with(&running, &guess, &unknown, Fingerprints::Ignored);
    assert!(ignored.is_empty() && !ignored.is_rejected(), "{ignored:#?}");
    let compared = diff_with(&running, &guess, &unknown, Fingerprints::Compared);
    assert_eq!(
        compared,
        diff(&running, &guess, &unknown),
        "diff compares them"
    );
    let (restart, fields, _) = modified(&compared);
    assert!(restart);
    assert_eq!(
        fields,
        [(
            "pipelines.orders.source.credentials.password".to_string(),
            Mutability::Pr
        )]
    );
    // Any other change is still told.
    let moved = load(&MINIMAL.replace("db: shop", "db: shop2"));
    let (_, fields, _) = modified(&diff_with(
        &running,
        &moved,
        &unknown,
        Fingerprints::Ignored,
    ));
    assert_eq!(fields[0].0, "pipelines.orders.source.db");
}

#[test]
fn rename_keeps_the_pipeline() {
    let new = MINIMAL.replace("  orders:\n    id: orders", "  orders-v2:\n    id: orders");
    let (restart, fields, renamed_from) = modified(&diff(&load(MINIMAL), &load(&new), &unknown));
    assert!(!restart);
    assert_eq!(renamed_from.as_deref(), Some("orders"));
    assert_eq!(
        fields,
        [("pipelines.orders.name".to_string(), Mutability::R)]
    );
}

#[test]
fn id_change_is_remove_plus_add() {
    let new = MINIMAL.replace("id: orders", "id: orders2");
    let d = diff(&load(MINIMAL), &load(&new), &unknown);
    assert!(matches!(&d.pipelines[..], [
        PipelineChange::Removed { id: a, .. },
        PipelineChange::Added { id: b, .. },
    ] if a == "orders" && b == "orders2"));
}

#[test]
fn include_change_restarts_only_when_the_table_set_changes() {
    let new = MINIMAL.replace("[public.orders]", "[public.orders, public.order_*]");
    let (old, new) = (load(MINIMAL), load(&new));
    let (restart, fields, _) = modified(&diff(&old, &new, &|_, _| Some(false)));
    assert!(!restart);
    assert_eq!(fields[0].1, Mutability::R);
    assert!(modified(&diff(&old, &new, &|_, _| Some(true))).0);
    assert!(
        modified(&diff(&old, &new, &unknown)).0,
        "unknown counts as changed"
    );
}

#[test]
fn table_keyed_paths_quote_the_table_name() {
    let old = MINIMAL.replace(
        "include: [public.orders]",
        "include: [public.orders]\n      primary_key: { public.orders: [id] }",
    );
    let new = old.replace("[id]", "[id, region]");
    let (_, fields, _) = modified(&diff(&load(&old), &load(&new), &unknown));
    let paths: Vec<&str> = fields.iter().map(|(p, _)| p.as_str()).collect();
    assert_eq!(
        paths,
        [r#"pipelines.orders.tables.primary_key["public.orders"]"#]
    );
}

// `every_resolved_path_has_a_class` moved to `src/diff.rs`'s `#[cfg(test)]` module (FU-E):
// `unclassified_paths` is crate-internal.
