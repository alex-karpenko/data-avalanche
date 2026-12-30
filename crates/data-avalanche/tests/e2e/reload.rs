//! A reload on one node (config §12, Clustering §9): a restart-only change is refused and
//! nothing is published; a pipeline change restarts the pipeline under its lease; a restart runs
//! the cluster's generation, not the file (D-3), until a reload publishes the file.

use std::time::Duration;

use data_avalanche_testkit::require_it;

use crate::harness::{E2e, Options, eventually};

const ITEMS: &str = "CREATE TABLE items (id bigint PRIMARY KEY, doc text);";

#[tokio::test]
async fn a_reload_publishes_the_file_and_a_restart_keeps_the_generation() {
    require_it!();
    let e = E2e::new(
        "reload_one",
        ITEMS,
        Options {
            tables: ", snapshots: { mode: never }",
            ..Options::default()
        },
    )
    .await;
    let mut p = e.start(&[]);
    p.ready().await;
    e.streaming().await;
    e.exec("INSERT INTO items VALUES (1, 'a')").await;
    e.converged("items").await;
    let first = e.config();
    let epoch = e.lease().await.expect("a lease").doc.owner_epoch;

    // A field only a process restart applies (V-061): refused, nothing published.
    e.write_config(&first.replace("lease_duration: 6s", "tokens: 64\n    lease_duration: 6s"));
    let (code, v) = p.reload().await;
    assert_eq!(code, 422, "{v}");
    let errors = v["report"]["errors"].as_array().expect("the report");
    assert!(
        errors
            .iter()
            .any(|d| d["rule"] == "V-061" && d["path"] == "globals.cluster.tokens"),
        "{v}"
    );
    assert_eq!(p.config_status().await["generation"], 1);

    // A source field (PR): the pipeline restarts under the lease it holds.
    let timeouts = first.replacen(
        "      ssl_mode: disable\n",
        "      ssl_mode: disable\n      timeouts: { command: 45s }\n",
        1,
    );
    assert_ne!(timeouts, first);
    e.write_config(&timeouts);
    let (code, v) = p.reload().await;
    assert_eq!(
        (code, &v),
        (
            202,
            &serde_json::json!({ "generation": 2, "restart_pending": [] })
        ),
        "{v}"
    );
    let (code, v) = p.reload().await;
    assert_eq!(
        (code, &v),
        (
            200,
            &serde_json::json!({ "generation": 2, "unchanged": true, "restart_pending": [] })
        ),
        "the file is the generation already"
    );
    eventually(
        "the pipeline restarted",
        Duration::from_secs(30),
        async || p.log().contains("restarted for a reload"),
    )
    .await;
    p.metric("data_avalanche_config_generation 2").await;
    p.metric(&e.status("running")).await;
    e.exec("INSERT INTO items VALUES (2, 'b')").await;
    e.converged("items").await;
    assert_eq!(
        e.lease().await.expect("a lease").doc.owner_epoch,
        epoch,
        "restarted under the same lease"
    );

    // A restart doesn't apply the file: the node runs generation 2 until a reload.
    e.write_config(&first);
    assert!(p.terminate().await.success());
    let mut p = e.start(&[]);
    p.ready().await;
    let s = p.config_status().await;
    assert_eq!(
        (&s["generation"], &s["applied"]),
        (&2.into(), &2.into()),
        "{s}"
    );
    assert!(
        p.log().contains(
            "the cluster runs config generation 2 from globals.state, not this node's file"
        ),
        "{}",
        p.log()
    );
    e.exec("INSERT INTO items VALUES (3, 'c')").await;
    e.converged("items").await;
    let (code, v) = p.reload().await;
    assert_eq!(
        (code, &v),
        (
            202,
            &serde_json::json!({ "generation": 3, "restart_pending": [] })
        ),
        "{v}"
    );
    p.metric("data_avalanche_config_generation 3").await;
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// DA-SRC-47: a table the config leaves out for a while misses the changes the stream passed
/// meanwhile. Included again it is copied under `initial`, and under `never` the start records
/// the gap; so does one the pipeline first reads at a later start.
#[tokio::test]
async fn a_table_included_again_is_copied_or_its_gap_is_told() {
    require_it!();
    let e = E2e::new(
        "reload_again",
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);
         CREATE TABLE kept (id bigint PRIMARY KEY, doc text);
         CREATE TABLE told (id bigint PRIMARY KEY, doc text);",
        Options {
            tables: ", snapshots: { mode: initial, \
                     overrides: { '@SCHEMA@.told': never, '@SCHEMA@.late': never } }",
            ..Options::default()
        },
    )
    .await;
    let mut p = e.start(&[]);
    p.ready().await;
    e.streaming().await;
    e.exec(
        "INSERT INTO items VALUES (1, 'a'); INSERT INTO kept VALUES (1, 'a');
         INSERT INTO told VALUES (1, 'a')",
    )
    .await;
    for table in ["items", "kept", "told"] {
        e.converged(table).await;
    }
    let all = e.config();
    let name = |t: &str| match e.source.is_postgres() {
        true => format!("{}.{t}", e.schema),
        false => t.to_owned(),
    };
    let fewer = all.replacen(
        ", snapshots: { mode: initial",
        &format!(
            ", exclude: ['{}', '{}'], snapshots: {{ mode: initial",
            name("kept"),
            name("told")
        ),
        1,
    );
    assert_ne!(fewer, all);
    let reloaded = async |text: &str, n: usize| {
        e.write_config(text);
        let (code, v) = p.reload().await;
        assert_eq!(code, 202, "{v}");
        eventually(
            "the pipeline restarted",
            Duration::from_secs(30),
            async || p.log().matches("restarted for a reload").count() == n,
        )
        .await;
    };
    reloaded(&fewer, 1).await;
    // The new start resolved its tables before `late` is made.
    e.exec("INSERT INTO items VALUES (2, 'b')").await;
    e.converged("items").await;
    e.exec(
        "INSERT INTO kept VALUES (2, 'while out'); INSERT INTO told VALUES (2, 'while out');
         CREATE TABLE late (id bigint PRIMARY KEY, doc text);
         INSERT INTO late VALUES (1, 'before'); INSERT INTO items VALUES (3, 'c')",
    )
    .await;
    e.converged("items").await;
    reloaded(&all, 2).await;
    e.converged("kept").await;
    e.exec("INSERT INTO told VALUES (3, 'c'); INSERT INTO late VALUES (2, 'after')")
        .await;
    eventually("the live rows land", Duration::from_secs(60), async || {
        e.ids("told").await == [1, 3] && e.ids("late").await == [2]
    })
    .await;
    let (code, v) = p.call("GET", "/v1/events?kind=table.gap").await;
    assert_eq!(code, 200, "{v}");
    let mut told: Vec<String> = v["events"]
        .as_array()
        .expect("events")
        .iter()
        .map(|g| g["object"].as_str().unwrap_or_default().to_owned())
        .collect();
    told.sort();
    assert_eq!(
        told,
        [format!("{}.late", e.schema), format!("{}.told", e.schema)],
        "{v}"
    );
    assert!(p.terminate().await.success());
    e.cleanup().await;
}
