//! M19e: a pipeline into object-store change files (`sink.type: object_store`). A transaction
//! larger than a slice is appended in slices; a crash after the first leaves its file and its
//! marker, and the restart appends the rest: every event once, in source order, in gzip'd JSON
//! lines under `dt=<day>/`.

use std::collections::BTreeMap;
use std::time::Duration;

use data_avalanche_testkit::require_it;

use crate::harness::{Doc, E2e, Options, eventually};

/// The table's events as (`_op`, `id`), in the order they were appended.
async fn events(e: &E2e, table: &str) -> Vec<(String, i64)> {
    e.files(table)
        .await
        .iter()
        .map(|v| {
            let op = v["_op"].as_str().expect("an _op").to_owned();
            let id = v["id"]
                .as_i64()
                .or_else(|| v["id"].as_str().and_then(|s| s.parse().ok()))
                .expect("an id");
            (op, id)
        })
        .collect()
}

#[tokio::test]
async fn an_object_store_pipeline_writes_each_event_once_across_a_crash() {
    require_it!();
    let e = E2e::new(
        "object_store_crash",
        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);",
        Options {
            tables: ", snapshots: { mode: never }",
            sink: ", max_transaction_batch_rows: 40",
            object_store: Some("encoding: jsonl, compression: gzip"),
            ..Options::default()
        },
    )
    .await;
    let mut p = e.start(&[("DATA_AVALANCHE_E2E_CRASH", "sink_committed:1")]);
    p.ready().await;
    e.streaming().await;
    // One transaction of 100 inserts, 33 updates and 10 deletes: four slices of 40 or fewer.
    e.exec(&format!(
        "BEGIN; {}; UPDATE items SET doc = 'changed' WHERE id % 3 = 0; \
         DELETE FROM items WHERE id % 10 = 0; COMMIT",
        e.series("items", 100, Doc::Row)
    ))
    .await;
    let status = p.exit().await;
    assert!(!status.success(), "aborted at the crash point: {status}");
    assert_eq!(
        events(&e, "items").await.len(),
        40,
        "the first slice landed"
    );

    let mut p = e.start(&[]);
    p.ready().await;
    eventually("every event", Duration::from_secs(60), || async {
        events(&e, "items").await.len() >= 143
    })
    .await;
    e.exec("INSERT INTO items VALUES (101, 'after')").await;
    eventually("the next transaction", Duration::from_secs(60), || async {
        events(&e, "items").await.len() >= 144
    })
    .await;
    let all = events(&e, "items").await;
    assert_eq!(all.len(), 144, "each event once");
    let mut ops: BTreeMap<&str, usize> = BTreeMap::new();
    for (op, _) in &all {
        *ops.entry(op.as_str()).or_default() += 1;
    }
    assert_eq!(ops, BTreeMap::from([("D", 10), ("I", 101), ("U", 33)]));
    let mut per_key: BTreeMap<i64, String> = BTreeMap::new();
    for (op, id) in &all {
        per_key.entry(*id).or_default().push_str(op);
    }
    for id in 1..=100 {
        let want = match (id % 3 == 0, id % 10 == 0) {
            (false, false) => "I",
            (true, false) => "IU",
            (false, true) => "ID",
            (true, true) => "IUD",
        };
        assert_eq!(per_key[&id], want, "key {id}");
    }
    let inserted: Vec<i64> = all
        .iter()
        .filter(|(o, _)| o == "I")
        .map(|(_, id)| *id)
        .collect();
    assert_eq!(inserted, (1..=101).collect::<Vec<_>>(), "in source order");
    assert_eq!(all.last(), Some(&("I".to_owned(), 101)));
    // The table's page names the sink, its root and its last append.
    let items = if e.source.is_postgres() {
        format!("{}.items", e.schema)
    } else {
        "items".to_owned()
    };
    let (code, page) = p
        .call("GET", &format!("/v1/pipelines/{}/tables/{items}", e.test))
        .await;
    assert_eq!(code, 200, "{page}");
    assert_eq!(page["sink_type"], "object_store", "{page}");
    let location = page["delta"]["location"].as_str().expect("a location");
    assert!(location.ends_with("/items/"), "{page}");
    assert!(
        page["delta"]["version"].as_u64() >= Some(5),
        "4 slices and the insert: {page}"
    );
    assert!(p.terminate().await.success());
    e.cleanup().await;
}
