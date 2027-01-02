//! Scenario 5, TOAST (D-IMPL-3): an UPDATE that leaves a TOASTed column alone sends it as
//! unchanged, and the lake keeps the value, whether the row's earlier version is in the lake
//! already or in the same batch.

use std::time::Duration;

use data_avalanche_testkit::require_it;

use crate::harness::{E2e, Options, eventually};

const BIG: usize = 100_000;

/// The lake's `id`, `n` and the length of `big`.
async fn lake(e: &E2e) -> Vec<(String, String, usize)> {
    e.rows("blobs", &["id", "n", "big"])
        .await
        .into_iter()
        .map(|r| (r[0].clone(), r[1].clone(), r[2].len()))
        .collect()
}

fn row(id: u32, n: u32) -> (String, String, usize) {
    (id.to_string(), n.to_string(), BIG)
}

#[tokio::test]
async fn an_update_that_leaves_a_toasted_column_keeps_its_value() {
    require_it!();
    crate::postgres_only!();
    // EXTERNAL: stored out of line, uncompressed, so the value is TOASTed.
    let e = E2e::new(
        "toast",
        "CREATE TABLE blobs (id bigint PRIMARY KEY, n int, big text);
         ALTER TABLE blobs ALTER COLUMN big SET STORAGE EXTERNAL;",
        Options {
            tables: ", snapshots: { mode: never }",
            ..Options::default()
        },
    )
    .await;
    let mut p = e.start(&[]);
    p.ready().await;
    e.streaming().await;

    e.exec(&format!(
        "INSERT INTO blobs VALUES (1, 0, repeat('x', {BIG}))"
    ))
    .await;
    e.mirrored("blobs", &["id", "n", "big"]).await;

    // Across batches: the row's value is in the lake already.
    e.exec("UPDATE blobs SET n = 1 WHERE id = 1").await;
    e.mirrored("blobs", &["id", "n"]).await;
    assert_eq!(lake(&e).await, [row(1, 1)]);

    // Within one batch: the insert and the updates collapse into one upsert.
    e.exec(&format!(
        "BEGIN;
         INSERT INTO blobs VALUES (2, 0, repeat('y', {BIG}));
         UPDATE blobs SET n = 2 WHERE id = 2;
         UPDATE blobs SET n = 2 WHERE id = 1;
         UPDATE blobs SET n = 3 WHERE id = 1;
         COMMIT"
    ))
    .await;
    e.mirrored("blobs", &["id", "n"]).await;
    assert_eq!(lake(&e).await, [row(1, 3), row(2, 2)]);
    e.mirrored("blobs", &["id", "n", "big"]).await;
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// An update that leaves a TOASTed value alone, of a row the lake never held or under a new
/// key, writes NULL (the value isn't in the stream): the metric counts both, and the status names
/// the table and the way out.
#[tokio::test]
async fn a_value_the_lake_never_held_is_null_and_said() {
    require_it!();
    crate::postgres_only!();
    let e = E2e::new(
        "toast_null",
        &format!(
            "CREATE TABLE blobs (id bigint PRIMARY KEY, n int, big text);
             ALTER TABLE blobs ALTER COLUMN big SET STORAGE EXTERNAL;
             INSERT INTO blobs VALUES (1, 0, repeat('x', {BIG}));"
        ),
        Options {
            tables: ", snapshots: { mode: never }",
            ..Options::default()
        },
    )
    .await;
    let mut p = e.start(&[]);
    p.ready().await;
    e.streaming().await;
    e.exec("UPDATE blobs SET n = 1 WHERE id = 1").await;
    e.mirrored("blobs", &["id", "n"]).await;
    e.exec(&format!(
        "INSERT INTO blobs VALUES (2, 0, repeat('y', {BIG}))"
    ))
    .await;
    e.mirrored("blobs", &["id", "n"]).await;
    e.exec("UPDATE blobs SET id = 3 WHERE id = 2").await;
    e.mirrored("blobs", &["id", "n"]).await;
    assert_eq!(
        e.rows("blobs", &["id", "big"]).await,
        [["1", "NULL"], ["3", "NULL"]].map(|r| r.map(str::to_owned).to_vec())
    );
    eventually(
        "the metric counts both",
        Duration::from_secs(10),
        async || {
            p.metrics().await.lines().any(|l| {
                l.starts_with("data_avalanche_sink_rows_missing_values_total") && l.ends_with(" 2")
            })
        },
    )
    .await;
    let said = format!("table {}.blobs: rows hold NULL", e.schema);
    eventually("the warning", Duration::from_secs(10), async || {
        p.log().contains(&said)
    })
    .await;
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// DA-SNAP-34: a chunk is read and held before the worker gets it, and every row's small column is
/// updated meanwhile. The stream brings the updates, without the large values, before the chunk
/// arrives: no value is missing after the copy.
#[tokio::test]
async fn an_update_during_a_chunk_s_read_keeps_the_value_it_leaves_out() {
    require_it!();
    crate::postgres_only!();
    let e = E2e::new(
        "toast_copy",
        "CREATE TABLE blobs (id bigint PRIMARY KEY, n int, big text);
         ALTER TABLE blobs ALTER COLUMN big SET STORAGE EXTERNAL;
         INSERT INTO blobs SELECT i, 0, repeat(md5(i::text), 1600) FROM generate_series(1, 100) i;",
        Options {
            tables: ", snapshots: { mode: initial, chunk_size: 50 }",
            ..Options::default()
        },
    )
    .await;
    let dir = tempfile::tempdir().expect("a temp dir");
    let hold = dir.path().join("hold");
    std::fs::write(&hold, "").expect("the hold file");
    let mut p = e.start(&[("DATA_AVALANCHE_E2E_HOLD", hold.to_str().expect("UTF-8"))]);
    p.ready().await;
    eventually("a chunk is held", Duration::from_secs(60), async || {
        p.log().contains("holding a chunk of")
    })
    .await;
    e.exec("UPDATE blobs SET n = 1").await;
    // Only the stream can have written: the table's one read is held.
    eventually(
        "the stream wrote the updates",
        Duration::from_secs(60),
        async || e.ids("blobs").await.len() == 100,
    )
    .await;
    std::fs::remove_file(&hold).expect("the hold file removed");
    e.completed("blobs", None).await;
    e.mirrored("blobs", &["id", "n", "big"]).await;
    assert!(p.terminate().await.success());
    e.cleanup().await;
}
