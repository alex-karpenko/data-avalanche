//! PostgreSQL 19 at `wal_level = replica` (DA-SRC-40), on test-infra's
//! `postgres-19-wal-replica`. Its own binary: `weekly.yml` runs the `pg` tests against older
//! servers, which have no such service.

#[allow(dead_code)] // the helpers this test doesn't use
#[path = "pg/common.rs"]
mod common;

use data_avalanche_core::{ChangeStream, Op, StreamItem};
use data_avalanche_testkit::require_it;

use crate::common::{admin_on, cleanup, collect, connector, first_stream, fresh, pipeline_on};

const PORT: u16 = 55425;

async fn setting(a: &tokio_postgres::Client, name: &str) -> String {
    a.query_one("SELECT current_setting($1)", &[&name])
        .await
        .unwrap()
        .get(0)
}

/// The start check accepts the server, and the pipeline's slot turns logical decoding on, so the
/// stream reads an insert.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_wal_level_streams_on_19() {
    require_it!();
    let a = admin_on(PORT).await;
    assert_eq!(setting(&a, "wal_level").await, "replica");
    let n = fresh(
        &a,
        "wal_replica",
        "CREATE TABLE t (id bigint PRIMARY KEY, v text);",
    )
    .await;
    let c = connector(&pipeline_on(PORT, &n, &["*"], "", ""));
    let p = c
        .preflight()
        .await
        .expect("wal_level = replica on 19 is accepted");
    assert!(p.warnings.is_empty(), "{:?}", p.warnings);
    let (mut s, _, _) = first_stream(&c).await;
    assert_eq!(setting(&a, "effective_wal_level").await, "logical");
    a.execute(
        &format!("INSERT INTO {}.t VALUES (1, 'one')", n.schema),
        &[],
    )
    .await
    .unwrap();
    let items = collect(&mut s, 1, 20).await;
    assert!(
        items.iter().any(
            |i| matches!(i, StreamItem::Change(e) if e.op == Op::Insert && e.table == n.table("t"))
        ),
        "{items:?}"
    );
    s.close().await.unwrap();
    cleanup(&a, &n).await;
}
