//! A checkpoint the server purged after it was taken follows `binlog_purge_action` (G-26): at
//! `prepare` a re-snapshot or a halt, and past `prepare`, on the server's own refusal (error
//! 1236), an unreachable position or a halt. MariaDB's InnoDB binlog reports no purge before the
//! dump (no `BINLOG_GTID_POS`): there `prepare` resumes and the dump's refusal decides. Its own
//! test binary,
//! which cargo never runs beside the `mysql` tests: `PURGE BINARY LOGS` removes the binlogs their
//! streams read.

#[allow(dead_code)] // the helpers this test doesn't use
#[path = "mysql/common.rs"]
mod common;

use std::time::Duration;

use data_avalanche_core::{
    ChangeStream, Checkpoint, SnapshotReason, SourceConnector, SourceError, StartPlan,
};
use data_avalanche_testkit::require_it;
use mysql_async::prelude::Queryable;

use crate::common::{binlog_file, cleanup, connector, fresh, pipeline, target};

/// The error `result` ends in: the open's, else the stream's first.
async fn ended(result: Result<Box<dyn ChangeStream>, SourceError>) -> SourceError {
    let mut s = match result {
        Err(e) => return e,
        Ok(s) => s,
    };
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Err(e) = s.next().await {
                return e;
            }
        }
    })
    .await
    .expect("the stream ends")
}

#[tokio::test]
async fn a_purged_checkpoint_follows_the_purge_action() {
    require_it!();
    let (n, mut a) = fresh("binlog_purge", "CREATE TABLE t (id INT PRIMARY KEY)").await;
    let halts = connector(&pipeline(&n, &["t"], "", ""));
    let recovers = connector(&pipeline(
        &n,
        &["t"],
        "",
        ", binlog_purge_action: re_snapshot",
    ));
    let innodb = target().innodb_binlog;
    let tables = halts.resolve_tables().await.unwrap().tables;
    let cp = Checkpoint {
        position: halts.position_now().await.unwrap(),
        server: Some(halts.server_identity().await.unwrap()),
    };
    let resume = SourceConnector::prepare(&halts, Some(&cp), &[])
        .await
        .unwrap();
    assert_eq!(resume.plan, StartPlan::Resume);
    // A transaction after the checkpoint, in a binlog the server then purges.
    a.query_drop("INSERT INTO t VALUES (1); FLUSH BINARY LOGS")
        .await
        .unwrap();
    let current = binlog_file(&mut a).await;
    // MariaDB keeps the file it just closed until its binlog checkpoint moves on; the InnoDB
    // binlog refuses the purge (error 1378) while its checkpoint holds the file.
    let mut left = vec![];
    for _ in 0..50 {
        if let Err(e) = a
            .query_drop(format!("PURGE BINARY LOGS TO '{current}'"))
            .await
        {
            assert!(innodb, "{e}");
        }
        left = halts.binary_logs().await.unwrap();
        if left.first().map(|l| l.name.as_str()) == Some(current.as_str()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        left.first().map(|l| l.name.as_str()),
        Some(current.as_str()),
        "the purge left {left:?}"
    );
    // At a start: `error` halts, `re_snapshot` plans a snapshot, warning of the lost checkpoint.
    if innodb {
        for c in [&halts, &recovers] {
            let p = SourceConnector::prepare(c, Some(&cp), &[]).await.unwrap();
            assert_eq!(p.plan, StartPlan::Resume);
        }
    } else {
        check(
            false,
            "prepare",
            SourceConnector::prepare(&halts, Some(&cp), &[])
                .await
                .unwrap_err(),
        );
        let p = SourceConnector::prepare(&recovers, Some(&cp), &[])
            .await
            .expect("a re-snapshot");
        assert!(
            matches!(
                p.plan,
                StartPlan::Snapshot {
                    reason: SnapshotReason::PositionLost,
                    ..
                }
            ),
            "{:?}",
            p.plan
        );
        assert!(
            p.warnings.len() == 1 && p.warnings[0].contains(&cp.position.to_tagged()),
            "{:?}",
            p.warnings
        );
    }
    for (c, re_snapshot) in [(&halts, false), (&recovers, true)] {
        // The server's refusal, for a stream opened without the check.
        let e = ended(SourceConnector::open_stream(c, &cp, &tables).await).await;
        check(re_snapshot, "the dump", e);
    }
    cleanup(&n).await;
}

/// `re_snapshot` keeps the position unreachable; `error` halts the pipeline.
fn check(re_snapshot: bool, at: &str, e: SourceError) {
    match (re_snapshot, &e) {
        (true, SourceError::PositionUnreachable { .. }) => {}
        (false, SourceError::Permanent(m)) if m.contains("binlog_purge_action is error") => {}
        _ => panic!("{at}, re_snapshot {re_snapshot}: {e:?}"),
    }
}
