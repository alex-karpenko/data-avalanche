//! The commit marker on a Delta table (Data-Flow §Delta Lake realization, D-IMPL-7).
//!
//! - **Fence:** every commit carries the app-transaction `txn { app_id:
//!   "data-avalanche/<pipeline_id>/owner", version: owner_epoch }`. Delta keeps the latest `txn`
//!   version per app in the table state (checkpoints included), so a foreign commit can't hide it.
//! - **Position:** the commit's `commitInfo` carries `data-avalanche.committed_position`,
//!   `.owner_epoch` and `.pipeline`, and on a changelog table's append that ends in a slice
//!   `.pin` (`{"txn": <tagged identity>, "events": <n>}`, S-M19a.3), and on a changelog table
//!   once it has appended a snapshot log `.snapshot` (`{"job": <id>}` for a job's `T`, `{"run":
//!   <id>, "rows_before": <n>, "cursor": <text>}` for a chunk, DA-SINK-23). `commitInfo` is per commit,
//!   so the sink walks back from the latest version to the last commit of its own pipeline, past
//!   foreign ones (an external OPTIMIZE; gap DA-X-10).

use std::collections::HashMap;

use data_avalanche_core::{SinkError, SnapshotStep, SourcePosition, TxnPin};
use deltalake::DeltaTableError;
use deltalake::logstore::LogStore;
use serde_json::Value;

use crate::error::{permanent, sink_error};

pub const POSITION_KEY: &str = "data-avalanche.committed_position";
pub const EPOCH_KEY: &str = "data-avalanche.owner_epoch";
pub const PIPELINE_KEY: &str = "data-avalanche.pipeline";
pub const PIN_KEY: &str = "data-avalanche.pin";
pub const SNAPSHOT_KEY: &str = "data-avalanche.snapshot";

/// How many commits a walk-back reads (the position, the pin, and an append's own-marker check)
/// before giving up. Past it, the position is unknown and the guard skips nothing; a replay is
/// then an idempotent re-write on a mirror table. On a changelog table an append whose marker the
/// walk-back can't find is refused Permanent (the verdict is Unknown, not "not committed").
pub const MAX_WALK_BACK: u64 = 1000;

/// The fence's app id.
pub fn app_id(pipeline_id: &str) -> String {
    format!("data-avalanche/{pipeline_id}/owner")
}

/// What an own positioned commit recorded: its position and, on a changelog table, its pin and
/// its snapshot step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stored {
    pub position: SourcePosition,
    pub pin: Option<TxnPin>,
    pub snapshot: Option<SnapshotStep>,
}

/// The `commitInfo` entries of one commit. `position` is `None` on a commit that doesn't finish
/// the change set (the truncate before its MERGE, an evolve), so the walk-back never stops there.
/// `pin` and `snapshot` are written only with a position.
pub fn commit_metadata(
    pipeline_id: &str,
    owner_epoch: u64,
    position: Option<&SourcePosition>,
    pin: Option<&TxnPin>,
    snapshot: Option<&SnapshotStep>,
) -> HashMap<String, Value> {
    let mut m = HashMap::from([
        (PIPELINE_KEY.to_string(), Value::from(pipeline_id)),
        (EPOCH_KEY.to_string(), Value::from(owner_epoch)),
    ]);
    if let Some(p) = position {
        m.insert(POSITION_KEY.to_string(), Value::from(p.to_tagged()));
        if let Some(pin) = pin {
            m.insert(
                PIN_KEY.to_string(),
                serde_json::json!({ "txn": pin.txn.to_tagged(), "events": pin.events }),
            );
        }
        if let Some(step) = snapshot {
            let value = match step {
                SnapshotStep::Truncate { job } => serde_json::json!({ "job": job }),
                SnapshotStep::Chunk {
                    run,
                    rows_before,
                    cursor,
                } => {
                    serde_json::json!({ "run": run, "rows_before": rows_before, "cursor": cursor })
                }
            };
            m.insert(SNAPSHOT_KEY.to_string(), value);
        }
    }
    m
}

fn parse_snapshot(value: &Value) -> Result<SnapshotStep, String> {
    let text = |k: &str| value.get(k).and_then(Value::as_str).map(str::to_owned);
    match (text("job"), text("run")) {
        (Some(job), None) => Ok(SnapshotStep::Truncate { job }),
        (None, Some(run)) => Ok(SnapshotStep::Chunk {
            run,
            rows_before: value
                .get("rows_before")
                .and_then(Value::as_u64)
                .ok_or_else(|| format!("the snapshot step {value} has no rows_before"))?,
            cursor: text("cursor")
                .ok_or_else(|| format!("the snapshot step {value} has no cursor"))?,
        }),
        _ => Err(format!(
            "the snapshot step {value} is neither a job's nor a run's"
        )),
    }
}

fn parse_pin(value: &Value) -> Result<TxnPin, String> {
    let txn = value
        .get("txn")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("the pin {value} has no txn"))?;
    let events = value
        .get("events")
        .and_then(Value::as_u64)
        .ok_or_else(|| format!("the pin {value} has no events"))?;
    Ok(TxnPin {
        txn: SourcePosition::parse_tagged(txn)
            .map_err(|e| format!("the pin's txn {txn:?}: {e}"))?,
        events,
    })
}

/// The marker `pipeline_id` recorded in one commit file (newline-delimited JSON actions), or
/// `None` when the commit isn't one of its positioned commits.
pub fn own_marker(commit: &[u8], pipeline_id: &str) -> Result<Option<Stored>, String> {
    for line in commit.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
        let action: Value =
            serde_json::from_slice(line).map_err(|e| format!("a commit line: {e}"))?;
        let Some(info) = action.get("commitInfo") else {
            continue;
        };
        if info.get(PIPELINE_KEY).and_then(Value::as_str) != Some(pipeline_id) {
            return Ok(None);
        }
        let Some(tagged) = info.get(POSITION_KEY).and_then(Value::as_str) else {
            return Ok(None);
        };
        let position = SourcePosition::parse_tagged(tagged)
            .map_err(|e| format!("the committed position {tagged:?}: {e}"))?;
        let pin = info.get(PIN_KEY).map(parse_pin).transpose()?;
        let snapshot = info.get(SNAPSHOT_KEY).map(parse_snapshot).transpose()?;
        return Ok(Some(Stored {
            position,
            pin,
            snapshot,
        }));
    }
    Ok(None)
}

/// What the walk-back found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalkBack {
    Found {
        version: u64,
        stored: Stored,
    },
    /// Reached `stop` (the version of the own commit the caller already knows) without a newer one.
    Reached,
    /// Read down to version 0: the pipeline never positioned a commit in this table.
    NotFound,
    /// A commit file is gone (expired-log cleanup), or [`MAX_WALK_BACK`] commits were read,
    /// before an own positioned commit: whether the pipeline wrote one isn't known.
    Gone,
}

/// Why the walk-back stopped without an answer (DA-SINK-24).
#[derive(Debug)]
pub enum WalkBackError {
    /// A commit file couldn't be read (storage, network): retried like any storage error.
    Read(DeltaTableError),
    /// A commit in the walk doesn't parse (a line that isn't JSON, or an own commit's position or pin):
    /// retrying reads the same bytes.
    Marker(String),
}

impl From<WalkBackError> for SinkError {
    fn from(e: WalkBackError) -> Self {
        match e {
            WalkBackError::Read(e) => sink_error(e),
            WalkBackError::Marker(reason) => permanent(reason),
        }
    }
}

/// Reads commits from `latest` down and returns the newest one this pipeline positioned. It stops
/// at `stop` (the version of the own commit the caller already knows), at version 0, at a commit
/// file that is gone (expired-log cleanup) and after [`MAX_WALK_BACK`] commits.
pub async fn walk_back(
    log: &dyn LogStore,
    latest: u64,
    stop: Option<u64>,
    pipeline_id: &str,
) -> Result<WalkBack, WalkBackError> {
    let mut version = latest;
    for _ in 0..MAX_WALK_BACK {
        if stop.is_some_and(|s| version <= s) {
            return Ok(WalkBack::Reached);
        }
        let Some(bytes) = log
            .read_commit_entry(version)
            .await
            .map_err(WalkBackError::Read)?
        else {
            return Ok(WalkBack::Gone);
        };
        if let Some(stored) = own_marker(&bytes, pipeline_id).map_err(WalkBackError::Marker)? {
            return Ok(WalkBack::Found { version, stored });
        }
        let Some(previous) = version.checked_sub(1) else {
            return Ok(WalkBack::NotFound);
        };
        version = previous;
    }
    Ok(WalkBack::Gone)
}

#[cfg(test)]
mod tests {
    use data_avalanche_core::position::Lsn;

    use super::*;

    #[test]
    fn a_walk_back_error_is_transient_for_a_read_and_permanent_for_a_marker() {
        let e = SinkError::from(WalkBackError::Read(DeltaTableError::ObjectStore {
            source: deltalake::logstore::object_store::Error::Generic {
                store: "S3",
                source: "connection reset".into(),
            },
        }));
        assert!(e.is_transient(), "{e}");
        let e = SinkError::from(WalkBackError::Marker("x".into()));
        assert!(matches!(e, SinkError::Permanent { .. }), "{e}");
    }

    fn commit(info: Value) -> Vec<u8> {
        let mut out = br#"{"add":{"path":"x.parquet"}}"#.to_vec();
        out.push(b'\n');
        out.extend(serde_json::to_vec(&serde_json::json!({ "commitInfo": info })).unwrap());
        out.push(b'\n');
        out
    }

    #[test]
    fn the_app_id_names_the_pipeline() {
        assert_eq!(app_id("orders"), "data-avalanche/orders/owner");
    }

    #[test]
    fn own_commits_are_recognized_by_pipeline_and_position() {
        let pos = SourcePosition::Pg(Lsn(0x16B3748));
        let ours = commit(Value::Object(
            commit_metadata("orders", 3, Some(&pos), None, None)
                .into_iter()
                .collect(),
        ));
        let stored = Stored {
            position: pos.clone(),
            pin: None,
            snapshot: None,
        };
        assert_eq!(own_marker(&ours, "orders").unwrap(), Some(stored));
        assert_eq!(own_marker(&ours, "other").unwrap(), None);
        let unpositioned = commit(Value::Object(
            commit_metadata("orders", 3, None, None, None)
                .into_iter()
                .collect(),
        ));
        assert_eq!(own_marker(&unpositioned, "orders").unwrap(), None);
        let foreign = commit(serde_json::json!({ "operation": "OPTIMIZE" }));
        assert_eq!(own_marker(&foreign, "orders").unwrap(), None);
    }

    #[test]
    fn metadata_holds_the_tagged_position_and_the_epoch() {
        let m = commit_metadata("p", 7, Some(&SourcePosition::Pg(Lsn(16))), None, None);
        assert_eq!(m[POSITION_KEY], "pg:0/10");
        assert_eq!(m[EPOCH_KEY], 7);
        assert_eq!(m[PIPELINE_KEY], "p");
        assert!(
            !m.contains_key(PIN_KEY),
            "a commit without a pin records none"
        );
    }

    /// DA-SINK-23: a snapshot step is written with a position, and reads back; one that is
    /// neither a job's nor a run's is corrupt.
    #[test]
    fn a_snapshot_step_reads_back() {
        let pos = SourcePosition::Pg(Lsn(16));
        for step in [
            SnapshotStep::Truncate { job: "p~j".into() },
            SnapshotStep::Chunk {
                run: "r1".into(),
                rows_before: 3,
                cursor: r#"{"key":[]}"#.into(),
            },
        ] {
            let m = commit_metadata("p", 1, Some(&pos), None, Some(&step));
            let line = serde_json::json!({ "commitInfo": m }).to_string();
            let stored = own_marker(line.as_bytes(), "p").unwrap().unwrap();
            assert_eq!(stored.snapshot, Some(step.clone()));
            let unpositioned = commit_metadata("p", 1, None, None, Some(&step));
            assert!(!unpositioned.contains_key(SNAPSHOT_KEY));
        }
        for bad in [
            serde_json::json!({}),
            serde_json::json!({ "run": "r" }),
            serde_json::json!({ "job": "j", "run": "r" }),
        ] {
            let line = serde_json::json!({ "commitInfo": {
                PIPELINE_KEY: "p", POSITION_KEY: "pg:0/10", SNAPSHOT_KEY: bad } })
            .to_string();
            assert!(own_marker(line.as_bytes(), "p").is_err(), "{line}");
        }
    }

    #[test]
    fn a_pinned_commit_reads_back_its_pin() {
        let pin = TxnPin {
            txn: SourcePosition::Pg(Lsn(0x30)),
            events: 2,
        };
        let pos = SourcePosition::Pg(Lsn(0x20));
        let m = commit_metadata("p", 1, Some(&pos), Some(&pin), None);
        assert_eq!(
            m[PIN_KEY],
            serde_json::json!({ "txn": "pg:0/30", "events": 2 })
        );
        let read = own_marker(&commit(Value::Object(m.into_iter().collect())), "p").unwrap();
        assert_eq!(
            read,
            Some(Stored {
                position: pos,
                pin: Some(pin.clone()),
                snapshot: None,
            })
        );
        let unpositioned = commit_metadata("p", 1, None, Some(&pin), None);
        assert!(
            !unpositioned.contains_key(PIN_KEY),
            "a pin needs a position"
        );
    }

    #[test]
    fn a_corrupt_marker_is_an_error_not_absent() {
        let bad = commit(serde_json::json!({ PIPELINE_KEY: "p", POSITION_KEY: "pg:nope" }));
        assert!(own_marker(&bad, "p").is_err());
        assert!(own_marker(b"{not json", "p").is_err());
        let pin = commit(
            serde_json::json!({ PIPELINE_KEY: "p", POSITION_KEY: "pg:0/10", PIN_KEY: { "txn": "pg:0/20" } }),
        );
        assert!(
            own_marker(&pin, "p").is_err(),
            "a pin without its events is corrupt"
        );
        let pin = commit(
            serde_json::json!({ PIPELINE_KEY: "p", POSITION_KEY: "pg:0/10", PIN_KEY: { "txn": "nope", "events": 1 } }),
        );
        assert!(
            own_marker(&pin, "p").is_err(),
            "a pin whose txn isn't a position is corrupt"
        );
    }
}
