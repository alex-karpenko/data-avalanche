//! E2E hooks (feature `e2e-hooks`), never built into a release.
//!
//! Crash points (Q-M6b-5): `DATA_AVALANCHE_E2E_CRASH=<point>[:<n>]` aborts the process at the
//! `n`th time (default 1) the worker reaches `point`, as a `kill -9` there would. Points:
//! `sink_committed`, `chunk_read`, `checkpoint_persisted`, `chunk_emitted`, `schemas_cached`.
//!
//! A held chunk: with `DATA_AVALANCHE_E2E_HOLD=<file>`, a snapshot chunk that was read waits for
//! as long as the file exists, five minutes at most, before it goes to the worker. Not together
//! with a crash point.
//!
//! An ended task: with `DATA_AVALANCHE_E2E_END=<file>`, the API server's task is aborted once the
//! file exists, as a panic would end it.

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use data_avalanche_pipeline::{HookAction, HookPoint, Hooks, NoHooks};

pub const CRASH_VAR: &str = "DATA_AVALANCHE_E2E_CRASH";

pub const HOLD_VAR: &str = "DATA_AVALANCHE_E2E_HOLD";

pub const END_VAR: &str = "DATA_AVALANCHE_E2E_END";

/// Aborts `task` once the file [`END_VAR`] names exists.
pub fn end_on_cue(task: tokio::task::AbortHandle) -> Option<tokio::task::JoinHandle<()>> {
    let file = PathBuf::from(std::env::var_os(END_VAR).filter(|v| !v.is_empty())?);
    Some(tokio::spawn(async move {
        while !file.exists() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        eprintln!("data-avalanche: {END_VAR}: ending the API server");
        task.abort();
    }))
}

/// How long a chunk is held at most, so that a process its test left behind doesn't poll for ever.
const HOLD_LIMIT: Duration = Duration::from_secs(300);

/// The hooks the values of [`HOLD_VAR`] and [`CRASH_VAR`] ask for.
///
/// # Errors
/// Both are set, or the crash point is no point.
pub fn hooks(hold: Option<OsString>, crash: Option<String>) -> Result<Arc<dyn Hooks>, String> {
    let hold = hold.filter(|v| !v.is_empty());
    let crash = crash.filter(|v| !v.is_empty());
    Ok(match (hold, crash) {
        (Some(_), Some(_)) => return Err(format!("{HOLD_VAR} and {CRASH_VAR}: set only one")),
        (Some(file), None) => Arc::new(HoldChunks {
            file: file.into(),
            limit: HOLD_LIMIT,
        }),
        (None, Some(point)) => Arc::new(CrashAt::parse(&point)?),
        (None, None) => Arc::new(NoHooks),
    })
}

/// Holds every chunk read while its file exists, `limit` at most.
#[derive(Debug)]
pub struct HoldChunks {
    pub file: PathBuf,
    pub limit: Duration,
}

impl Hooks for HoldChunks {
    fn at(&self, point: &HookPoint) -> HookAction {
        if let HookPoint::ChunkRead { table } = point
            && self.file.exists()
        {
            eprintln!("data-avalanche: {HOLD_VAR}: holding a chunk of {table}");
            // The read's task blocks its thread; the runtime moves its other tasks away.
            tokio::task::block_in_place(|| {
                let until = Instant::now() + self.limit;
                while self.file.exists() {
                    if Instant::now() >= until {
                        eprintln!("data-avalanche: {HOLD_VAR}: held too long, going on");
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
            });
        }
        HookAction::Continue
    }
}

#[derive(Debug)]
pub struct CrashAt {
    point: &'static str,
    nth: usize,
    seen: AtomicUsize,
}

fn name(point: &HookPoint) -> &'static str {
    match point {
        HookPoint::SinkCommitted { .. } => "sink_committed",
        HookPoint::ChunkRead { .. } => "chunk_read",
        HookPoint::CheckpointPersisted { .. } => "checkpoint_persisted",
        HookPoint::ChunkEmitted { .. } => "chunk_emitted",
        HookPoint::SchemasCached => "schemas_cached",
    }
}

impl CrashAt {
    /// # Errors
    /// The value names no point, or its count isn't a positive number.
    pub fn parse(value: &str) -> Result<Self, String> {
        let (point, nth) = match value.split_once(':') {
            Some((p, n)) => (
                p,
                n.parse::<usize>()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or_else(|| format!("{CRASH_VAR}: {n:?} isn't a positive count"))?,
            ),
            None => (value, 1),
        };
        let point = [
            "sink_committed",
            "chunk_read",
            "checkpoint_persisted",
            "chunk_emitted",
            "schemas_cached",
        ]
        .into_iter()
        .find(|p| *p == point)
        .ok_or_else(|| format!("{CRASH_VAR}: {point:?} isn't a crash point"))?;
        Ok(Self {
            point,
            nth,
            seen: AtomicUsize::new(0),
        })
    }

    fn due(&self, point: &HookPoint) -> bool {
        name(point) == self.point && self.seen.fetch_add(1, Ordering::SeqCst) + 1 == self.nth
    }
}

impl Hooks for CrashAt {
    fn at(&self, point: &HookPoint) -> HookAction {
        if self.due(point) {
            eprintln!("data-avalanche: {CRASH_VAR}: aborting at {point:?}");
            std::process::abort();
        }
        HookAction::Continue
    }
}

#[cfg(test)]
mod tests {
    use data_avalanche_core::TableRef;

    use super::*;

    #[test]
    fn a_hold_and_a_crash_point_are_refused_together() {
        let both = hooks(Some("f".into()), Some("chunk_emitted".into()));
        let refused = both.expect_err("the pair");
        assert!(
            refused.contains(HOLD_VAR) && refused.contains(CRASH_VAR),
            "{refused}"
        );
        assert!(hooks(Some("f".into()), None).is_ok());
        assert!(hooks(Some("f".into()), Some(String::new())).is_ok());
        assert!(hooks(None, Some("chunk_emitted".into())).is_ok());
        assert!(hooks(None, Some("nowhere".into())).is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_hold_ends_after_its_limit() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let hold = HoldChunks {
            file: file.path().to_owned(),
            limit: Duration::from_millis(100),
        };
        let read = HookPoint::ChunkRead {
            table: TableRef::new("public", "a"),
        };
        let held = tokio::spawn(async move { hold.at(&read) });
        let action = tokio::time::timeout(Duration::from_secs(5), held)
            .await
            .expect("the hold ends while its file is still there")
            .unwrap();
        assert_eq!(action, HookAction::Continue);
    }

    #[test]
    fn a_crash_point_is_due_at_its_nth_pass() {
        let c = CrashAt::parse("sink_committed:2").unwrap();
        let commit = HookPoint::SinkCommitted {
            table: TableRef::new("public", "a"),
        };
        assert!(!c.due(&HookPoint::SchemasCached));
        assert!(!c.due(&commit));
        assert!(c.due(&commit));
        assert!(!c.due(&commit), "once");
        assert!(
            CrashAt::parse("schemas_cached")
                .unwrap()
                .due(&HookPoint::SchemasCached)
        );
        assert!(CrashAt::parse("nowhere").is_err());
        assert!(CrashAt::parse("chunk_emitted:0").is_err());
    }
}
