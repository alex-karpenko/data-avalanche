//! E2E hooks (feature `e2e-hooks`), never built into a release.
//!
//! Crash points (Q-M6b-5): `DATA_AVALANCHE_E2E_CRASH=<point>[:<n>]` aborts the process at the
//! `n`th time (default 1) the worker reaches `point`, as a `kill -9` there would. Points:
//! `sink_committed`, `chunk_read`, `checkpoint_persisted`, `chunk_emitted`, `schemas_cached`.
//!
//! A held chunk: with `DATA_AVALANCHE_E2E_HOLD=<file>`, a snapshot chunk that was read waits for
//! as long as the file exists before it goes to the worker.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use data_avalanche_pipeline::{HookAction, HookPoint, Hooks};

pub const CRASH_VAR: &str = "DATA_AVALANCHE_E2E_CRASH";

pub const HOLD_VAR: &str = "DATA_AVALANCHE_E2E_HOLD";

/// Holds every chunk read while its file exists.
#[derive(Debug)]
pub struct HoldChunks(pub PathBuf);

impl Hooks for HoldChunks {
    fn at(&self, point: &HookPoint) -> HookAction {
        if let HookPoint::ChunkRead { table } = point
            && self.0.exists()
        {
            eprintln!("data-avalanche: {HOLD_VAR}: holding a chunk of {table}");
            // The read's task blocks its thread; the runtime moves its other tasks away.
            tokio::task::block_in_place(|| {
                while self.0.exists() {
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
