//! What the worker reports as it happens: the timings and the counts the metrics' histograms and
//! event counters take (System-Overview §Observability catalogue). Its state (the lag, the
//! buffer, the snapshots) is in [`crate::WorkerStatus`] instead, which the owner samples.

use std::fmt::Debug;
use std::time::Duration;

use data_avalanche_core::{CommitCost, SchemaChange, TableRef};

/// The owner's ears; every method defaults to nothing, and none may block.
pub trait Observer: Send + Sync + Debug {
    /// A flush is durable: the rows of its change sets, and the time from when the writer took
    /// it up until then.
    fn flushed(&self, rows: u64, took: Duration) {
        let _ = (rows, took);
    }

    /// `table`'s change set was committed: the rows it wrote, what the commit cost the sink, and
    /// how long it took, retries and their backoff included. A set the sink skipped as already
    /// covered wrote nothing and isn't reported.
    fn committed(&self, table: &TableRef, rows: u64, cost: CommitCost, took: Duration) {
        let _ = (table, rows, cost, took);
    }

    /// A commit attempt failed: a transient failure that is retried, or the sink's refusal.
    fn commit_failed(&self) {}

    /// A snapshot chunk was read from the source.
    fn chunk_read(&self, took: Duration) {
        let _ = took;
    }

    /// The sink evolved `table` by `changes`: fully, or degraded, with `warning` saying what it
    /// left undone. A change the sink refused halts the table instead, and isn't reported here.
    fn schema_evolved(&self, table: &TableRef, changes: &[SchemaChange], warning: Option<&str>) {
        let _ = (table, changes, warning);
    }
}

/// Hears nothing: a worker without an owner's metrics (tests).
#[derive(Debug, Clone, Copy, Default)]
pub struct NoObserver;

impl Observer for NoObserver {}
