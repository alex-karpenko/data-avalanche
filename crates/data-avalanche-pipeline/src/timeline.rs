//! Where a start records the warnings that a table's changes before now are missing: a
//! `table.gap` event in the cluster's timeline (Data-Flow Phase 0 step 2 §). The start awaits
//! each before it persists what it decided, so a crash in between records it again at the next
//! start: a warning may repeat, never be lost.

use std::fmt::Debug;

use async_trait::async_trait;
use data_avalanche_core::TableRef;
use data_avalanche_state::StateError;

/// The owner's timeline, as a start sees it.
#[async_trait]
pub trait Timeline: Send + Sync + Debug {
    /// Records that `table`'s changes before now are missing, with the start's `warning` (its
    /// status's text, without the table's name). Returns once the event is durable; an error
    /// fails the start, which is retried.
    async fn gap(&self, table: &TableRef, warning: &str) -> Result<(), StateError>;
}

/// Records nothing: a worker without an owner's timeline (tests).
#[derive(Debug, Clone, Copy, Default)]
pub struct NoTimeline;

#[async_trait]
impl Timeline for NoTimeline {
    async fn gap(&self, _table: &TableRef, _warning: &str) -> Result<(), StateError> {
        Ok(())
    }
}
