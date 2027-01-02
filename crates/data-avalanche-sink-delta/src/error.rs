//! delta-rs errors → [`SinkError`]. A failure is `Permanent` only when retrying the same call
//! can't help (the data or the table is wrong, or delta-rs lacks a feature); everything else,
//! storage and network errors included, is `Transient` and the pipeline retries with backoff
//! (Data-Flow §Sink Commit Failure).

use std::error::Error;
use std::io;

use data_avalanche_core::{SinkError, tells_a_panic};
use deltalake::DeltaTableError;
use deltalake::kernel::transaction::{CommitConflictError, TransactionError};
use tokio::task::JoinError;

pub(crate) fn permanent(reason: impl Into<String>) -> SinkError {
    SinkError::Permanent {
        reason: reason.into(),
    }
}

/// delta-rs's invariant / CHECK constraint failure, which reaches us as text: DataFusion runs the
/// check and `From<DataFusionError> for DeltaTableError` turns its `External` error into
/// `Generic` (`delta_datafusion/data_validation.rs`, `mod.rs`).
fn failed_validation(text: &str) -> bool {
    text.contains("failed validation check") || text.contains("validation check failed")
}

/// DataFusion's memory pool refused an allocation (`ResourcesExhausted`, which reaches us as
/// `Generic` text). The pool is bounded only by `merge_memory_limit`, and the same set needs
/// the same memory on every replay.
fn out_of_memory(text: &str) -> bool {
    text.contains("Resources exhausted")
}

/// What a panicked task's `JoinError`, in `e` or behind it, says. `None` for a cancelled one.
fn panicked_task(e: &(dyn Error + 'static)) -> Option<String> {
    let mut cur = Some(e);
    while let Some(err) = cur {
        if let Some(join) = err.downcast_ref::<JoinError>() {
            return join.is_panic().then(|| join.to_string());
        }
        // `source` of an `io::Error` skips the error it wraps.
        cur = match err.downcast_ref::<io::Error>().and_then(io::Error::get_ref) {
            Some(wrapped) => Some(wrapped),
            None => err.source(),
        };
    }
    None
}

/// # Panics
/// On a panic in one of delta-rs's own tasks. It goes on here, where every delta-rs error passes,
/// for as an error it would pass for an outage, retried for ever (DA-CLUS-18). delta-rs gives the
/// task's `JoinError` in a `GenericError`, or only its text in a `Generic`.
pub(crate) fn sink_error(e: DeltaTableError) -> SinkError {
    use CommitConflictError as C;
    use DeltaTableError as E;
    if let Some(panic) = panicked_task(&e) {
        // Reported already, where it happened.
        std::panic::resume_unwind(Box::new(panic));
    }
    let reason = e.to_string();
    match e {
        E::Generic(text) if failed_validation(&text) => SinkError::Permanent { reason },
        E::Generic(text) if out_of_memory(&text) => SinkError::Permanent {
            reason: format!(
                "the MERGE needs more memory than sink.delta.merge_memory_limit allows (raise it, or \
                 flush fewer rows per commit): {text}"
            ),
        },
        E::Generic(text) if tells_a_panic(&text) => std::panic::resume_unwind(Box::new(text)),
        // The conflicts that aren't a lost race: retrying reads the same table and fails again.
        E::Transaction {
            source:
                TransactionError::CommitConflict(
                    C::Predicate { .. }
                    | C::UnsupportedWriterVersion(_)
                    | C::UnsupportedReaderVersion(_)
                    | C::CorruptedState { .. }
                    | C::NoMetadata,
                ),
        } => SinkError::Permanent { reason },
        E::SchemaMismatch { .. }
        | E::InvalidData { .. }
        | E::MetadataError(_)
        | E::CommitValidation { .. }
        | E::UnsupportedColumnMapping { .. }
        | E::MissingFeature { .. }
        | E::InvalidTableLocation(_)
        | E::NotATable(_)
        | E::Transaction {
            source:
                TransactionError::UnsupportedTableFeatures(_)
                | TransactionError::TableFeaturesRequired(_)
                | TransactionError::DeltaTableAppendOnly,
        } => SinkError::Permanent { reason },
        _ => SinkError::Transient { reason },
    }
}

#[cfg(test)]
mod tests {
    use deltalake::logstore::object_store::Error as ObjectStoreError;

    use super::*;

    /// A `JoinError` in each place delta-rs, or an error inside its own, may hold one.
    fn holders(join: impl Fn() -> tokio::task::JoinError) -> [DeltaTableError; 5] {
        let generic = || DeltaTableError::GenericError {
            source: Box::new(join()),
        };
        [
            generic(),
            DeltaTableError::GenericError {
                source: Box::new(generic()),
            },
            DeltaTableError::ObjectStore {
                source: ObjectStoreError::JoinError { source: join() },
            },
            DeltaTableError::Parquet {
                source: deltalake::parquet::errors::ParquetError::External(Box::new(join())),
            },
            DeltaTableError::Io {
                source: std::io::Error::other(join()),
            },
        ]
    }

    /// A panic in one of delta-rs's own tasks that it hands on as the error of the task, not as
    /// text, goes on as a panic too (DA-CLUS-18).
    #[tokio::test]
    async fn a_panicked_task_s_error_goes_on_as_a_panic() {
        let mut joins = Vec::new();
        for _ in 0..5 {
            let task = tokio::spawn(async { panic!("boom") });
            joins.push(task.await.expect_err("it panicked"));
        }
        let joins = std::cell::RefCell::new(joins);
        for e in holders(|| joins.borrow_mut().pop().expect("one for each")) {
            let shown = format!("{e:?}");
            let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sink_error(e)))
                .expect_err(&shown);
            let message = panic.downcast_ref::<String>().expect("the task's text");
            assert!(
                message.ends_with("panicked with message \"boom\""),
                "{message}"
            );
        }
    }

    /// A cancelled task is no panic: what it did is worth another try.
    #[tokio::test]
    async fn a_cancelled_task_s_error_is_transient() {
        let mut joins = Vec::new();
        for _ in 0..5 {
            let task = tokio::spawn(std::future::pending::<()>());
            task.abort();
            joins.push(task.await.expect_err("it was cancelled"));
        }
        let joins = std::cell::RefCell::new(joins);
        for e in holders(|| joins.borrow_mut().pop().expect("one for each")) {
            let e = sink_error(e);
            assert!(e.is_transient(), "{e}");
        }
    }

    /// Only a task's own error, or delta-rs's text of one, is a panic of ours: a store's answer
    /// may speak of a panic in the store.
    #[test]
    fn a_store_that_speaks_of_its_own_panic_is_an_outage() {
        let e = sink_error(DeltaTableError::ObjectStore {
            source: ObjectStoreError::Generic {
                store: "S3",
                source: "500: task 7 panicked".into(),
            },
        });
        assert!(e.is_transient(), "{e}");
    }

    #[test]
    fn data_errors_are_permanent_and_storage_errors_transient() {
        let e = sink_error(DeltaTableError::SchemaMismatch { msg: "x".into() });
        assert!(matches!(e, SinkError::Permanent { .. }), "{e}");
        let e = sink_error(DeltaTableError::Generic("connection reset".into()));
        assert!(e.is_transient(), "{e}");
        let e = sink_error(DeltaTableError::Transaction {
            source: TransactionError::DeltaTableAppendOnly,
        });
        assert!(matches!(e, SinkError::Permanent { .. }), "{e}");
        let e = sink_error(DeltaTableError::InvalidData {
            message: "x".into(),
        });
        assert!(matches!(e, SinkError::Permanent { .. }), "{e}");
        let e = sink_error(DeltaTableError::ObjectStore {
            source: ObjectStoreError::Generic {
                store: "S3",
                source: "connection reset".into(),
            },
        });
        assert!(e.is_transient(), "{e}");
        let conflict = |c| DeltaTableError::Transaction {
            source: TransactionError::CommitConflict(c),
        };
        let e = sink_error(conflict(CommitConflictError::ConcurrentTransaction));
        assert!(e.is_transient(), "{e}");
        let e = sink_error(conflict(CommitConflictError::Predicate {
            source: "a bad predicate".into(),
        }));
        assert!(matches!(e, SinkError::Permanent { .. }), "{e}");
        // delta-rs's invariant check, as `From<DataFusionError>` wraps it (the real error is
        // built in `write.rs`'s tests).
        let e = sink_error(DeltaTableError::Generic(
            "External error: Invalid data found: 1 rows failed validation check.".into(),
        ));
        assert!(matches!(e, SinkError::Permanent { .. }), "{e}");
        // DataFusion's memory pool, past `merge_memory_limit`.
        let e = sink_error(DeltaTableError::Generic(
            "Resources exhausted: Failed to allocate additional 1.0 MB for HashJoinInput".into(),
        ));
        assert!(matches!(e, SinkError::Permanent { .. }), "{e}");
        assert!(e.to_string().contains("merge_memory_limit"), "{e}");
    }
}
