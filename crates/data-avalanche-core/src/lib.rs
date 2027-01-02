//! Domain types shared by every data-avalanche crate. Nothing in this crate performs I/O.
//!
//! Public-API conventions (every data-avalanche library crate follows them):
//! - every public type is re-exported at the crate root, so callers import `data_avalanche_core::X`;
//! - a type with a canonical text form implements `Display` and `FromStr`, and the two round-trip;
//! - errors are `thiserror` types named after what failed (`DecimalError`, `PositionError`), and
//!   `FromStr::Err` is that type.

pub mod append;
pub mod change_log;
pub mod change_set;
pub mod classify;
pub mod columnar;
pub mod convert;
pub mod decimal;
pub mod event;
pub mod halts;
pub mod logical;
pub mod panics;
pub mod position;
pub mod schema;
pub mod sink;
pub mod source;
pub mod table;
pub mod value;

pub use append::{appended_schema, check_log_columns, check_set_columns, with_fields};
pub use change_log::{
    BEFORE_IMAGE_COLUMN, LogTxn, TRUNCATE_OP, TableChangeLog, TableChanges, UNCHANGED_COLUMN,
    log_schema, unchanged_field, unchanged_names,
};
pub use change_set::{ChangeSetError, PositionRange, SplitInfo, TableChangeSet};
pub use classify::{DeltaClass, SchemaChange, SchemaDelta, classify};
pub use columnar::{
    LIST_ELEMENT, LOGICAL_TAG, UNCHANGED_MASK_PREFIX, added_column_field, arrow_type, column_field,
    delete_schema, lineage_fields, logical_tag, unchanged_mask_field, upsert_schema,
};
pub use convert::conversion;
pub use decimal::{Decimal, DecimalError, MAX_DECIMAL_PRECISION};
pub use event::{CdcEvent, EventShapeError, Op, SeqParseError, SourceSeq, TransactionBoundary};
pub use halts::{
    BINLOG_PAYLOAD_INVALID, BINLOG_SOURCE_CHANGED, HALT_CODES, HaltCode, HaltScope,
    KAFKA_OFFSET_OUT_OF_RANGE, KAFKA_SOURCE_CHANGED, WAL_SOURCE_CHANGED,
};
pub use logical::{LogicalType, LogicalTypeError, MAX_LIST_DEPTH};
pub use panics::tells_a_panic;
pub use position::{PositionError, SourcePosition};
pub use schema::{ColumnSchema, HaltReason, TableSchema, canonical_logical, hop2_compatible};
pub use sink::{
    CommitCost, CommitMarker, CommitOutcome, EvolveOutcome, KAFKA_MARKERS_SUFFIX, KafkaOffsets,
    KafkaSinkDetail, KafkaTableFacts, ObjectSinkDetail, ObjectTableFacts, PartitionField,
    PartitionTransform, SchemaOp, Sink, SinkCapabilities, SinkDetail, SinkError, SinkIncident,
    SinkKind, SinkTableState, SnapshotStep, TableFacts, TableSinkFacts, TableSpec, TransformKind,
    TxnPin, WriteMode, kafka_transactional_id,
};
pub use source::{
    ChangeStream, Checkpoint, Chunk, ChunkVisibility, HaltedTables, InFlightTxn, KafkaDetail,
    KafkaPartitionDetail, KafkaTopicDetail, KeysetCursor, MySqlDetail, PgDetail, Preflight,
    Prepared, PublicationDetail, Replay, ReplayChunk, RescanReport, ResolvedTables, RetainedLog,
    SchemaHint, ServerIdentity, SlotDetail, SnapshotRead, SnapshotReason, SourceCapabilities,
    SourceConnector, SourceDetail, SourceEngine, SourceError, SourceOrigin, StartPlan, StreamItem,
    XidSnapshot, identifier_values,
};
pub use table::{
    INTERNAL_COLUMN_PREFIX, LINEAGE_COLUMNS, TableRef, differ_by_case_alone,
    first_reserved_collision, is_reserved_column,
};
pub use value::{
    ColumnValue, ColumnValueType, Row, civil_from_days, date_text, days_from_civil, row_bytes,
    time_text, timestamp_text,
};
