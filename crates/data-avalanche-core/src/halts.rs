//! Every halt code (the halt-code reference, `cargo xtask docs`): a table's ([`HaltReason`]) and
//! a pipeline's, the code a permanent source error's message starts with
//! ([`SourceError::halt_code`](crate::SourceError::halt_code)).

/// A PostgreSQL pipeline's checkpoint was read on another server (system identifier or timeline).
pub const WAL_SOURCE_CHANGED: &str = "WAL_SOURCE_CHANGED";
/// A file-and-position MySQL or MariaDB pipeline's position was recorded on another server.
pub const BINLOG_SOURCE_CHANGED: &str = "BINLOG_SOURCE_CHANGED";
/// A binlog transaction the source can't read whole.
pub const BINLOG_PAYLOAD_INVALID: &str = "BINLOG_PAYLOAD_INVALID";
/// A Kafka source's brokers or topics are another cluster's, or a topic was re-created.
pub const KAFKA_SOURCE_CHANGED: &str = "KAFKA_SOURCE_CHANGED";
/// A Kafka source's offset is before its partition's first message.
pub const KAFKA_OFFSET_OUT_OF_RANGE: &str = "KAFKA_OFFSET_OUT_OF_RANGE";

/// What a code stops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HaltScope {
    /// The table halts; the pipeline's other tables go on.
    Table,
    /// The pipeline stops in `error`.
    Pipeline,
}

/// One halt code: what stops, when, and the site page (path and anchor, without the site's base
/// path) that says what to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HaltCode {
    pub code: &'static str,
    pub scope: HaltScope,
    pub when: &'static str,
    pub runbook: &'static str,
}

const TABLE: &str = "runbooks/halted-table/#2-fix-the-cause";

const fn table(code: &'static str, when: &'static str) -> HaltCode {
    HaltCode {
        code,
        scope: HaltScope::Table,
        when,
        runbook: TABLE,
    }
}

const fn pipeline(code: &'static str, when: &'static str, runbook: &'static str) -> HaltCode {
    HaltCode {
        code,
        scope: HaltScope::Pipeline,
        when,
        runbook,
    }
}

/// Every code: the tables' in [`HaltReason::code`](crate::HaltReason::code)'s order, then the
/// pipeline's.
pub const HALT_CODES: &[HaltCode] = &[
    table(
        "RESERVED_COLUMN_COLLISION",
        "a column is named like a lineage or internal column (`_op`, `_ts`, `_lsn`, `_seq`, `_source_db`, `_pipeline`, `__data_avalanche_…`)",
    ),
    table(
        "TABLE_DROPPED",
        "the table was dropped, or renamed away, at the source (on MySQL and MariaDB also a lost `SELECT` on it)",
    ),
    table(
        "UNSAFE_DDL",
        "a schema change the table can't follow: a type change, a key change, `ENUM` or `SET` members reordered, removed or renamed, a partition operation, an unparsable DDL",
    ),
    table(
        "NO_IDENTIFIER",
        "the table has no primary key and no `tables.primary_key` (for a Kafka source, no key schema in the topic's messages)",
    ),
    table(
        "IDENTIFIER_NOT_USABLE",
        "a key column that is nullable, floating-point, or not a plain column",
    ),
    table(
        "IDENTIFIER_NOT_IN_REPLICA_IDENTITY",
        "PostgreSQL: the key isn't in the table's `REPLICA IDENTITY`",
    ),
    table(
        "EVOLUTION_UNSUPPORTED",
        "a schema change the sink can't apply",
    ),
    table(
        "EVOLUTION_DISABLED",
        "a schema change while `schema_evolution.enabled` is `false`",
    ),
    table(
        "NUMERIC_OVERFLOW",
        "a value that doesn't fit its decimal type",
    ),
    table(
        "INVALID_DATE_VALUE",
        "MySQL: a zero or invalid date such as `2024-00-15`",
    ),
    table(
        "SCHEMA_MISMATCH",
        "a column whose type the stream and the table disagree on, or a type override that can't apply",
    ),
    table("NULL_IDENTIFIER", "a row arrived with a NULL key column"),
    table(
        "TABLE_NOT_REPLICABLE",
        "the source can't replicate the table: an `UNLOGGED` table, a Kafka message that doesn't decode, a snapshot read that fails for a reason of its own",
    ),
    table(
        "SINK_REJECTED",
        "the sink refused the table's changes for good: a retry would fail the same way",
    ),
    table(
        "SNAPSHOT_TIMEOUT",
        "the table's snapshot ran past `source.timeouts.snapshot`",
    ),
    table(
        "COPY_CANCELLED",
        "a snapshot job of the table was cancelled, and only a whole copy puts the table right: the job had brought it back from a halt, emptied it, or replayed part of its Kafka topic over a mirror",
    ),
    pipeline(
        WAL_SOURCE_CHANGED,
        "the checkpoint was read on another PostgreSQL server (another system identifier, or another timeline after a failover)",
        "runbooks/position-lost/#a-failover-wal_source_changed",
    ),
    pipeline(
        BINLOG_SOURCE_CHANGED,
        "a file-and-position MySQL or MariaDB checkpoint was recorded on another server",
        "runbooks/position-lost/#the-server-changed-binlog_source_changed",
    ),
    pipeline(
        BINLOG_PAYLOAD_INVALID,
        "a compressed binlog transaction that yields less than its size (the server wrote it short)",
        "runbooks/halted-table/#binlog_payload_invalid",
    ),
    pipeline(
        KAFKA_SOURCE_CHANGED,
        "the brokers are another cluster's, or a topic was deleted and created again, or its log truncated",
        "runbooks/position-lost/#a-kafka-topic-changed-or-its-messages-expired",
    ),
    pipeline(
        KAFKA_OFFSET_OUT_OF_RANGE,
        "an offset before its partition's first message: retention deleted messages the pipeline hadn't read",
        "runbooks/position-lost/#a-kafka-topic-changed-or-its-messages-expired",
    ),
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{HaltReason, SourceError};

    /// One value of each variant. `listed`'s `match` has no `_` arm, so a new variant doesn't
    /// compile until it is named here, and then the test below wants its catalogue entry.
    fn every_reason() -> Vec<HaltReason> {
        let s = String::new;
        let all = vec![
            HaltReason::ReservedColumnCollision { column: s() },
            HaltReason::TableDropped,
            HaltReason::UnsafeDdl { detail: s() },
            HaltReason::NoIdentifier,
            HaltReason::IdentifierNotUsable {
                column: s(),
                reason: s(),
            },
            HaltReason::IdentifierNotInReplicaIdentity { missing: vec![] },
            HaltReason::EvolutionUnsupported { detail: s() },
            HaltReason::EvolutionDisabled,
            HaltReason::NumericOverflow { column: s() },
            HaltReason::InvalidDateValue {
                column: s(),
                raw: s(),
            },
            HaltReason::SchemaMismatch {
                column: s(),
                detail: s(),
            },
            HaltReason::NullIdentifier { column: s() },
            HaltReason::NotReplicable { reason: s() },
            HaltReason::SinkRejected { detail: s() },
            HaltReason::SnapshotTimeout { limit_secs: 0 },
            HaltReason::CopyCancelled { job: s() },
        ];
        assert!(all.iter().all(listed));
        all
    }

    fn listed(r: &HaltReason) -> bool {
        match r {
            HaltReason::ReservedColumnCollision { .. }
            | HaltReason::TableDropped
            | HaltReason::UnsafeDdl { .. }
            | HaltReason::NoIdentifier
            | HaltReason::IdentifierNotUsable { .. }
            | HaltReason::IdentifierNotInReplicaIdentity { .. }
            | HaltReason::EvolutionUnsupported { .. }
            | HaltReason::EvolutionDisabled
            | HaltReason::NumericOverflow { .. }
            | HaltReason::InvalidDateValue { .. }
            | HaltReason::SchemaMismatch { .. }
            | HaltReason::NullIdentifier { .. }
            | HaltReason::NotReplicable { .. }
            | HaltReason::SinkRejected { .. }
            | HaltReason::SnapshotTimeout { .. }
            | HaltReason::CopyCancelled { .. } => true,
        }
    }

    #[test]
    fn every_halt_reason_is_catalogued() {
        let reasons = every_reason();
        for r in &reasons {
            let entry = HALT_CODES
                .iter()
                .find(|c| c.code == r.code())
                .unwrap_or_else(|| panic!("{} is not in HALT_CODES", r.code()));
            assert_eq!(entry.scope, HaltScope::Table, "{}", r.code());
        }
        let tables = HALT_CODES
            .iter()
            .filter(|c| c.scope == HaltScope::Table)
            .count();
        assert_eq!(tables, reasons.len(), "a table code no reason has");
        let order: Vec<_> = HALT_CODES.iter().take(tables).map(|c| c.code).collect();
        let reasons: Vec<_> = reasons.iter().map(HaltReason::code).collect();
        assert_eq!(
            order, reasons,
            "the table codes keep HaltReason::code's order"
        );
    }

    #[test]
    fn the_pipeline_codes_parse_back() {
        for c in [
            WAL_SOURCE_CHANGED,
            BINLOG_SOURCE_CHANGED,
            BINLOG_PAYLOAD_INVALID,
            KAFKA_SOURCE_CHANGED,
            KAFKA_OFFSET_OUT_OF_RANGE,
        ] {
            let e = SourceError::Permanent(format!("{c}: x"));
            assert_eq!(e.halt_code(), Some(c));
            let entry = HALT_CODES.iter().find(|h| h.code == c).expect(c);
            assert_eq!(entry.scope, HaltScope::Pipeline, "{c}");
        }
        let pipelines = HALT_CODES
            .iter()
            .filter(|c| c.scope == HaltScope::Pipeline)
            .count();
        assert_eq!(pipelines, 5);
    }

    #[test]
    fn codes_are_unique_and_link_a_runbook() {
        for (i, c) in HALT_CODES.iter().enumerate() {
            assert!(
                HALT_CODES[..i].iter().all(|o| o.code != c.code),
                "{} twice",
                c.code
            );
            assert!(
                c.runbook.starts_with("runbooks/") || c.runbook.starts_with("configuration/"),
                "{}: {}",
                c.code,
                c.runbook
            );
            assert!(c.runbook.contains('#'), "{}: no anchor", c.code);
            assert!(!c.when.is_empty(), "{}", c.code);
        }
    }
}
