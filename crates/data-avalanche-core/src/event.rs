use std::cmp::Ordering;
use std::fmt;

use thiserror::Error;

use crate::position::{BinlogPosError, Lsn, parse_binlog_index};
use crate::{ColumnValue, Row, SourcePosition, TableRef};

/// Per-change source order — the keep-last key of the collapse (`_seq`, `Ghost_Row…` §4).
/// Comparable only within one dialect (one pipeline has one source).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SourceSeq {
    /// The change's own WAL LSN.
    Pg(Lsn),
    /// Binlog file index (from the `.NNNNNN` suffix), the event's `end_log_pos` (D-IMPL-5), and
    /// the change's index among the changes that share that offset, from 0: a rows event's rows,
    /// a compressed transaction payload's events (DA-FLOW-9).
    Binlog {
        file_index: u64,
        end_log_pos: u64,
        index: u32,
    },
    /// Kafka: the message's partition and offset. Offsets order only within one partition: two
    /// partitions' messages don't compare (KS-P1).
    Kafka { partition: u32, offset: u64 },
}

impl SourceSeq {
    /// The first change at `end_log_pos` (index 0).
    pub fn binlog(file: &str, end_log_pos: u64) -> Result<Self, BinlogPosError> {
        let (_, file_index) = parse_binlog_index(file)?;
        Ok(Self::Binlog {
            file_index,
            end_log_pos,
            index: 0,
        })
    }

    /// The `_seq` lineage text back ([`Self::lineage_text`]'s inverse).
    pub fn parse_lineage(text: &str) -> Result<Self, SeqParseError> {
        let err = || SeqParseError(text.to_owned());
        let parts: Vec<&str> = text.split([':', '/']).collect();
        let num = |s: &str, radix: u32| u64::from_str_radix(s, radix).map_err(|_| err());
        match parts.as_slice() {
            [hi, lo] if text.contains('/') && hi.len() == 8 && lo.len() == 8 => {
                Ok(Self::Pg(Lsn((num(hi, 16)? << 32) | num(lo, 16)?)))
            }
            [p, o] if !text.contains('/') && p.len() == 10 && o.len() == 20 => Ok(Self::Kafka {
                partition: u32::try_from(num(p, 10)?).map_err(|_| err())?,
                offset: num(o, 10)?,
            }),
            [f, p, i] if !text.contains('/') && f.len() == 10 && p.len() == 20 && i.len() == 10 => {
                Ok(Self::Binlog {
                    file_index: num(f, 10)?,
                    end_log_pos: num(p, 10)?,
                    index: u32::try_from(num(i, 10)?).map_err(|_| err())?,
                })
            }
            _ => Err(err()),
        }
    }
}

/// A `_seq` text that isn't one [`SourceSeq::lineage_text`] writes.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{0:?} isn't a _seq")]
pub struct SeqParseError(pub String);

impl PartialOrd for SourceSeq {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Pg(a), Self::Pg(b)) => Some(a.cmp(b)),
            (
                Self::Binlog {
                    file_index: fa,
                    end_log_pos: pa,
                    index: ia,
                },
                Self::Binlog {
                    file_index: fb,
                    end_log_pos: pb,
                    index: ib,
                },
            ) => Some((fa, pa, ia).cmp(&(fb, pb, ib))),
            (
                Self::Kafka {
                    partition: pa,
                    offset: oa,
                },
                Self::Kafka {
                    partition: pb,
                    offset: ob,
                },
            ) if pa == pb => Some(oa.cmp(ob)),
            _ => None,
        }
    }
}

impl SourceSeq {
    /// A total order, for sorting: [`PartialOrd`]'s where that is defined; otherwise by dialect,
    /// then a Kafka seq by partition. Keep-last never uses it: it decides nothing between two
    /// partitions.
    pub fn total_cmp(&self, other: &Self) -> Ordering {
        let key = |s: &Self| match *s {
            Self::Pg(lsn) => (0u8, lsn.0, 0, 0),
            Self::Binlog {
                file_index,
                end_log_pos,
                index,
            } => (1, file_index, end_log_pos, u64::from(index)),
            Self::Kafka { partition, offset } => (2, u64::from(partition), offset, 0),
        };
        key(self).cmp(&key(other))
    }

    /// The `_seq` lineage text (Q-M3-2): fixed width, so text order is source order.
    /// PG `{:08X}/{:08X}` (`00000000/0000000A`), binlog `{:010}:{:020}:{:010}` (file index,
    /// offset, index, DA-FLOW-9), Kafka `{:010}:{:020}` (partition, offset: text order is offset
    /// order within a partition). [`Display`] keeps the canonical form (`0/A`, `000003:154`,
    /// `000003:154#2` past the first change at the offset, `3@42`).
    ///
    /// [`Display`]: fmt::Display
    pub fn lineage_text(&self) -> String {
        match self {
            Self::Pg(lsn) => format!("{:08X}/{:08X}", lsn.0 >> 32, lsn.0 & 0xFFFF_FFFF),
            Self::Binlog {
                file_index,
                end_log_pos,
                index,
            } => format!("{file_index:010}:{end_log_pos:020}:{index:010}"),
            Self::Kafka { partition, offset } => format!("{partition:010}:{offset:020}"),
        }
    }
}

impl fmt::Display for SourceSeq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pg(lsn) => write!(f, "{lsn}"),
            Self::Binlog {
                file_index,
                end_log_pos,
                index: 0,
            } => write!(f, "{file_index:06}:{end_log_pos}"),
            Self::Binlog {
                file_index,
                end_log_pos,
                index,
            } => write!(f, "{file_index:06}:{end_log_pos}#{index}"),
            Self::Kafka { partition, offset } => write!(f, "{partition}@{offset}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Op {
    Insert,
    Update,
    Delete,
    Snapshot,
}

impl Op {
    /// The `_op` lineage value. `D` never reaches a mirror table (deletes remove rows); a
    /// `changelog` pipeline appends it, with the deleted row's before-image (D-M19a.2).
    pub fn lineage_code(self) -> char {
        match self {
            Self::Insert => 'I',
            Self::Update => 'U',
            Self::Delete => 'D',
            Self::Snapshot => 'r',
        }
    }
}

/// One row change, identical for both sources (`Data-Flow.md` §CdcEvent Structure).
#[derive(Debug, Clone, PartialEq)]
pub struct CdcEvent {
    pub op: Op,
    pub table: TableRef,
    pub before: Option<Row>,
    pub after: Option<Row>,
    /// Commit position of the enclosing transaction.
    pub source_pos: SourcePosition,
    pub change_seq: SourceSeq,
    pub xid: u64,
    /// Server commit time, microseconds since the Unix epoch (UTC).
    pub commit_ts_micros: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum EventShapeError {
    #[error("{op:?} event for {table} is missing its after-image")]
    MissingAfter { op: Op, table: TableRef },
    #[error("{op:?} event for {table} is missing its before-image")]
    MissingBefore { op: Op, table: TableRef },
    #[error("{op:?} event for {table} must not carry a before-image")]
    UnexpectedBefore { op: Op, table: TableRef },
    #[error("{op:?} event for {table} must not carry an after-image")]
    UnexpectedAfter { op: Op, table: TableRef },
    /// Unchanged TOAST is a whole column's value, never an array element.
    #[error("event for {table} has an unchanged value inside the array in column {column:?}")]
    UnchangedInArray { table: TableRef, column: String },
}

impl CdcEvent {
    /// Checks the image shape per op: Insert/Snapshot = after only; Update = after (+ optional before);
    /// Delete = before only. No array element of either image is [`ColumnValue::Unchanged`].
    pub fn validate(&self) -> Result<(), EventShapeError> {
        fn unchanged_inside(v: &ColumnValue) -> bool {
            match v {
                ColumnValue::Array { values, .. } => values
                    .iter()
                    .any(|e| matches!(e, ColumnValue::Unchanged) || unchanged_inside(e)),
                _ => false,
            }
        }
        let op = self.op;
        match (self.op, self.before.is_some(), self.after.is_some()) {
            (Op::Insert | Op::Snapshot, true, _) => Err(EventShapeError::UnexpectedBefore {
                op,
                table: self.table.clone(),
            }),
            (Op::Insert | Op::Snapshot | Op::Update, _, false) => {
                Err(EventShapeError::MissingAfter {
                    op,
                    table: self.table.clone(),
                })
            }
            (Op::Delete, false, _) => Err(EventShapeError::MissingBefore {
                op,
                table: self.table.clone(),
            }),
            (Op::Delete, true, true) => Err(EventShapeError::UnexpectedAfter {
                op,
                table: self.table.clone(),
            }),
            _ => Ok(()),
        }?;
        for row in self.before.iter().chain(&self.after) {
            if let Some((column, _)) = row.0.iter().find(|(_, v)| unchanged_inside(v)) {
                return Err(EventShapeError::UnchangedInArray {
                    table: self.table.clone(),
                    column: column.clone(),
                });
            }
        }
        Ok(())
    }
}

/// The end of a source transaction; only complete transactions are flushed.
#[derive(Debug, Clone, PartialEq)]
pub struct TransactionBoundary {
    pub xid: u64,
    pub commit_pos: SourcePosition,
    pub commit_ts_micros: i64,
    /// The commit's place in the `_seq` order where the position doesn't say it (DA-FLOW-10):
    /// MySQL and MariaDB the end of the commit event, index 0 or past a change at the same
    /// offset, so past every change of the transaction and before every change of the next.
    /// `None` from PostgreSQL, whose commit position says it.
    pub commit_seq: Option<SourceSeq>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::position::Lsn;
    use crate::{ColumnValue, ColumnValueType, Row, SourcePosition, TableRef};
    use std::cmp::Ordering;

    fn row() -> Option<Row> {
        Some(Row(vec![("id".into(), ColumnValue::Int64(1))]))
    }

    fn event(op: Op, before: Option<Row>, after: Option<Row>) -> CdcEvent {
        CdcEvent {
            op,
            table: TableRef::new("public", "t"),
            before,
            after,
            source_pos: SourcePosition::Pg(Lsn(100)),
            change_seq: SourceSeq::Pg(Lsn(90)),
            xid: 7,
            commit_ts_micros: 0,
        }
    }

    #[test]
    fn a_kafka_seq_orders_within_its_partition_only() {
        let k = |partition, offset| SourceSeq::Kafka { partition, offset };
        assert!(k(0, 1) < k(0, 2));
        assert_eq!(k(0, 1).partial_cmp(&k(1, 9)), None);
        assert_eq!(k(0, 1).partial_cmp(&SourceSeq::Pg(Lsn(1))), None);
        assert_eq!(k(3, 42).lineage_text(), "0000000003:00000000000000000042");
        assert_eq!(
            SourceSeq::parse_lineage(&k(3, 42).lineage_text()),
            Ok(k(3, 42))
        );
        assert_eq!(k(3, 42).to_string(), "3@42");
        assert!(k(0, 9).lineage_text() < k(0, 10).lineage_text());
    }

    /// `total_cmp` agrees with `partial_cmp` where that is defined, and orders the rest.
    #[test]
    fn total_cmp_extends_the_partial_order() {
        let k = |partition, offset| SourceSeq::Kafka { partition, offset };
        let b = SourceSeq::binlog("mysql-bin.000009", 900).unwrap();
        let seqs = [
            k(0, 9),
            k(1, 0),
            k(0, 10),
            SourceSeq::Pg(Lsn(3)),
            b,
            k(1, 7),
        ];
        for x in &seqs {
            for y in &seqs {
                if let Some(o) = x.partial_cmp(y) {
                    assert_eq!(x.total_cmp(y), o, "{x} {y}");
                }
            }
        }
        assert_eq!(k(0, 10).total_cmp(&k(1, 0)), Ordering::Less);
        assert_eq!(k(1, 0).total_cmp(&k(0, 10)), Ordering::Greater);
    }

    #[test]
    fn seq_orders_within_a_dialect_only() {
        assert!(SourceSeq::Pg(Lsn(1)) < SourceSeq::Pg(Lsn(2)));
        let a = SourceSeq::binlog("mysql-bin.000009", 900).unwrap();
        let b = SourceSeq::binlog("mysql-bin.000010", 4).unwrap();
        assert!(a < b);
        assert_eq!(SourceSeq::Pg(Lsn(1)).partial_cmp(&a), None::<Ordering>);
    }

    #[test]
    fn lineage_text_parses_back() {
        let seqs = [
            SourceSeq::Pg(Lsn(0x1_0000_00AB)),
            SourceSeq::Binlog {
                file_index: 12,
                end_log_pos: 4567,
                index: 3,
            },
            SourceSeq::Kafka {
                partition: 2,
                offset: 99,
            },
        ];
        for s in seqs {
            assert_eq!(SourceSeq::parse_lineage(&s.lineage_text()), Ok(s));
        }
        for bad in [
            "",
            "0/1",
            "0000000010:0000000000000000004",
            "x0000000/00000001",
        ] {
            assert!(SourceSeq::parse_lineage(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn seq_displays_in_its_canonical_form() {
        assert_eq!(SourceSeq::Pg(Lsn(0x16B_3748)).to_string(), "0/16B3748");
        assert_eq!(
            SourceSeq::binlog("mysql-bin.000123", 4567)
                .unwrap()
                .to_string(),
            "000123:4567"
        );
    }

    #[test]
    fn lineage_text_sorts_like_the_source_order() {
        let pg = [Lsn(9), Lsn(0x10), Lsn(0xFFFF_FFFF), Lsn(1 << 32)].map(SourceSeq::Pg);
        assert_eq!(pg[0].lineage_text(), "00000000/00000009");
        assert_eq!(pg[3].lineage_text(), "00000001/00000000");
        let at = |f: &str, p: u64, index: u32| match SourceSeq::binlog(f, p).unwrap() {
            SourceSeq::Binlog {
                file_index,
                end_log_pos,
                ..
            } => SourceSeq::Binlog {
                file_index,
                end_log_pos,
                index,
            },
            pg => pg,
        };
        let binlog = [
            at("mysql-bin.000009", 900, 0),
            at("mysql-bin.000010", 4, 0),
            at("mysql-bin.000010", 4, 1),
            at("mysql-bin.000010", 4, 10),
            at("mysql-bin.000010", 40, 0),
            at("mysql-bin.1000000", 4, 0),
        ];
        assert_eq!(
            binlog[1].lineage_text(),
            "0000000010:00000000000000000004:0000000000"
        );
        assert_eq!(binlog[3].to_string(), "000010:4#10");
        for seqs in [&pg[..], &binlog[..]] {
            for pair in seqs.windows(2) {
                assert!(pair[0] < pair[1]);
                assert!(pair[0].lineage_text() < pair[1].lineage_text(), "{pair:?}");
            }
        }
    }

    #[test]
    fn lineage_codes_match_the_spec() {
        assert_eq!(
            [Op::Insert, Op::Update, Op::Delete, Op::Snapshot].map(Op::lineage_code),
            ['I', 'U', 'D', 'r']
        );
    }

    #[test]
    fn well_formed_events_validate() {
        assert!(event(Op::Insert, None, row()).validate().is_ok());
        assert!(
            event(Op::Update, None, row()).validate().is_ok(),
            "PG DEFAULT identity may omit the old image"
        );
        assert!(event(Op::Update, row(), row()).validate().is_ok());
        assert!(event(Op::Delete, row(), None).validate().is_ok());
        assert!(event(Op::Snapshot, None, row()).validate().is_ok());
    }

    #[test]
    fn malformed_events_are_rejected() {
        assert!(matches!(
            event(Op::Insert, None, None).validate(),
            Err(EventShapeError::MissingAfter { .. })
        ));
        assert!(matches!(
            event(Op::Insert, row(), row()).validate(),
            Err(EventShapeError::UnexpectedBefore { .. })
        ));
        assert!(matches!(
            event(Op::Update, row(), None).validate(),
            Err(EventShapeError::MissingAfter { .. })
        ));
        assert!(matches!(
            event(Op::Delete, None, None).validate(),
            Err(EventShapeError::MissingBefore { .. })
        ));
        assert!(matches!(
            event(Op::Delete, row(), row()).validate(),
            Err(EventShapeError::UnexpectedAfter { .. })
        ));
        assert!(matches!(
            event(Op::Snapshot, row(), row()).validate(),
            Err(EventShapeError::UnexpectedBefore { .. })
        ));
    }

    #[test]
    fn unchanged_inside_an_array_is_rejected() {
        let array = |values| ColumnValue::Array {
            element_type: ColumnValueType::Array(Box::new(ColumnValueType::Int32)),
            values,
        };
        let inner = |v| ColumnValue::Array {
            element_type: ColumnValueType::Int32,
            values: vec![ColumnValue::Int32(1), v],
        };
        let with = |tags| {
            Some(Row(vec![
                ("id".into(), ColumnValue::Int64(1)),
                ("tags".into(), tags),
            ]))
        };
        let nested = with(array(vec![inner(ColumnValue::Unchanged)]));
        assert_eq!(
            event(Op::Update, None, nested.clone()).validate(),
            Err(EventShapeError::UnchangedInArray {
                table: TableRef::new("public", "t"),
                column: "tags".into()
            })
        );
        assert!(matches!(
            event(Op::Delete, nested, None).validate(),
            Err(EventShapeError::UnchangedInArray { .. })
        ));
        let fine = with(array(vec![inner(ColumnValue::Null)]));
        assert!(event(Op::Update, None, fine).validate().is_ok());
        assert!(
            event(Op::Update, None, with(ColumnValue::Unchanged))
                .validate()
                .is_ok(),
            "a top-level unchanged TOAST value"
        );
    }
}
