//! Source positions per engine dialect (`Delivery_Guarantee_and_Position_Guard.md` §2).

pub mod lsn;

pub use lsn::{Lsn, LsnParseError};

pub mod gtid;

pub use gtid::{GtidParseError, GtidSet, GtidSource};

pub mod mariadb;

pub use mariadb::{MariaGtid, MariaGtidParseError, MariaGtidState};

pub mod binlog;

pub use binlog::{BinlogFilePos, BinlogPosError, parse_binlog_index};

pub mod kafka;

pub use kafka::{
    KafkaOffsets, KafkaOffsetsParseError, PartitionOffset, TOPIC_NAME_MAX, topic_name_error,
};

use std::cmp::Ordering;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;

/// A source position in one of the five engine dialects (roadmap §3.2). `committed_position`
/// markers and state files store it as a self-describing tagged string (D-IMPL-4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourcePosition {
    Pg(Lsn),
    MySqlGtid(GtidSet),
    MariaDbGtid(MariaGtidState),
    BinlogFile(BinlogFilePos),
    /// Kafka: each partition's next offset (DA-SRC-43).
    Kafka(KafkaOffsets),
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PositionError {
    #[error("cannot combine a {left} position with a {right} position")]
    DialectMismatch {
        left: &'static str,
        right: &'static str,
    },
    #[error("binlog positions from different log series: {left} vs {right}")]
    DifferentBinlogSeries { left: String, right: String },
    #[error("invalid position {input:?}: {reason}")]
    Parse { input: String, reason: String },
}

impl SourcePosition {
    pub fn dialect(&self) -> &'static str {
        match self {
            Self::Pg(_) => "pg",
            Self::MySqlGtid(_) => "mysql-gtid",
            Self::MariaDbGtid(_) => "mariadb-gtid",
            Self::BinlogFile(_) => "binlog",
            Self::Kafka(_) => "kafka",
        }
    }

    fn mismatch(&self, other: &Self) -> PositionError {
        PositionError::DialectMismatch {
            left: self.dialect(),
            right: other.dialect(),
        }
    }

    fn binlog_order(a: &BinlogFilePos, b: &BinlogFilePos) -> Result<Ordering, PositionError> {
        a.compare(b)
            .ok_or_else(|| PositionError::DifferentBinlogSeries {
                left: a.to_string(),
                right: b.to_string(),
            })
    }

    /// True when `other` is already included in `self` (PG/binlog: `>=`; GTID: subset;
    /// MariaDB: every domain at an equal or later sequence; Kafka: every partition at an equal or
    /// later offset).
    pub fn covers(&self, other: &Self) -> Result<bool, PositionError> {
        match (self, other) {
            (Self::Pg(a), Self::Pg(b)) => Ok(a >= b),
            (Self::MySqlGtid(a), Self::MySqlGtid(b)) => Ok(a.covers(b)),
            (Self::MariaDbGtid(a), Self::MariaDbGtid(b)) => Ok(a.covers(b)),
            (Self::BinlogFile(a), Self::BinlogFile(b)) => {
                Ok(Self::binlog_order(a, b)? != Ordering::Less)
            }
            (Self::Kafka(a), Self::Kafka(b)) => Ok(a.covers(b)),
            _ => Err(self.mismatch(other)),
        }
    }

    /// True when the stored position `self` has landed the transaction whose identity is `txn`
    /// (Data-Flow, S-M19a.3, S-M18e.2): PostgreSQL strictly past the commit LSN (a delivered
    /// transaction's end can equal the next one's commit LSN, probe K11, DA-SINK-21);
    /// file/position mode strictly past `txn`, the transaction's start, as a stored position never
    /// falls inside a transaction; GTIDs when the set holds the GTID; Kafka when the position
    /// covers the message's partition past it (a transaction is one message, its identity the
    /// offset after it).
    pub fn landed(&self, txn: &Self) -> Result<bool, PositionError> {
        match (self, txn) {
            (Self::Pg(a), Self::Pg(b)) => Ok(a > b),
            (Self::BinlogFile(a), Self::BinlogFile(b)) => {
                Ok(Self::binlog_order(a, b)? == Ordering::Greater)
            }
            (Self::MySqlGtid(_), Self::MySqlGtid(_))
            | (Self::MariaDbGtid(_), Self::MariaDbGtid(_))
            | (Self::Kafka(_), Self::Kafka(_)) => self.covers(txn),
            _ => Err(self.mismatch(txn)),
        }
    }

    pub fn union(&self, other: &Self) -> Result<Self, PositionError> {
        match (self, other) {
            (Self::Pg(a), Self::Pg(b)) => Ok(Self::Pg(*a.max(b))),
            (Self::MySqlGtid(a), Self::MySqlGtid(b)) => Ok(Self::MySqlGtid(a.union(b))),
            (Self::MariaDbGtid(a), Self::MariaDbGtid(b)) => Ok(Self::MariaDbGtid(a.union(b))),
            (Self::BinlogFile(a), Self::BinlogFile(b)) => {
                let later = if Self::binlog_order(a, b)? == Ordering::Less {
                    b
                } else {
                    a
                };
                Ok(Self::BinlogFile(later.clone()))
            }
            (Self::Kafka(a), Self::Kafka(b)) => Ok(Self::Kafka(a.union(b))),
            _ => Err(self.mismatch(other)),
        }
    }

    pub fn intersect(&self, other: &Self) -> Result<Self, PositionError> {
        match (self, other) {
            (Self::Pg(a), Self::Pg(b)) => Ok(Self::Pg(*a.min(b))),
            (Self::MySqlGtid(a), Self::MySqlGtid(b)) => Ok(Self::MySqlGtid(a.intersect(b))),
            (Self::MariaDbGtid(a), Self::MariaDbGtid(b)) => Ok(Self::MariaDbGtid(a.intersect(b))),
            (Self::BinlogFile(a), Self::BinlogFile(b)) => {
                let earlier = if Self::binlog_order(a, b)? == Ordering::Greater {
                    b
                } else {
                    a
                };
                Ok(Self::BinlogFile(earlier.clone()))
            }
            (Self::Kafka(a), Self::Kafka(b)) => Ok(Self::Kafka(a.intersect(b))),
            _ => Err(self.mismatch(other)),
        }
    }

    /// The position in its dialect's own text form, without the tag: `0/16B3748`, a canonical
    /// GTID set, `0-1-42`, `mysql-bin.000003:154`, `orders/0=42@1798274027656`. The `_lsn` lineage
    /// column holds this.
    pub fn untagged(&self) -> String {
        match self {
            Self::Pg(v) => v.to_string(),
            Self::MySqlGtid(v) => v.to_string(),
            Self::MariaDbGtid(v) => v.to_string(),
            Self::BinlogFile(v) => v.to_string(),
            Self::Kafka(v) => v.to_string(),
        }
    }

    /// The tagged text form (`pg:0/16B3748`), as [`Display`](fmt::Display) writes it.
    pub fn to_tagged(&self) -> String {
        self.to_string()
    }

    pub fn parse_tagged(s: &str) -> Result<Self, PositionError> {
        let err = |reason: String| PositionError::Parse {
            input: s.to_string(),
            reason,
        };
        let (tag, rest) = s
            .split_once(':')
            .ok_or_else(|| err("missing dialect tag".into()))?;
        match tag {
            "pg" => rest.parse().map(Self::Pg).map_err(|e| err(e.to_string())),
            "mysql-gtid" => rest
                .parse()
                .map(Self::MySqlGtid)
                .map_err(|e| err(e.to_string())),
            "mariadb-gtid" => rest
                .parse()
                .map(Self::MariaDbGtid)
                .map_err(|e| err(e.to_string())),
            "binlog" => rest
                .parse()
                .map(Self::BinlogFile)
                .map_err(|e| err(e.to_string())),
            "kafka" => rest
                .parse()
                .map(Self::Kafka)
                .map_err(|e: KafkaOffsetsParseError| err(e.reason)),
            other => Err(err(format!("unknown dialect {other:?}"))),
        }
    }
}

impl fmt::Display for SourcePosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pg(v) => write!(f, "pg:{v}"),
            Self::MySqlGtid(v) => write!(f, "mysql-gtid:{v}"),
            Self::MariaDbGtid(v) => write!(f, "mariadb-gtid:{v}"),
            Self::BinlogFile(v) => write!(f, "binlog:{v}"),
            Self::Kafka(v) => write!(f, "kafka:{v}"),
        }
    }
}

impl FromStr for SourcePosition {
    type Err = PositionError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse_tagged(s)
    }
}

impl Serialize for SourcePosition {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for SourcePosition {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "3e11fa47-71ca-11e1-9e33-c80aa9429562";

    fn pos(s: &str) -> SourcePosition {
        s.parse().unwrap()
    }

    #[test]
    fn display_serde_and_to_tagged_write_the_same_tagged_text() {
        for tagged in [
            "pg:16/B374D848",
            &format!("mysql-gtid:{A}:1-5"),
            "mariadb-gtid:0-1-42",
            "binlog:mysql-bin.000003:154",
            "kafka:shop.public.orders/0=42@1798274027656,shop.public.orders/1=7",
        ] {
            let p = pos(tagged);
            assert_eq!(p.to_string(), tagged);
            assert_eq!(p.to_tagged(), tagged);
            assert_eq!(serde_json::to_string(&p).unwrap(), format!("{tagged:?}"));
        }
    }

    #[test]
    fn untagged_is_the_dialect_text_without_the_tag() {
        for (tagged, untagged) in [
            ("pg:16/B374D848", "16/B374D848"),
            (&format!("mysql-gtid:{A}:1-5"), &format!("{A}:1-5")),
            ("mariadb-gtid:0-1-42", "0-1-42"),
            ("binlog:mysql-bin.000003:154", "mysql-bin.000003:154"),
            ("kafka:t/0=42@17,t/1=7", "t/0=42@17,t/1=7"),
        ] {
            assert_eq!(pos(tagged).untagged(), untagged);
        }
    }

    #[test]
    fn tagged_strings_round_trip_for_every_dialect() {
        for s in [
            "pg:16/B374D848".to_string(),
            format!("mysql-gtid:{A}:1-5"),
            "mysql-gtid:".to_string(),
            "mariadb-gtid:0-1-100,1-2-50".to_string(),
            "binlog:mysql-bin.000123:4567".to_string(),
        ] {
            assert_eq!(pos(&s).to_tagged(), s);
        }
    }

    #[test]
    fn rejects_unknown_or_malformed_tags() {
        for s in [
            "",
            "pg",
            "pg:zz",
            "oracle:1",
            "binlog:nofile",
            "mysql-gtid:bad",
        ] {
            assert!(
                matches!(
                    s.parse::<SourcePosition>(),
                    Err(PositionError::Parse { .. })
                ),
                "{s:?}"
            );
        }
    }

    #[test]
    fn covers_dispatches_per_dialect() {
        assert!(pos("pg:0/20").covers(&pos("pg:0/10")).unwrap());
        assert!(!pos("pg:0/10").covers(&pos("pg:0/20")).unwrap());
        assert!(
            pos(&format!("mysql-gtid:{A}:1-9"))
                .covers(&pos(&format!("mysql-gtid:{A}:3")))
                .unwrap()
        );
        assert!(
            pos("mariadb-gtid:0-1-9")
                .covers(&pos("mariadb-gtid:0-1-3"))
                .unwrap()
        );
        assert!(
            pos("binlog:b.000002:4")
                .covers(&pos("binlog:b.000001:900"))
                .unwrap()
        );
    }

    #[test]
    fn landed_is_strictly_past_for_pg_and_a_binlog_file_and_membership_for_gtids() {
        // PostgreSQL: the identity is the commit LSN (Begin final_lsn). The previous
        // transaction's end_lsn equals it when the commit records are adjacent (probe K11): not
        // landed.
        assert!(!pos("pg:0/30").landed(&pos("pg:0/30")).unwrap());
        assert!(pos("pg:0/31").landed(&pos("pg:0/30")).unwrap());
        assert!(!pos("pg:0/20").landed(&pos("pg:0/30")).unwrap());
        // MySQL GTIDs: set membership, whatever else the set holds.
        let mysql = |s: &str| pos(&format!("mysql-gtid:{A}:{s}"));
        assert!(mysql("1-9").landed(&mysql("5")).unwrap());
        assert!(!mysql("1-4:6-9").landed(&mysql("5")).unwrap());
        // MariaDB GTIDs: the domain's sequence reached.
        assert!(
            pos("mariadb-gtid:0-1-9")
                .landed(&pos("mariadb-gtid:0-1-9"))
                .unwrap()
        );
        assert!(
            !pos("mariadb-gtid:0-1-8,1-1-50")
                .landed(&pos("mariadb-gtid:0-1-9"))
                .unwrap()
        );
        // File/position mode: the identity is the transaction's start, landed strictly past it.
        assert!(
            pos("binlog:b.000001:500")
                .landed(&pos("binlog:b.000001:400"))
                .unwrap()
        );
        assert!(
            !pos("binlog:b.000001:400")
                .landed(&pos("binlog:b.000001:400"))
                .unwrap()
        );
        assert!(
            !pos("binlog:b.000001:300")
                .landed(&pos("binlog:b.000001:400"))
                .unwrap()
        );
        assert!(
            pos("binlog:b.000002:4")
                .landed(&pos("binlog:b.000001:900"))
                .unwrap()
        );
    }

    #[test]
    fn landed_refuses_another_dialect_as_covers_does() {
        let (stored, txn) = (pos("pg:0/10"), pos("mariadb-gtid:0-1-1"));
        assert_eq!(
            stored.landed(&txn).unwrap_err(),
            stored.covers(&txn).unwrap_err()
        );
        assert!(matches!(
            pos("binlog:a.000001:4").landed(&pos("binlog:b.000001:4")),
            Err(PositionError::DifferentBinlogSeries { .. })
        ));
        assert!(matches!(
            pos(&format!("mysql-gtid:{A}:1")).landed(&pos("mariadb-gtid:0-1-1")),
            Err(PositionError::DialectMismatch { .. })
        ));
    }

    #[test]
    fn union_and_intersect_for_scalar_dialects() {
        assert_eq!(
            pos("pg:0/10").union(&pos("pg:0/20")).unwrap(),
            pos("pg:0/20")
        );
        assert_eq!(
            pos("pg:0/10").intersect(&pos("pg:0/20")).unwrap(),
            pos("pg:0/10")
        );
        assert_eq!(
            pos("binlog:b.000001:9")
                .union(&pos("binlog:b.000002:4"))
                .unwrap(),
            pos("binlog:b.000002:4")
        );
        assert_eq!(
            pos("binlog:b.000001:9")
                .intersect(&pos("binlog:b.000002:4"))
                .unwrap(),
            pos("binlog:b.000001:9")
        );
    }

    #[test]
    fn mixing_dialects_is_an_error() {
        let err = pos("pg:0/10")
            .covers(&pos("mariadb-gtid:0-1-1"))
            .unwrap_err();
        assert_eq!(
            err,
            PositionError::DialectMismatch {
                left: "pg",
                right: "mariadb-gtid"
            }
        );
    }

    #[test]
    fn different_binlog_series_is_an_error() {
        assert!(matches!(
            pos("binlog:a.000001:4").covers(&pos("binlog:b.000001:4")),
            Err(PositionError::DifferentBinlogSeries { .. })
        ));
    }

    #[test]
    fn serializes_as_a_tagged_json_string() {
        let p = pos("pg:0/16B3748");
        let json = serde_json::to_string(&p).unwrap();
        assert_eq!(json, "\"pg:0/16B3748\"");
        assert_eq!(serde_json::from_str::<SourcePosition>(&json).unwrap(), p);
        assert!(serde_json::from_str::<SourcePosition>("\"nope:1\"").is_err());
    }

    #[test]
    fn a_kafka_position_combines_only_with_a_kafka_position() {
        let k = pos("kafka:t/0=5,t/1=3");
        assert_eq!(k.dialect(), "kafka");
        assert!(k.covers(&pos("kafka:t/0=5")).unwrap());
        assert!(!k.covers(&pos("kafka:t/2=1")).unwrap());
        assert!(k.landed(&pos("kafka:t/1=3")).unwrap());
        assert!(!k.landed(&pos("kafka:t/1=4")).unwrap());
        assert_eq!(
            k.union(&pos("kafka:t/1=9")).unwrap(),
            pos("kafka:t/0=5,t/1=9")
        );
        assert_eq!(
            k.intersect(&pos("kafka:t/1=1")).unwrap(),
            pos("kafka:t/1=1")
        );
        assert!(k.covers(&pos("pg:0/1")).is_err());
        assert!("kafka:t/x=1".parse::<SourcePosition>().is_err());
    }
}
