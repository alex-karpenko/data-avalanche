//! Stream positions on the server (S-MY10): the dialect a pipeline's positions take, the server's
//! write position now, its identity, the binlogs it still holds, and whether a checkpoint can
//! still be served. The decisions are pure functions over what the server reported.

use data_avalanche_config::ReplicationType;
use data_avalanche_core::position::{BinlogFilePos, GtidSet, MariaGtidState};
use data_avalanche_core::{Checkpoint, ServerIdentity, SourceError, SourcePosition};
use mysql_async::prelude::Queryable;

use crate::connector::MySqlConnector;
use crate::server::Flavour;

/// The statement that reads the server's identity (as text: the query protocol sends every
/// value as text).
pub(crate) fn identity_query(flavour: Flavour) -> &'static str {
    match flavour {
        Flavour::Mysql => "SELECT @@server_uuid",
        Flavour::Mariadb => "SELECT @@server_id",
    }
}

/// The server's identity from its answer to [`identity_query`]. No row, a NULL or an empty value
/// is an error, not an empty identity: a checkpoint recorded with one could never be checked
/// against a server.
pub(crate) fn identity(
    flavour: Flavour,
    answer: Option<Option<String>>,
) -> Result<ServerIdentity, SourceError> {
    let var = match flavour {
        Flavour::Mysql => "server_uuid",
        Flavour::Mariadb => "server_id",
    };
    let value = answer.flatten().filter(|v| !v.is_empty()).ok_or_else(|| {
        SourceError::Permanent(format!(
            "the server reports no @@{var}: the stream position can't be recorded with the \
             server it came from"
        ))
    })?;
    Ok(match flavour {
        Flavour::Mysql => ServerIdentity::Mysql { server_uuid: value },
        Flavour::Mariadb => ServerIdentity::Mariadb {
            server_id: value.parse().map_err(|_| {
                SourceError::Permanent(format!(
                    "the server's @@server_id is {value:?}, not a number"
                ))
            })?,
        },
    })
}

/// The dialect of a pipeline's positions: a MySQL GTID set, a MariaDB GTID state, or a binlog
/// file/position (either server, `replication_type: binlog`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    MysqlGtid,
    MariadbGtid,
    File,
}

impl Mode {
    pub fn of(flavour: Flavour, replication: ReplicationType) -> Self {
        match (replication, flavour) {
            (ReplicationType::Binlog, _) => Self::File,
            (ReplicationType::Gtid, Flavour::Mysql) => Self::MysqlGtid,
            (ReplicationType::Gtid, Flavour::Mariadb) => Self::MariadbGtid,
        }
    }

    /// The tag of this mode's positions (`SourcePosition::dialect`).
    pub fn dialect(self) -> &'static str {
        match self {
            Self::MysqlGtid => "mysql-gtid",
            Self::MariadbGtid => "mariadb-gtid",
            Self::File => "binlog",
        }
    }
}

/// One row of `SHOW BINARY LOGS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinaryLog {
    pub name: String,
    pub size: u64,
}

/// The binlog bytes the server holds after `at`: the rest of its file and every later file. A
/// file not in the list (purged, or another series) counts nothing.
pub fn bytes_after(logs: &[BinaryLog], at: &BinlogFilePos) -> u64 {
    let Some(i) = logs.iter().position(|l| l.name == at.file()) else {
        return 0;
    };
    let rest = logs[i].size.saturating_sub(at.pos());
    rest + logs[i + 1..].iter().map(|l| l.size).sum::<u64>()
}

/// What the server reports about the binlogs it no longer has, in the checkpoint's dialect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Retention {
    /// `SHOW BINARY LOGS`: the files it still has.
    Files(Vec<BinaryLog>),
    /// MySQL `@@GLOBAL.gtid_purged`.
    MysqlPurged(GtidSet),
    /// MariaDB `BINLOG_GTID_POS(<oldest file>, 4)`: the state where the oldest binlog starts.
    MariadbOldest(MariaGtidState),
    /// MariaDB's InnoDB-based binlog: no `BINLOG_GTID_POS` (error 4247), so nothing is known
    /// before the dump, whose own refusal (error 1236) reports a purge.
    MariadbUnreported,
}

/// Why the server can't serve `checkpoint` any more, or `None` when it can: its file is gone, or
/// it lacks transactions the server purged (MySQL), or the oldest binlog starts after it
/// (MariaDB). The server's own refusal (error 1236) is the fallback for a purge after this check.
pub fn purged(checkpoint: &SourcePosition, retention: &Retention) -> Option<String> {
    match (checkpoint, retention) {
        (SourcePosition::BinlogFile(at), Retention::Files(logs)) => {
            (!logs.iter().any(|l| l.name == at.file())).then(|| {
                let first = logs.first().map_or("none", |l| l.name.as_str());
                format!(
                    "binlog {} is no longer on the server (oldest: {first})",
                    at.file()
                )
            })
        }
        (SourcePosition::MySqlGtid(set), Retention::MysqlPurged(purged)) => (!set.covers(purged))
            .then(|| format!("the server purged GTIDs {purged} the position {set} hasn't read")),
        (SourcePosition::MariaDbGtid(state), Retention::MariadbOldest(oldest)) => (!state
            .covers(oldest))
        .then(|| format!("the oldest binlog starts at {oldest}, after the position {state}")),
        (SourcePosition::MariaDbGtid(_), Retention::MariadbUnreported) => None,
        (p, r) => Some(format!("position {p} can't be checked against {r:?}")),
    }
}

impl MySqlConnector {
    /// The dialect this pipeline's positions take on this server.
    pub async fn mode(&self) -> Result<Mode, SourceError> {
        Ok(Mode::of(self.flavour().await?, self.mysql.replication_type))
    }

    /// The server's write position now, in the pipeline's dialect: MySQL `@@GLOBAL.gtid_executed`,
    /// MariaDB `@@GLOBAL.gtid_binlog_pos`, or the binlog status statement's file and position. For
    /// the lag, the status and a rescan; a start takes [`Self::new_position`].
    pub async fn position_now(&self) -> Result<SourcePosition, SourceError> {
        let mode = self.mode().await?;
        let status = self.flavour().await?.status_statement();
        let text = self
            .conn
            .command("read the binlog position", move |c| {
                Box::pin(async move {
                    match mode {
                        Mode::MysqlGtid => c.query_first("SELECT @@GLOBAL.gtid_executed").await,
                        Mode::MariadbGtid => c.query_first("SELECT @@GLOBAL.gtid_binlog_pos").await,
                        Mode::File => {
                            let row: Option<mysql_async::Row> = c.query_first(status).await?;
                            Ok(row.map(|r| {
                                let file: String = r.get(0).unwrap_or_default();
                                let pos: u64 = r.get(1).unwrap_or_default();
                                format!("{file}:{pos}")
                            }))
                        }
                    }
                })
            })
            .await?
            .ok_or_else(|| {
                SourceError::Permanent("the server reports no binlog position".into())
            })?;
        parse(mode, &text)
    }

    /// The position a start from now records: the one way a position read from the server becomes
    /// one the stream is opened at ([`start_position`]).
    pub(crate) async fn new_position(&self) -> Result<SourcePosition, SourceError> {
        start_position(self.position_now().await?)
    }

    /// The server a file/position belongs to: MySQL `@@server_uuid`, MariaDB `@@server_id`
    /// (MariaDB has no server UUID, S-MY10a).
    pub async fn server_identity(&self) -> Result<ServerIdentity, SourceError> {
        let flavour = self.flavour().await?;
        let answer = self
            .conn
            .command("read the server identity", move |c| {
                Box::pin(async move { c.query_first(identity_query(flavour)).await })
            })
            .await?;
        identity(flavour, answer)
    }

    /// The server's write position now, with the server: the checkpoint a start from now
    /// records.
    pub async fn checkpoint_now(&self) -> Result<Checkpoint, SourceError> {
        // The identity first, as `prepare` reads it: were the connection replaced between the two
        // reads, a mispaired checkpoint then halts at the dump's identity check (D-M7b.7).
        let server = self.server_identity().await?;
        Ok(Checkpoint {
            position: self.new_position().await?,
            server: Some(server),
        })
    }

    /// `SHOW BINARY LOGS`, oldest first.
    pub async fn binary_logs(&self) -> Result<Vec<BinaryLog>, SourceError> {
        self.conn
            .command("list the binlogs", |c| {
                Box::pin(async move {
                    let rows: Vec<mysql_async::Row> = c.query("SHOW BINARY LOGS").await?;
                    Ok(rows
                        .into_iter()
                        .map(|r| BinaryLog {
                            name: r.get(0).unwrap_or_default(),
                            size: r.get(1).unwrap_or_default(),
                        })
                        .collect())
                })
            })
            .await
    }

    /// What the server reports about purged binlogs, in `checkpoint`'s dialect.
    pub async fn retention(&self, checkpoint: &SourcePosition) -> Result<Retention, SourceError> {
        match checkpoint {
            SourcePosition::BinlogFile(_) => Ok(Retention::Files(self.binary_logs().await?)),
            SourcePosition::MySqlGtid(_) => {
                let text: String = self
                    .conn
                    .command("read gtid_purged", |c| {
                        Box::pin(async move {
                            Ok(c.query_first("SELECT @@GLOBAL.gtid_purged")
                                .await?
                                .unwrap_or_default())
                        })
                    })
                    .await?;
                match parse(Mode::MysqlGtid, &text)? {
                    SourcePosition::MySqlGtid(set) => Ok(Retention::MysqlPurged(set)),
                    _ => unreachable!("parsed in the MySQL GTID dialect"),
                }
            }
            SourcePosition::MariaDbGtid(_) => {
                if self.innodb_binlog().await? {
                    return Ok(Retention::MariadbUnreported);
                }
                let logs = self.binary_logs().await?;
                let Some(oldest) = logs.first().map(|l| l.name.clone()) else {
                    return Ok(Retention::MariadbOldest(MariaGtidState::default()));
                };
                let text: Option<String> = self
                    .conn
                    .command("read the oldest binlog's GTID state", move |c| {
                        Box::pin(async move {
                            c.exec_first("SELECT BINLOG_GTID_POS(?, 4)", (oldest,))
                                .await
                        })
                    })
                    .await?;
                match parse(Mode::MariadbGtid, text.as_deref().unwrap_or_default())? {
                    SourcePosition::MariaDbGtid(s) => Ok(Retention::MariadbOldest(s)),
                    _ => unreachable!("parsed in the MariaDB GTID dialect"),
                }
            }
            SourcePosition::Pg(_) | SourcePosition::Kafka(_) => Err(SourceError::Permanent(
                format!("position {checkpoint} isn't a MySQL position"),
            )),
        }
    }
}

/// The server's write position `now` as one a start can record. A file position past 4 GiB can't
/// be: the dump would refuse it ([`crate::stream`]'s `COM_BINLOG_DUMP` holds 32 bits), and a
/// re-snapshot would take the same file's position again. Only a transaction that large takes the
/// server there, and it starts its next file once that one is written: a transient failure.
fn start_position(now: SourcePosition) -> Result<SourcePosition, SourceError> {
    match &now {
        SourcePosition::BinlogFile(at) if u32::try_from(at.pos()).is_err() => {
            Err(SourceError::Transient(
                "the server is still in a binlog file past 4 GiB: waiting for it to rotate; FLUSH \
                 BINARY LOGS, or replication_type: gtid"
                    .into(),
            ))
        }
        _ => Ok(now),
    }
}

/// A position the server printed, in `mode`'s dialect.
pub(crate) fn parse(mode: Mode, text: &str) -> Result<SourcePosition, SourceError> {
    SourcePosition::parse_tagged(&format!("{}:{text}", mode.dialect()))
        .map_err(|e| SourceError::Permanent(format!("the server's position: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A NULL, missing or empty identity is an error, not an identity that matches nothing.
    #[test]
    fn a_server_that_reports_no_identity_is_an_error() {
        let uuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        assert_eq!(
            identity(Flavour::Mysql, Some(Some(uuid.into()))).unwrap(),
            ServerIdentity::Mysql {
                server_uuid: uuid.into()
            }
        );
        assert_eq!(
            identity(Flavour::Mariadb, Some(Some("7".into()))).unwrap(),
            ServerIdentity::Mariadb { server_id: 7 }
        );
        for (flavour, answer) in [
            (Flavour::Mysql, Some(None)),
            (Flavour::Mysql, None),
            (Flavour::Mysql, Some(Some(String::new()))),
            (Flavour::Mariadb, Some(None)),
        ] {
            let e = identity(flavour, answer.clone()).unwrap_err();
            assert!(
                matches!(&e, SourceError::Permanent(m) if m.starts_with("the server reports no @@")),
                "{answer:?}: {e}"
            );
        }
        let e = identity(Flavour::Mariadb, Some(Some("x".into()))).unwrap_err();
        assert!(e.to_string().contains("not a number"), "{e}");
    }

    fn logs(sizes: &[(&str, u64)]) -> Vec<BinaryLog> {
        sizes
            .iter()
            .map(|(n, s)| BinaryLog {
                name: n.to_string(),
                size: *s,
            })
            .collect()
    }

    fn pos(s: &str) -> SourcePosition {
        SourcePosition::parse_tagged(s).unwrap()
    }

    /// A dump by file and position takes 32 bits: a new position past them waits for the server's
    /// next file. A GTID set is a start position whatever its size.
    #[test]
    fn a_new_position_past_4_gib_waits() {
        let last = u64::from(u32::MAX);
        for served in [
            format!("binlog:binlog.000003:{last}"),
            "mysql-gtid:3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5000000000".to_owned(),
            "mariadb-gtid:0-1-5000000000".to_owned(),
        ] {
            assert_eq!(start_position(pos(&served)).unwrap(), pos(&served));
        }
        let e = start_position(pos(&format!("binlog:binlog.000003:{}", last + 1))).unwrap_err();
        assert!(
            matches!(&e, SourceError::Transient(m) if m.contains("FLUSH BINARY LOGS")),
            "{e}"
        );
    }

    #[test]
    fn the_mode_follows_the_flavour_and_replication_type() {
        use Flavour::*;
        use ReplicationType::*;
        assert_eq!(Mode::of(Mysql, Gtid), Mode::MysqlGtid);
        assert_eq!(Mode::of(Mariadb, Gtid), Mode::MariadbGtid);
        assert_eq!(Mode::of(Mysql, Binlog), Mode::File);
        assert_eq!(Mode::of(Mariadb, Binlog), Mode::File);
    }

    #[test]
    fn server_positions_parse_in_their_dialect() {
        // gtid_executed wraps long sets with a newline after each comma.
        let set =
            "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5,\n3e11fa47-71ca-11e1-9e33-c80aa9429563:1";
        assert!(matches!(
            parse(Mode::MysqlGtid, set),
            Ok(SourcePosition::MySqlGtid(_))
        ));
        assert_eq!(
            parse(Mode::MysqlGtid, "").unwrap(),
            SourcePosition::MySqlGtid(GtidSet::default())
        );
        assert_eq!(
            parse(Mode::MariadbGtid, "0-1-42").unwrap(),
            pos("mariadb-gtid:0-1-42")
        );
        assert_eq!(
            parse(Mode::File, "mysql-bin.000003:157").unwrap(),
            pos("binlog:mysql-bin.000003:157")
        );
        assert!(parse(Mode::File, ":0").is_err());
    }

    #[test]
    fn retained_bytes_count_the_rest_of_the_file_and_later_files() {
        let l = logs(&[("b.000001", 1000), ("b.000002", 500), ("b.000003", 200)]);
        let at = |s: &str| s.parse::<BinlogFilePos>().unwrap();
        assert_eq!(bytes_after(&l, &at("b.000002:100")), 400 + 200);
        assert_eq!(bytes_after(&l, &at("b.000003:200")), 0);
        assert_eq!(bytes_after(&l, &at("b.000001:4")), 996 + 700);
        assert_eq!(bytes_after(&l, &at("b.000009:4")), 0, "not on the server");
    }

    #[test]
    fn a_file_gone_from_the_server_is_purged() {
        let l = Retention::Files(logs(&[("b.000002", 500), ("b.000003", 200)]));
        assert_eq!(purged(&pos("binlog:b.000002:4"), &l), None);
        assert_eq!(
            purged(&pos("binlog:b.000001:1193"), &l).unwrap(),
            "binlog b.000001 is no longer on the server (oldest: b.000002)"
        );
    }

    /// On MariaDB's InnoDB binlog the server reports no purge before the dump: the check passes
    /// and the dump's refusal (error 1236) decides. Only a MariaDB GTID position meets it.
    #[test]
    fn an_innodb_binlog_leaves_the_purge_to_the_dump() {
        assert_eq!(
            purged(&pos("mariadb-gtid:0-1-42"), &Retention::MariadbUnreported),
            None
        );
        assert!(purged(&pos("binlog:b.000001:4"), &Retention::MariadbUnreported).is_some());
    }

    #[test]
    fn purged_gtids_the_checkpoint_lacks_are_purged() {
        let u = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        let purged_set = |s: &str| Retention::MysqlPurged(s.parse().unwrap());
        let cp = pos(&format!("mysql-gtid:{u}:1-10"));
        assert_eq!(purged(&cp, &purged_set("")), None);
        assert_eq!(purged(&cp, &purged_set(&format!("{u}:1-10"))), None);
        let p = purged(&cp, &purged_set(&format!("{u}:1-12"))).unwrap();
        assert!(p.contains(&format!("{u}:1-12")), "{p}");
    }

    #[test]
    fn a_mariadb_checkpoint_before_the_oldest_binlog_is_purged() {
        let oldest = |s: &str| Retention::MariadbOldest(s.parse().unwrap());
        let cp = pos("mariadb-gtid:0-1-42");
        assert_eq!(purged(&cp, &oldest("")), None, "no purge yet");
        assert_eq!(purged(&cp, &oldest("0-1-42")), None);
        assert!(purged(&cp, &oldest("0-1-43")).is_some());
        // A domain the checkpoint never saw whose start was purged.
        assert!(purged(&cp, &oldest("0-1-40,1-1-5")).is_some());
    }
}
