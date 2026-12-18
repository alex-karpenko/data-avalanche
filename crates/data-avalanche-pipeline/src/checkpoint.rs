//! Where the pipeline's checkpoint lives (Data-Flow Phase 5): PostgreSQL's slot document
//! (`replication/slot.json`), or MySQL's position document (`replication/position.json`). Each
//! records the server the position was read from with it (an older slot document has none: the
//! next write records it).

use data_avalanche_core::{Checkpoint, SourcePosition, SourceSeq};
use data_avalanche_state::{PipelineDocs, PositionDoc, SlotDoc, StateError};

use crate::{AccumulatorError, WorkerError};

/// The document that holds the checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Store {
    /// PostgreSQL: the slot's document. `intent` is the slot a first start records its creation
    /// intent for (`slot_management: managed`), `None` when the pipeline never creates it.
    Slot {
        name: String,
        intent: Option<String>,
    },
    /// MySQL / MariaDB: the position document.
    Position,
}

/// A checkpoint as the state holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Stored {
    pub checkpoint: Checkpoint,
    /// A slot intent: a first start recorded it and ended before the slot's position was
    /// recorded. Its checkpoint (`0/0`) is no stream position.
    pub intent: bool,
    /// The checkpoint's `_seq` where the document records one (MySQL and MariaDB, changelog
    /// mode, DA-FLOW-10); a text that doesn't parse counts as none.
    pub seq: Option<SourceSeq>,
}

/// One checkpoint write, as the store's document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Doc {
    Slot(SlotDoc),
    Position(PositionDoc),
}

impl Store {
    /// The checkpoint the state holds; `None` before a first start records one.
    pub async fn load(&self, docs: &PipelineDocs) -> Result<Option<Stored>, StateError> {
        Ok(match self {
            Self::Slot { .. } => docs.slot().await?.map(|v| Stored {
                intent: v.doc.is_intent(),
                checkpoint: Checkpoint {
                    position: SourcePosition::Pg(v.doc.confirmed_flush_lsn),
                    server: v.doc.server,
                },
                seq: None,
            }),
            Self::Position => docs.position().await?.map(|v| Stored {
                seq: v
                    .doc
                    .seq
                    .as_deref()
                    .and_then(|t| SourceSeq::parse_lineage(t).ok()),
                checkpoint: Checkpoint {
                    position: v.doc.position,
                    server: Some(v.doc.server),
                },
                intent: false,
            }),
        })
    }

    /// The slot intent a first start records before `prepare` creates the slot; `None` for a
    /// store that records none.
    pub fn intent(&self) -> Option<SlotDoc> {
        match self {
            Self::Slot {
                intent: Some(name), ..
            } => Some(SlotDoc::intent(name)),
            _ => None,
        }
    }

    /// What the heartbeat found when the source runs no stream for the pipeline: PostgreSQL's
    /// slot has no reader, MySQL's server runs no binlog dump for it.
    pub fn unread(&self) -> &'static str {
        match self {
            Self::Slot { .. } => "no stream reads the slot",
            Self::Position => "the server runs no binlog dump for the stream",
        }
    }

    /// `checkpoint` as this store's document, with its `_seq` where the store records one (the
    /// position document; `None` writes none). A binlog `_seq` of file index 0 is never recorded:
    /// it is MariaDB's InnoDB binlog, whose offsets count from the connection's start, so a
    /// restart on another connection can't place anything by it. The restart takes the lowest
    /// `_seq`, as a fresh start does.
    ///
    /// # Errors
    /// A protocol error: a PostgreSQL checkpoint that isn't an LSN, or a MySQL one with no server.
    pub fn doc(&self, checkpoint: &Checkpoint, seq: Option<SourceSeq>) -> Result<Doc, WorkerError> {
        let protocol = |detail: String| WorkerError::from(AccumulatorError::Protocol { detail });
        match (self, checkpoint) {
            (
                Self::Slot { name, .. },
                Checkpoint {
                    position: SourcePosition::Pg(lsn),
                    server,
                },
            ) => Ok(Doc::Slot(SlotDoc {
                slot_name: name.clone(),
                confirmed_flush_lsn: *lsn,
                server: server.clone(),
            })),
            (Self::Slot { .. }, c) => Err(protocol(format!(
                "checkpoint {} isn't a PostgreSQL position",
                c.position
            ))),
            (
                Self::Position,
                Checkpoint {
                    position,
                    server: Some(server),
                },
            ) => Ok(Doc::Position(PositionDoc {
                position: position.clone(),
                server: server.clone(),
                seq: seq
                    .filter(|s| !matches!(s, SourceSeq::Binlog { file_index: 0, .. }))
                    .map(|s| s.lineage_text()),
            })),
            (Self::Position, c) => Err(protocol(format!(
                "checkpoint {} names no server to record with it",
                c.position
            ))),
        }
    }
}

impl Doc {
    pub async fn save(&self, docs: &PipelineDocs) -> Result<(), StateError> {
        match self {
            Self::Slot(d) => docs.save_slot(d).await.map(drop),
            Self::Position(d) => docs.save_position(d).await.map(drop),
        }
    }
}

#[cfg(test)]
mod tests {
    use data_avalanche_core::ServerIdentity;
    use data_avalanche_core::position::Lsn;

    use super::*;
    use crate::test_support::docs;

    fn mysql() -> ServerIdentity {
        ServerIdentity::Mysql {
            server_uuid: "3e11fa47-71ca-11e1-9e33-c80aa9429562".into(),
        }
    }

    fn pg(n: u64) -> Checkpoint {
        SourcePosition::Pg(Lsn(n)).into()
    }

    #[tokio::test]
    async fn a_slot_holds_a_postgresql_checkpoint() {
        let (d, _) = docs();
        let store = Store::Slot {
            name: "p_slot".into(),
            intent: Some("p_slot".into()),
        };
        assert_eq!(store.load(&d).await.unwrap(), None);
        d.save_slot(&store.intent().unwrap()).await.unwrap();
        let intent = store.load(&d).await.unwrap().unwrap();
        assert!(intent.intent && intent.checkpoint == pg(0));
        store.doc(&pg(0x200), None).unwrap().save(&d).await.unwrap();
        assert_eq!(
            store.load(&d).await.unwrap(),
            Some(Stored {
                checkpoint: pg(0x200),
                intent: false,
                seq: None
            })
        );
        let on = Checkpoint {
            position: SourcePosition::Pg(Lsn(0x300)),
            server: Some(ServerIdentity::Postgres {
                system_identifier: 7692239610332024875,
                timeline: 2,
            }),
        };
        store.doc(&on, None).unwrap().save(&d).await.unwrap();
        assert_eq!(store.load(&d).await.unwrap().unwrap().checkpoint, on);
        let unmanaged = Store::Slot {
            name: "p_slot".into(),
            intent: None,
        };
        assert_eq!(unmanaged.intent(), None);
    }

    #[tokio::test]
    async fn a_position_document_holds_the_server_with_the_position() {
        let (d, _) = docs();
        let store = Store::Position;
        assert_eq!(store.load(&d).await.unwrap(), None);
        assert_eq!(store.intent(), None);
        let at = Checkpoint {
            position: SourcePosition::parse_tagged("binlog:mysql-bin.000003:154").unwrap(),
            server: Some(mysql()),
        };
        store.doc(&at, None).unwrap().save(&d).await.unwrap();
        assert_eq!(
            store.load(&d).await.unwrap(),
            Some(Stored {
                checkpoint: at,
                intent: false,
                seq: None
            })
        );
        assert!(d.slot().await.unwrap().is_none(), "no slot document");
    }

    /// DA-FLOW-10: the position document records the checkpoint's `_seq` when it is given one, and
    /// reads it back; a text that doesn't parse counts as none.
    #[tokio::test]
    async fn a_position_document_keeps_the_checkpoints_seq() {
        let (d, _) = docs();
        let store = Store::Position;
        let at = Checkpoint {
            position: SourcePosition::parse_tagged(
                "mysql-gtid:3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
            )
            .unwrap(),
            server: Some(mysql()),
        };
        let seq = SourceSeq::Binlog {
            file_index: 3,
            end_log_pos: 880,
            index: 0,
        };
        store.doc(&at, Some(seq)).unwrap().save(&d).await.unwrap();
        assert_eq!(
            d.position().await.unwrap().unwrap().doc.seq.as_deref(),
            Some("0000000003:00000000000000000880:0000000000")
        );
        assert_eq!(store.load(&d).await.unwrap().unwrap().seq, Some(seq));
        let mut doc = d.position().await.unwrap().unwrap().doc;
        doc.seq = Some("nope".into());
        d.save_position(&doc).await.unwrap();
        assert_eq!(store.load(&d).await.unwrap().unwrap().seq, None);
    }

    /// A binlog `_seq` of file index 0 (MariaDB's InnoDB binlog, whose offsets belong to one
    /// connection) is not recorded: the document holds none, and a restart seeds none.
    #[tokio::test]
    async fn an_innodb_binlog_seq_is_not_recorded() {
        let (d, _) = docs();
        let store = Store::Position;
        let at = Checkpoint {
            position: SourcePosition::parse_tagged(
                "mysql-gtid:3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
            )
            .unwrap(),
            server: Some(mysql()),
        };
        let innodb = SourceSeq::Binlog {
            file_index: 0,
            end_log_pos: 880,
            index: 0,
        };
        store
            .doc(&at, Some(innodb))
            .unwrap()
            .save(&d)
            .await
            .unwrap();
        assert_eq!(d.position().await.unwrap().unwrap().doc.seq, None);
        assert_eq!(store.load(&d).await.unwrap().unwrap().seq, None);
    }

    #[test]
    fn a_stream_the_source_doesnt_run_is_named_for_the_source() {
        let slot = Store::Slot {
            name: "s".into(),
            intent: None,
        };
        assert_eq!(slot.unread(), "no stream reads the slot");
        assert!(Store::Position.unread().contains("binlog dump"));
    }

    #[test]
    fn a_checkpoint_the_store_cant_hold_is_a_protocol_error() {
        let slot = Store::Slot {
            name: "s".into(),
            intent: None,
        };
        let binlog = SourcePosition::parse_tagged("binlog:mysql-bin.000003:154").unwrap();
        let e = slot.doc(&binlog.clone().into(), None).unwrap_err();
        assert!(e.to_string().contains("isn't a PostgreSQL position"), "{e}");
        let e = Store::Position.doc(&binlog.into(), None).unwrap_err();
        assert!(e.to_string().contains("names no server"), "{e}");
    }
}
