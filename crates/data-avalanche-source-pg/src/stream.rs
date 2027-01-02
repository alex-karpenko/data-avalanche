//! The change stream (Data-Flow Phase 2a): `pgwire-replication` events and decoded pgoutput
//! messages → `StreamItem`s. Relation messages are channel B (`Schema_Change…` §3): a tracked
//! table whose columns differ from what the stream last saw gets a `SchemaSignal` before its next
//! change, at that change's position. A Relation message carries no position of its own: its
//! `XLogData` start is 0 (measured on PostgreSQL 18, D-M5.3). A changed replica identity signals
//! too, and a tracked table whose name and relation OID part within the session halts
//! (`TABLE_DROPPED`, `Schema_Change…` §7).
//!
//! `next` is cancel-safe (Data-Flow Phase 2a runs it in `tokio::select!`): the event it is
//! handling stays in the stream until handled, so a call dropped at a Relation message's catalog
//! query handles the message again on the next call.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::time::Duration;

use async_trait::async_trait;
use data_avalanche_config::Tables;
use data_avalanche_core::position::Lsn;
use data_avalanche_core::{
    CdcEvent, ChangeStream, Checkpoint, ColumnSchema, ColumnValue, ColumnValueType, HaltReason, Op,
    Row, SchemaHint, SourceError, SourcePosition, SourceSeq, StreamItem, TableRef, TableSchema,
    TransactionBoundary, tells_a_panic,
};
use pgwire_replication::{PgWireError, ReplicationClient, ReplicationEvent};
use tokio_postgres::Client;

use crate::catalog::{load_types, table_key};
use crate::connect::within;
use crate::connector::PgConnector;
use crate::error::{protocol, replication_error};
use crate::pgoutput::{Datum, Message, OldKind, RelationColumn, decode};
use crate::position::{from_wire, lsn_of, to_wire};
use crate::slot::{parse_identity, reconnect_check, server_identity};
use crate::types::{TypeCatalog, plan_column};
use crate::value::{self, Decode, ValueError};

/// Microseconds from the Unix epoch to PostgreSQL's (2000-01-01).
pub const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;

/// One column as the stream decodes it.
#[derive(Debug, Clone)]
struct StreamColumn {
    name: String,
    key: bool,
    /// One of the table's identifier columns: a value that clamps halts the table (Q-M5-18).
    identifier: bool,
    decode: Decode,
}

/// What the stream knows about a relation OID from its last Relation message.
#[derive(Debug)]
enum RelationState {
    /// Not a table the stream was opened for.
    Untracked,
    /// A tracked table that halted: its changes are skipped.
    Halted,
    /// A tracked table whose new columns can't be planned: it halts at its next change.
    Halting { table: TableRef, reason: HaltReason },
    Tracked {
        table: TableRef,
        columns: Vec<StreamColumn>,
        /// A shape change to announce before the next change.
        signal: Option<SchemaHint>,
    },
}

/// The open transaction.
#[derive(Debug, Clone, Copy)]
struct Txn {
    xid: u64,
    /// The commit record's LSN (Begin `final_lsn`): the events' `source_pos`, `_lsn` (D-M5.2).
    commit_lsn: Lsn,
    commit_ts_micros: i64,
}

/// The column shape channel B compares: name, decoded type and the catalog's type text.
type Shape = Vec<(String, ColumnValueType, String)>;

fn shape_of(columns: &[ColumnSchema]) -> Shape {
    columns
        .iter()
        .map(|c| (c.name.clone(), c.value_type.clone(), c.source_type.clone()))
        .collect()
}

/// The replica identity of a Relation message: its setting (`d` default, `n` nothing, `f` full,
/// `i` index) and the columns it flags as key.
type Identity = (u8, BTreeSet<String>);

/// What the stream knows about a table it was opened for.
#[derive(Debug)]
struct Known {
    /// Its shape when the stream last saw it.
    shape: Shape,
    /// Its identifier when the stream opened.
    identifier: BTreeSet<String>,
    /// Its replica identity in its last Relation message of this session.
    identity: Option<Identity>,
    /// Its relation OID, bound by its first Relation message of this session.
    oid: Option<u32>,
    /// Halted: its changes are skipped, under any OID.
    halted: bool,
}

/// The stream of one `open_stream` call.
pub struct PgStream {
    client: ReplicationClient,
    /// Its own catalog connection, for the types and type names of Relation messages.
    catalog: Client,
    types: TypeCatalog,
    tables: Tables,
    /// The tables the stream was opened for.
    known: HashMap<TableRef, Known>,
    relations: HashMap<u32, RelationState>,
    type_names: HashMap<(u32, i32), String>,
    txn: Option<Txn>,
    pending: VecDeque<StreamItem>,
    /// The event `next` is handling, until it is handled (cancel safety).
    inflight: Option<ReplicationEvent>,
    slot: String,
    /// `timeouts.command`: the catalog queries, and the wait for the slot's release.
    command: Duration,
    start: Lsn,
    acknowledged: Lsn,
}

impl std::fmt::Debug for PgStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgStream")
            .field("start", &self.start)
            .field("acknowledged", &self.acknowledged)
            .field("tables", &self.known.len())
            .finish_non_exhaustive()
    }
}

impl PgConnector {
    /// Opens the replication stream after `from` for `tables`, their schemas as of `from`. The
    /// stream has its own catalog connection for the types its Relation messages name.
    pub async fn open_stream(
        &self,
        from: &SourcePosition,
        tables: &[TableSchema],
    ) -> Result<Box<PgStream>, SourceError> {
        self.open_stream_at(&Checkpoint::from(from.clone()), tables)
            .await
    }

    /// [`Self::open_stream`] from a checkpoint that may name its server: a reconnect reads the
    /// server on the stream's catalog connection first, and one on another system or timeline
    /// halts or asks a rerun of Phase 0 ([`reconnect_check`]) before the slot is read (Data-Flow
    /// Phase 2a).
    pub async fn open_stream_at(
        &self,
        from: &Checkpoint,
        tables: &[TableSchema],
    ) -> Result<Box<PgStream>, SourceError> {
        let start = lsn_of(&from.position)?;
        let catalog = self.conn.connect().await?;
        if from.server.is_some() {
            let (id, timeline) = self
                .conn
                .command("read the server's identity", server_identity(&catalog))
                .await?;
            let now = parse_identity(&id, &timeline)?;
            reconnect_check(from, &now, self.live().source_change_action)?;
        }
        let types = self.types.lock().await.clone();
        let config = self.conn.replication(
            &self.pg.slot,
            &self.pg.publication,
            to_wire(start),
            self.live().heartbeat,
        );
        let client = ReplicationClient::connect(config)
            .await
            .map_err(|e| replication_error(e, Some(start.to_string())))?;
        Ok(Box::new(PgStream::new(
            client,
            catalog,
            types,
            self.pipeline.tables.clone(),
            tables,
            (self.pg.slot.clone(), self.conn.timeouts.command),
            start,
        )))
    }
}

impl PgStream {
    fn new(
        client: ReplicationClient,
        catalog: Client,
        types: TypeCatalog,
        tables: Tables,
        schemas: &[TableSchema],
        (slot, command): (String, Duration),
        start: Lsn,
    ) -> Self {
        Self {
            client,
            catalog,
            types,
            tables,
            known: schemas
                .iter()
                .map(|s| {
                    let known = Known {
                        shape: shape_of(s.columns()),
                        identifier: s.identifier().iter().cloned().collect(),
                        identity: None,
                        // A table the catalog had under another OID doesn't resume (C1).
                        oid: s.source_id().and_then(|id| u32::try_from(id).ok()),
                        halted: false,
                    };
                    (s.table().clone(), known)
                })
                .collect(),
            relations: HashMap::new(),
            type_names: HashMap::new(),
            txn: None,
            pending: VecDeque::new(),
            inflight: None,
            slot,
            command,
            start,
            acknowledged: start,
        }
    }

    /// `format_type` of each column's type, cached.
    async fn type_names(&mut self, columns: &[RelationColumn]) -> Result<Vec<String>, SourceError> {
        let wanted: Vec<(u32, i32)> = columns
            .iter()
            .map(|c| (c.type_oid, c.typmod))
            .filter(|k| !self.type_names.contains_key(k))
            .collect();
        if !wanted.is_empty() {
            let oids: Vec<u32> = wanted.iter().map(|w| w.0).collect();
            let mods: Vec<i32> = wanted.iter().map(|w| w.1).collect();
            let rows = within(
                "read type names",
                self.command,
                self.catalog.query(
                    "SELECT x.o, x.m, pg_catalog.format_type(x.o, x.m)
                       FROM unnest($1::oid[], $2::int4[]) AS x(o, m)",
                    &[&oids, &mods],
                ),
            )
            .await?;
            for r in rows {
                self.type_names.insert((r.get(0), r.get(1)), r.get(2));
            }
        }
        Ok(columns
            .iter()
            .map(|c| self.type_names[&(c.type_oid, c.typmod)].clone())
            .collect())
    }

    /// Channel B: a Relation message. A tracked table will get a `SchemaSignal` when its shape or
    /// replica identity changed, or a `TableHalt` when a column can't be planned any more or the
    /// table's name and OID parted ([`Self::announce`]). Everything before the catalog queries is
    /// idempotent, so a message handled again after a cancelled `next` ends the same way.
    async fn relation(
        &mut self,
        oid: u32,
        table: TableRef,
        replica_identity: u8,
        columns: Vec<RelationColumn>,
    ) -> Result<(), SourceError> {
        match self.relations.get(&oid) {
            Some(RelationState::Halted) => return Ok(()),
            // A tracked table's OID under another name: the table was renamed away. Channel D
            // finds it dropped too.
            Some(RelationState::Tracked { table: was, .. }) if *was != table => {
                let was = was.clone();
                self.relations.insert(
                    oid,
                    RelationState::Halting {
                        table: was,
                        reason: HaltReason::TableDropped,
                    },
                );
                return Ok(());
            }
            Some(RelationState::Halting { table: was, .. }) if *was != table => return Ok(()),
            _ => {}
        }
        let Some(known) = self.known.get_mut(&table) else {
            // A tracked table's OID under a name that isn't tracked: the table was renamed away.
            // Its changes under the new name would never arrive, and a rename back would hide that
            // (`Schema_Change…` §7).
            let state = match self.known.iter().find(|(_, k)| k.oid == Some(oid)) {
                Some((_, k)) if k.halted => RelationState::Halted,
                Some((was, _)) => RelationState::Halting {
                    table: was.clone(),
                    reason: HaltReason::TableDropped,
                },
                None => RelationState::Untracked,
            };
            self.relations.insert(oid, state);
            return Ok(());
        };
        if known.halted {
            self.relations.insert(oid, RelationState::Halted);
            return Ok(());
        }
        match known.oid {
            // A tracked table's name on another OID: the table was dropped or renamed away and
            // another took its name. A re-created table doesn't resume (`Schema_Change…` §7).
            Some(bound) if bound != oid => {
                self.relations.insert(
                    oid,
                    RelationState::Halting {
                        table,
                        reason: HaltReason::TableDropped,
                    },
                );
                return Ok(());
            }
            _ => known.oid = Some(oid),
        }
        within(
            "load types",
            self.command,
            load_types(
                &self.catalog,
                columns.iter().map(|c| c.type_oid),
                &mut self.types,
            ),
        )
        .await?;
        let type_names = self.type_names(&columns).await?;
        let identifier = self.known[&table].identifier.clone();
        let key = table_key(&table);
        let mut schema = Vec::with_capacity(columns.len());
        let mut stream = Vec::with_capacity(columns.len());
        for (c, type_text) in columns.iter().zip(type_names) {
            let over = self
                .tables
                .column_type_overrides
                .get(&format!("{key}.{}", c.name));
            match plan_column(
                &c.name,
                c.type_oid,
                c.typmod,
                &self.types,
                self.tables.numeric_overflow_action,
                over,
            ) {
                Ok(p) => {
                    schema.push(ColumnSchema {
                        name: c.name.clone(),
                        value_type: p.value_type,
                        logical: p.logical,
                        nullable: true,
                        source_type: type_text,
                        source_ordinal: None,
                    });
                    stream.push(StreamColumn {
                        name: c.name.clone(),
                        key: c.key,
                        identifier: identifier.contains(&c.name),
                        decode: p.decode,
                    });
                }
                Err(reason) => {
                    self.relations
                        .insert(oid, RelationState::Halting { table, reason });
                    return Ok(());
                }
            }
        }
        let identity: Identity = (
            replica_identity,
            columns
                .iter()
                .filter(|c| c.key)
                .map(|c| c.name.clone())
                .collect(),
        );
        let known = self.known.get_mut(&table).expect("a tracked table");
        // Before its first Relation message, a table's replica identity is the one its schema
        // implies: every column under REPLICA IDENTITY FULL, else its identifier. Another index
        // as the identity signals once per session; channel C finds nothing changed.
        let before = known.identity.take().unwrap_or_else(|| {
            let keys = if replica_identity == b'f' {
                columns.iter().map(|c| c.name.clone()).collect()
            } else {
                known.identifier.clone()
            };
            (replica_identity, keys)
        });
        let shape = shape_of(&schema);
        // Under REPLICA IDENTITY FULL, pgoutput flags every column as a key, so a primary key
        // changed shows nowhere in the message: each of the table's Relation messages signals,
        // and channel C reads the identifier from the catalog (§7.2).
        let changed = known.shape != shape || before != identity || replica_identity == b'f';
        known.shape = shape;
        known.identity = Some(identity);
        let signal = changed.then_some(SchemaHint::Columns(schema));
        self.relations.insert(
            oid,
            RelationState::Tracked {
                table,
                columns: stream,
                signal,
            },
        );
        Ok(())
    }

    /// Halts `table` at `seq`, once: its changes are skipped from here on, under any OID.
    fn halt(&mut self, oid: u32, table: TableRef, seq: SourceSeq, reason: HaltReason) {
        self.relations.insert(oid, RelationState::Halted);
        let Some(known) = self.known.get_mut(&table) else {
            return;
        };
        if !std::mem::replace(&mut known.halted, true) {
            self.pending
                .push_back(StreamItem::TableHalt { table, seq, reason });
        }
    }

    /// Before a change or TRUNCATE of `oid` at `seq`: the signal or halt its last Relation message
    /// left.
    fn announce(&mut self, oid: u32, seq: SourceSeq) {
        if let Some(RelationState::Tracked { table, .. }) = self.relations.get(&oid)
            && self.known.get(table).is_some_and(|k| k.halted)
        {
            // Halted under its other OID.
            self.relations.insert(oid, RelationState::Halted);
            return;
        }
        match self.relations.get_mut(&oid) {
            Some(RelationState::Tracked { table, signal, .. }) => {
                if let Some(hint) = signal.take() {
                    let table = table.clone();
                    self.pending
                        .push_back(StreamItem::SchemaSignal { table, seq, hint });
                }
            }
            Some(RelationState::Halting { .. }) => {
                let Some(RelationState::Halting { table, reason }) =
                    self.relations.insert(oid, RelationState::Halted)
                else {
                    unreachable!("matched above")
                };
                self.halt(oid, table, seq, reason);
            }
            _ => {}
        }
    }

    /// A tuple as a row of the relation's columns; `keys_only` keeps the replica identity columns
    /// (a `K` old tuple, whose other columns are NULL placeholders).
    fn row(
        columns: &[StreamColumn],
        tuple: Vec<Datum>,
        keys_only: bool,
    ) -> Result<Result<Row, HaltReason>, SourceError> {
        if tuple.len() != columns.len() {
            return Err(protocol(format!(
                "a tuple of {} columns for a relation of {}",
                tuple.len(),
                columns.len()
            )));
        }
        let mut row = Vec::with_capacity(columns.len());
        for (c, d) in columns.iter().zip(tuple) {
            if keys_only && !c.key {
                continue;
            }
            let v = match d {
                Datum::Null => ColumnValue::Null,
                Datum::Unchanged => ColumnValue::Unchanged,
                Datum::Text(bytes) => {
                    let text = match std::str::from_utf8(&bytes) {
                        Ok(text) => Cow::Borrowed(text),
                        // PostgreSQL 14 sends a `"char"` byte above 127 as itself; 15 and later
                        // send `\ooo`.
                        Err(_) if bytes.len() == 1 && c.decode.reads_char() => {
                            Cow::Owned(format!("\\{:03o}", bytes[0]))
                        }
                        Err(_) => {
                            return Ok(Err(HaltReason::SchemaMismatch {
                                column: c.name.clone(),
                                detail: "the value isn't valid UTF-8".into(),
                            }));
                        }
                    };
                    match value::decode(&c.decode, &text) {
                        Ok(v) if c.identifier && value::clamped(&v, &text) => {
                            return Ok(Err(HaltReason::SchemaMismatch {
                                column: c.name.clone(),
                                detail: value::CLAMPED_KEY.into(),
                            }));
                        }
                        Ok(v) => v,
                        Err(ValueError::Overflow) => {
                            return Ok(Err(HaltReason::NumericOverflow {
                                column: c.name.clone(),
                            }));
                        }
                        Err(ValueError::Unrepresentable(detail)) => {
                            return Ok(Err(HaltReason::SchemaMismatch {
                                column: c.name.clone(),
                                detail,
                            }));
                        }
                    }
                }
            };
            row.push((c.name.clone(), v));
        }
        Ok(Ok(Row(row)))
    }

    /// A change of `relation`, or nothing for a table the stream doesn't track.
    fn change(
        &mut self,
        relation: u32,
        op: Op,
        old: Option<(OldKind, Vec<Datum>)>,
        new: Option<Vec<Datum>>,
        seq: SourceSeq,
    ) -> Result<(), SourceError> {
        let txn = self
            .txn
            .ok_or_else(|| protocol("a change outside a transaction"))?;
        self.announce(relation, seq);
        let (table, before, after) = match self.relations.get(&relation) {
            Some(RelationState::Tracked { table, columns, .. }) => {
                let before = match old {
                    Some((kind, t)) => Some(Self::row(columns, t, kind == OldKind::Key)?),
                    None => None,
                };
                let after = match new {
                    Some(t) => Some(Self::row(columns, t, false)?),
                    None => None,
                };
                (table.clone(), before, after)
            }
            Some(_) => return Ok(()),
            None => {
                return Err(protocol(format!(
                    "a change of relation {relation} before its Relation message"
                )));
            }
        };
        let halt = |r: &Option<Result<Row, HaltReason>>| match r {
            Some(Err(h)) => Some(h.clone()),
            _ => None,
        };
        if let Some(reason) = halt(&before).or_else(|| halt(&after)) {
            self.halt(relation, table, seq, reason);
            return Ok(());
        }
        self.pending.push_back(StreamItem::Change(CdcEvent {
            op,
            table,
            before: before.map(|r| r.expect("checked")),
            after: after.map(|r| r.expect("checked")),
            source_pos: SourcePosition::Pg(txn.commit_lsn),
            change_seq: seq,
            xid: txn.xid,
            commit_ts_micros: txn.commit_ts_micros,
        }));
        Ok(())
    }

    async fn xlog(&mut self, wal_start: Lsn, data: bytes::Bytes) -> Result<(), SourceError> {
        let seq = SourceSeq::Pg(wal_start);
        match decode(&data).map_err(protocol)? {
            Message::Relation {
                oid,
                namespace,
                name,
                replica_identity,
                columns,
            } => {
                let schema = if namespace.is_empty() {
                    "pg_catalog".into()
                } else {
                    namespace
                };
                self.relation(oid, TableRef::new(schema, name), replica_identity, columns)
                    .await?;
            }
            Message::Insert { relation, new } => {
                self.change(relation, Op::Insert, None, Some(new), seq)?
            }
            Message::Update { relation, old, new } => {
                self.change(relation, Op::Update, old, Some(new), seq)?
            }
            Message::Delete { relation, old } => {
                self.change(relation, Op::Delete, Some(old), None, seq)?
            }
            Message::Truncate { relations, .. } => {
                if self.txn.is_none() {
                    return Err(protocol("a TRUNCATE outside a transaction"));
                }
                for r in &relations {
                    self.announce(*r, seq);
                }
                let tables: Vec<TableRef> = relations
                    .iter()
                    .filter_map(|r| match self.relations.get(r) {
                        Some(RelationState::Tracked { table, .. }) => Some(table.clone()),
                        _ => None,
                    })
                    .collect();
                if !tables.is_empty() {
                    self.pending.push_back(StreamItem::Truncate { tables, seq });
                }
            }
            Message::Type { .. } | Message::Origin { .. } => {}
        }
        Ok(())
    }

    async fn event(&mut self, ev: ReplicationEvent) -> Result<(), SourceError> {
        match ev {
            ReplicationEvent::KeepAlive { wal_end, .. } => {
                if self.txn.is_none() {
                    self.pending
                        .push_back(StreamItem::KeepAlive(SourcePosition::Pg(from_wire(
                            wal_end,
                        ))));
                }
            }
            ReplicationEvent::Begin {
                final_lsn,
                xid,
                commit_time_micros,
            } => {
                if let Some(open) = self.txn {
                    return Err(protocol(format!(
                        "transaction {xid} begins inside {}",
                        open.xid
                    )));
                }
                let t = Txn {
                    xid: u64::from(xid),
                    commit_lsn: from_wire(final_lsn),
                    commit_ts_micros: commit_time_micros + PG_EPOCH_MICROS,
                };
                self.txn = Some(t);
                self.pending.push_back(StreamItem::Begin {
                    xid: t.xid,
                    commit_ts_micros: t.commit_ts_micros,
                    txn: SourcePosition::Pg(t.commit_lsn),
                });
            }
            ReplicationEvent::Commit { lsn, end_lsn, .. } => {
                let t = self
                    .txn
                    .take()
                    .ok_or_else(|| protocol("a Commit outside a transaction"))?;
                if from_wire(lsn) != t.commit_lsn {
                    return Err(protocol(format!(
                        "transaction {} commits at {} after beginning with {}",
                        t.xid,
                        from_wire(lsn),
                        t.commit_lsn
                    )));
                }
                self.pending
                    .push_back(StreamItem::Commit(TransactionBoundary {
                        xid: t.xid,
                        commit_pos: SourcePosition::Pg(from_wire(end_lsn)),
                        commit_ts_micros: t.commit_ts_micros,
                        commit_seq: None,
                    }));
            }
            ReplicationEvent::XLogData {
                wal_start, data, ..
            } => self.xlog(from_wire(wal_start), data).await?,
            ReplicationEvent::Message { .. } | ReplicationEvent::StoppedAt { .. } => {}
        }
        Ok(())
    }
}

/// The client's next event; `at` is the position its errors name. The client tells a panic of
/// its own worker as text: it goes on as a panic here, for as an error it would pass for an
/// outage, retried for ever (DA-CLUS-18).
async fn received(
    client: &mut ReplicationClient,
    at: Lsn,
) -> Result<ReplicationEvent, SourceError> {
    match client.recv().await {
        Ok(Some(ev)) => Ok(ev),
        Ok(None) => Err(SourceError::Transient(
            "the replication stream ended".into(),
        )),
        Err(PgWireError::Task(m)) if tells_a_panic(&m) => {
            // Its own panic was reported already, where it happened.
            std::panic::resume_unwind(Box::new(m))
        }
        Err(e) => Err(replication_error(e, Some(at.to_string()))),
    }
}

#[async_trait]
impl ChangeStream for PgStream {
    async fn next(&mut self) -> Result<StreamItem, SourceError> {
        loop {
            if let Some(item) = self.pending.pop_front() {
                return Ok(item);
            }
            let ev = match &self.inflight {
                Some(ev) => ev.clone(),
                None => {
                    let ev = received(&mut self.client, self.acknowledged).await?;
                    self.inflight.insert(ev).clone()
                }
            };
            self.event(ev).await?;
            self.inflight = None;
        }
    }

    /// Sets the slot's confirmed position (the status update's write, flush and apply LSNs,
    /// Data-Flow Phase 5). A position behind the last acknowledged one changes nothing.
    async fn acknowledge(&mut self, durable: &SourcePosition) -> Result<(), SourceError> {
        let lsn = lsn_of(durable)?;
        if lsn > self.acknowledged {
            self.acknowledged = lsn;
            self.client.update_applied_lsn(to_wire(lsn));
        }
        Ok(())
    }

    /// Ends the stream, then waits up to `timeouts.command` for the server to release the slot:
    /// its walsender lets go after the client has left, and a stream reopened before then fails
    /// with `55006` (measured on PostgreSQL 18).
    async fn close(mut self: Box<Self>) -> Result<(), SourceError> {
        self.client
            .shutdown()
            .await
            .map_err(|e| replication_error(e, None))?;
        let deadline = tokio::time::Instant::now() + self.command;
        loop {
            let row = within(
                "read the slot",
                self.command,
                self.catalog.query_opt(
                    "SELECT active FROM pg_catalog.pg_replication_slots WHERE slot_name = $1",
                    &[&self.slot],
                ),
            )
            .await?;
            if !row.is_some_and(|r| r.get::<_, bool>(0)) {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(SourceError::Transient(format!(
                    "slot {} is still active {:?} after the stream closed",
                    self.slot, self.command
                )));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A panic of the client's own worker ends the stream as one (DA-CLUS-18). On a runtime
    /// without I/O the worker panics as it opens its socket.
    #[test]
    fn a_panic_in_the_replication_worker_goes_on() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let e = rt.block_on(async {
            let config = pgwire_replication::ReplicationConfig::new(
                "127.0.0.1",
                "u",
                "p",
                "d",
                "slot",
                "pub",
            );
            let mut client = ReplicationClient::connect(config).await.unwrap();
            tokio::spawn(async move { received(&mut client, Lsn(1)).await })
                .await
                .expect_err("not an outage")
        });
        let panic = e.into_panic();
        let message = panic.downcast_ref::<String>().expect("the client's text");
        assert!(
            message.starts_with("replication worker panicked: task "),
            "{message}"
        );
    }

    /// Any other end of the worker is still an outage: here it is refused a connection.
    #[tokio::test]
    async fn a_replication_worker_that_ends_with_an_error_is_an_outage() {
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = free.local_addr().unwrap().port();
        drop(free);
        let config =
            pgwire_replication::ReplicationConfig::new("127.0.0.1", "u", "p", "d", "slot", "pub")
                .with_port(port);
        let mut client = ReplicationClient::connect(config).await.unwrap();
        let e = received(&mut client, Lsn(1)).await.unwrap_err();
        assert!(e.is_transient(), "{e}");
    }

    fn col(name: &str, key: bool, decode: Decode) -> StreamColumn {
        StreamColumn {
            name: name.into(),
            key,
            identifier: key,
            decode,
        }
    }

    fn text(s: &str) -> Datum {
        Datum::Text(bytes::Bytes::copy_from_slice(s.as_bytes()))
    }

    #[test]
    fn rows_from_tuples() {
        let columns = [
            col("id", true, Decode::Int64),
            col("doc", false, Decode::Text),
            col("n", false, Decode::Numeric),
        ];
        let row = PgStream::row(
            &columns,
            vec![text("7"), Datum::Unchanged, Datum::Null],
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            row,
            Row(vec![
                ("id".into(), ColumnValue::Int64(7)),
                ("doc".into(), ColumnValue::Unchanged),
                ("n".into(), ColumnValue::Null),
            ])
        );
        let key = PgStream::row(&columns, vec![text("7"), Datum::Null, Datum::Null], true)
            .unwrap()
            .unwrap();
        assert_eq!(
            key,
            Row(vec![("id".into(), ColumnValue::Int64(7))]),
            "a K tuple keeps the key"
        );
    }

    #[test]
    fn undecodable_values_halt_the_table() {
        let columns = [col("n", false, Decode::Numeric)];
        assert_eq!(
            PgStream::row(&columns, vec![text("NaN")], false).unwrap(),
            Err(HaltReason::SchemaMismatch {
                column: "n".into(),
                detail: "NaN can't be stored in a decimal column".into()
            })
        );
        assert_eq!(
            PgStream::row(&columns, vec![text(&"9".repeat(40))], false).unwrap(),
            Err(HaltReason::NumericOverflow { column: "n".into() })
        );
        let latin1 = Datum::Text(bytes::Bytes::from_static(&[0xe9]));
        assert!(matches!(
            PgStream::row(&[col("t", false, Decode::Text)], vec![latin1], false).unwrap(),
            Err(HaltReason::SchemaMismatch { .. })
        ));
    }

    #[test]
    fn a_clamped_identifier_halts_the_table() {
        let ts = || Decode::Timestamp { with_tz: false };
        let far = || vec![text("294250-01-01 00:00:00")];
        assert_eq!(
            PgStream::row(&[col("k", true, ts())], far(), false).unwrap(),
            Err(HaltReason::SchemaMismatch {
                column: "k".into(),
                detail: value::CLAMPED_KEY.into()
            })
        );
        let clamped = ColumnValue::Timestamp {
            micros: i64::MAX,
            with_tz: false,
        };
        assert_eq!(
            PgStream::row(&[col("v", false, ts())], far(), false).unwrap(),
            Ok(Row(vec![("v".into(), clamped.clone())])),
            "another column clamps (Q-M5-1)"
        );
        assert_eq!(
            PgStream::row(&[col("k", true, ts())], vec![text("infinity")], false).unwrap(),
            Ok(Row(vec![("k".into(), clamped)])),
            "infinity keys a row"
        );
    }

    #[test]
    fn a_raw_char_byte_decodes() {
        // PostgreSQL 14 sends "char" 0xC3 as the byte itself (measured).
        let raw = || vec![Datum::Text(bytes::Bytes::from_static(&[0xc3]))];
        assert_eq!(
            PgStream::row(&[col("c", false, Decode::Char)], raw(), false).unwrap(),
            Ok(Row(vec![("c".into(), ColumnValue::Int16(195))]))
        );
        let wider = Decode::Convert {
            from: Box::new(Decode::Char),
            to: ColumnValueType::Int64,
        };
        assert_eq!(
            PgStream::row(&[col("c", false, wider)], raw(), false).unwrap(),
            Ok(Row(vec![("c".into(), ColumnValue::Int64(195))]))
        );
    }

    #[test]
    fn a_tuple_of_the_wrong_width_is_a_protocol_error() {
        let e = PgStream::row(&[col("a", false, Decode::Text)], vec![], false).unwrap_err();
        assert!(matches!(e, SourceError::Permanent(m) if m.contains("a tuple of 0 columns")));
    }

    #[test]
    fn commit_times_move_to_the_unix_epoch() {
        // 2000-01-01 00:00:00 UTC.
        assert_eq!(PG_EPOCH_MICROS, 946_684_800 * 1_000_000);
    }
}
