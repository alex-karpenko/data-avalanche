//! A scripted source (roadmap M6a): an in-memory database with a write-ahead log, a replication
//! slot and MVCC visibility, behind the `SourceConnector` contract, so pipeline tests run the
//! whole worker without PostgreSQL. Positions are PostgreSQL LSNs: like pgoutput, a change
//! carries its commit record's start and the `Commit` the record's end, 8 bytes on, which is what
//! a stream acknowledges and resumes from.
//!
//! - Tests commit transactions ([`FakeTxn`]): the rows change and the log grows; an open stream
//!   delivers them. [`FakeSource::commit_stalled`] commits one that the stream delivers but a
//!   chunk doesn't see until [`FakeSource::release`], like a synchronous commit waiting for its
//!   standby (DA-SNAP-9), and a fetch of rows that must show it fails until then (DA-SRC-59);
//!   [`FakeSource::open_writer`] is a transaction still running.
//! - The slot follows `Postgres_Slot…` §1 in short: a first start creates it, a checkpoint the slot
//!   is past (or a lost slot) recreates it, and `acknowledge` moves it.
//! - [`FakeSource::alter`] changes a table's schema: the stream signals it before the table's next
//!   change, `augment` diffs by column name and `rescan` reports it. Like PostgreSQL's, `augment`
//!   keeps to the columns a `Columns` hint names, so a catalog ahead of the hint adds nothing.
//!   [`FakeSource::after_next_rescan`] acts between a rescan and the position read after it.
//! - [`FakeSource::outside_config`] keeps a table in the catalog that the config doesn't include.
//! - [`FakeSource::fail`] makes the next call of one method fail; [`FakeSource::hold_reads`]
//!   holds chunk reads after they took their snapshot, so a test can commit while one is out.
//!   [`FakeSource::share_connection`] makes chunk reads and other calls wait on each other, as
//!   they do on PostgreSQL's one catalog client. [`FakeSource::hold_stream`] holds the streams
//!   while the log grows, so the source's position runs ahead of what they delivered.
//!   [`FakeSource::flood_stream`] makes the streams always ready, like a replication channel
//!   with a backlog.
//! - [`FakeSource::replaying`] makes it a log source (a Kafka topic per table, D-M21a.2): its
//!   snapshot replays each table's logged changes from the log's start up to where the stream
//!   opens ([`SourceConnector::open_replaying`]), in chunks whose cursor counts the table's
//!   events, then an empty last chunk. It reads no keyset chunk and no row back by key (both
//!   refused, `Permanent`). [`FakeSource::load`]ed rows aren't in the log, so a replay doesn't
//!   see them.
//!
//! Keys are integer or text identifier columns. The fake trusts its tests: a change of a key a
//! stalled transaction holds, or a key that isn't an integer or text, panics.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use data_avalanche_core::position::Lsn;
use data_avalanche_core::{
    CdcEvent, ChangeStream, Checkpoint, Chunk, ChunkVisibility, ColumnSchema, ColumnValue,
    HaltReason, HaltedTables, InFlightTxn, KeysetCursor, Op, Preflight, Prepared, Replay,
    ReplayChunk, RescanReport, ResolvedTables, RetainedLog, Row, SchemaChange, SchemaDelta,
    SchemaHint, ServerIdentity, SnapshotRead, SnapshotReason, SourceCapabilities, SourceConnector,
    SourceDetail, SourceError, SourceOrigin, SourcePosition, SourceSeq, StartPlan, StreamItem,
    TableRef, TableSchema, TransactionBoundary, XidSnapshot, identifier_values,
};
use tokio::sync::Notify;

/// The method a [`FakeSource::fail`] fault fires in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Preflight,
    ResolveTables,
    DescribeTables,
    Prepare,
    ResetPosition,
    Retained,
    /// `detail`.
    Detail,
    CurrentPosition,
    InFlight,
    RowEstimates,
    ReadChunk,
    FetchRows,
    OpenStream,
    /// A stream's `next`, after the items it has already queued.
    Next,
    /// `end_other_reader`.
    EndOtherReader,
    Augment,
    Rescan,
    AddedTables,
    /// `teardown`.
    Teardown,
}

/// One change of a [`FakeTxn`].
#[derive(Debug, Clone)]
enum FakeOp {
    Insert(TableRef, Row),
    /// The after-image; a [`ColumnValue::Unchanged`] keeps the stored value (unchanged TOAST).
    Update(TableRef, Row),
    /// A key change: the old key, then the new row.
    Move(TableRef, Row, Row),
    Delete(TableRef, Row),
    Truncate(Vec<TableRef>),
}

/// A source transaction, built change by change.
#[derive(Debug, Clone, Default)]
pub struct FakeTxn {
    ops: Vec<FakeOp>,
    /// The `_seq` its commit reports ([`Self::commit_seq`]).
    commit_seq: Option<SourceSeq>,
}

impl FakeTxn {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(mut self, table: &TableRef, row: Row) -> Self {
        self.ops.push(FakeOp::Insert(table.clone(), row));
        self
    }

    /// Updates the row with `row`'s key; a [`ColumnValue::Unchanged`] in it keeps the stored
    /// value and is streamed as unchanged. Streamed without a before-image, as PostgreSQL sends it
    /// under REPLICA IDENTITY DEFAULT.
    pub fn update(mut self, table: &TableRef, row: Row) -> Self {
        self.ops.push(FakeOp::Update(table.clone(), row));
        self
    }

    /// Moves the row with key `old` to `row`'s key (a PK-changing UPDATE), streamed with `old` as
    /// its before-image. A [`ColumnValue::Unchanged`] in `row` keeps the stored value, as in
    /// [`Self::update`].
    pub fn update_key(mut self, table: &TableRef, old: Row, row: Row) -> Self {
        self.ops.push(FakeOp::Move(table.clone(), old, row));
        self
    }

    /// Deletes the row with key `key` (its identifier columns).
    pub fn delete(mut self, table: &TableRef, key: Row) -> Self {
        self.ops.push(FakeOp::Delete(table.clone(), key));
        self
    }

    pub fn truncate(mut self, tables: &[TableRef]) -> Self {
        self.ops.push(FakeOp::Truncate(tables.to_vec()));
        self
    }

    /// The `_seq` the transaction's commit reports (`TransactionBoundary::commit_seq`), as a
    /// MySQL or MariaDB source reports its commit's place in the binlog; none by default.
    pub fn commit_seq(mut self, seq: SourceSeq) -> Self {
        self.commit_seq = Some(seq);
        self
    }
}

/// What an UPDATE stores: `row`, a value it leaves unchanged taken from the `stored` row.
fn merged(row: &Row, stored: Option<&Row>) -> Row {
    let value = |name: &str, v: &ColumnValue| match v {
        ColumnValue::Unchanged => stored
            .and_then(|s| s.get(name).cloned())
            .unwrap_or(ColumnValue::Null),
        v => v.clone(),
    };
    Row(row
        .0
        .iter()
        .map(|(name, v)| (name.clone(), value(name, v)))
        .collect())
}

/// A key in identifier order, for sorting chunks.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum KeyPart {
    Int(i64),
    Text(String),
}

type Key = Vec<KeyPart>;

fn key_of(schema: &TableSchema, row: &Row) -> Key {
    let key = identifier_values(schema, row)
        .unwrap_or_else(|| panic!("{}: a row without its key: {row:?}", schema.table()));
    key.0
        .iter()
        .map(|(_, v)| match v {
            ColumnValue::Int16(i) => KeyPart::Int(i64::from(*i)),
            ColumnValue::Int32(i) => KeyPart::Int(i64::from(*i)),
            ColumnValue::Int64(i) => KeyPart::Int(*i),
            ColumnValue::Text(s) => KeyPart::Text(s.clone()),
            other => panic!("the fake source keys on integers and text, not {other:?}"),
        })
        .collect()
}

/// One logged change: what the stream sends, and the table's columns when it was written.
#[derive(Debug, Clone)]
enum WalChange {
    Change {
        event: CdcEvent,
        columns: Vec<ColumnSchema>,
    },
    Truncate(Vec<TableRef>, SourceSeq),
}

#[derive(Debug, Clone)]
enum WalEntry {
    Txn {
        xid: u64,
        ts: i64,
        changes: Vec<WalChange>,
        /// The commit record's start: the transaction's identity, its changes' `source_pos`.
        commit_lsn: Lsn,
        commit: Lsn,
        commit_seq: Option<SourceSeq>,
    },
    KeepAlive(Lsn),
}

impl WalEntry {
    fn end(&self) -> Lsn {
        match self {
            Self::Txn { commit, .. } | Self::KeepAlive(commit) => *commit,
        }
    }
}

/// A chunk read holding its rows on the shared connection ([`FakeSource::share_connection`]),
/// until it is dropped.
struct HalfRead<'a>(&'a FakeSource);

impl<'a> HalfRead<'a> {
    fn new(source: &'a FakeSource) -> Self {
        source.db().half_read += 1;
        Self(source)
    }
}

impl Drop for HalfRead<'_> {
    fn drop(&mut self) {
        self.0.db().half_read -= 1;
        self.0.wake.notify_waiters();
    }
}

/// A call waiting on the shared connection ([`FakeSource::share_connection`]), until it is
/// dropped: a call cancelled mid-wait stops waiting too.
struct Waiting<'a>(&'a FakeSource);

impl<'a> Waiting<'a> {
    fn new(source: &'a FakeSource) -> Self {
        source.db().waiting += 1;
        source.wake.notify_waiters();
        Self(source)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.db().waiting -= 1;
    }
}

/// A test's action, run once inside a source call.
struct Action(Box<dyn FnOnce(&FakeSource) + Send>);

impl std::fmt::Debug for Action {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Action")
    }
}

#[derive(Debug)]
struct Db {
    catalog: BTreeMap<TableRef, TableSchema>,
    /// [`FakeSource::set_origin`].
    origin: Option<SourceOrigin>,
    /// [`FakeSource::outside_config`].
    unconfigured: BTreeSet<TableRef>,
    /// [`FakeSource::look_for_tables`].
    looks: bool,
    /// `added_tables` calls made, and [`FakeSource::hold_looks`].
    look_calls: usize,
    hold_looks: bool,
    next_source_id: u64,
    rows: BTreeMap<TableRef, BTreeMap<Key, Row>>,
    /// Stalled transactions: the rows they changed, as they were before (`None`: absent).
    stalled: BTreeMap<u64, Vec<(TableRef, Key, Option<Row>)>>,
    /// Transactions still running, with the tables they write.
    open: BTreeMap<u64, Vec<TableRef>>,
    wal: Vec<WalEntry>,
    wal_end: Lsn,
    next_xid: u64,
    next_ts: i64,
    slot: Option<Lsn>,
    slot_lost: bool,
    added: Vec<TableRef>,
    retained: Option<Option<u64>>,
    /// [`FakeSource::set_behind`].
    behind: Option<Duration>,
    /// What `detail` reports (by default, nothing).
    detail: Option<SourceDetail>,
    /// [`FakeSource::detach_stream`].
    detached: bool,
    /// [`FakeSource::stall_retained`].
    retained_stalled: bool,
    faults: Vec<(Method, SourceError)>,
    panics: Vec<Method>,
    hold_reads: bool,
    hold_stream: bool,
    /// [`FakeSource::flood_stream`].
    flood: bool,
    /// [`FakeSource::share_connection`]: on, the chunk reads holding their rows, and the calls
    /// waiting on the connection.
    shared: bool,
    half_read: usize,
    waiting: usize,
    after_rescan: Option<Action>,
    acknowledged: Vec<SourcePosition>,
    opened: Vec<Checkpoint>,
    /// [`FakeSource::set_server`].
    server: Option<ServerIdentity>,
    /// [`FakeSource::gtid_dialect`].
    gtid: bool,
    /// [`FakeSource::halt_on_source_change`].
    source_change_halts: bool,
    /// [`FakeSource::promote_following`]: the slot followed the last server change.
    followed: bool,
    /// Set by `prepare_marked` for the `prepare` it calls: the stream continues on this server.
    continuing: bool,
    reads: BTreeMap<TableRef, usize>,
    rescans: usize,
    rescan_warnings: Vec<String>,
    in_flights: usize,
    readers_ended: usize,
    reconfigures: usize,
    teardowns: usize,
    /// Streams closed (`close`) so far.
    closes: usize,
    /// Whether a stream's `close` never returns.
    hang_close: bool,
    fetches: BTreeMap<TableRef, usize>,
    prepares: Vec<Option<Checkpoint>>,
    /// What each `prepare_marked` was told the lake's highest marker is.
    marks: Vec<Option<SourcePosition>>,
    /// The halted tables each `prepare_marked` was told.
    halted: Vec<HaltedTables>,
    /// [`FakeSource::resume_at`].
    resume_at: Option<SourcePosition>,
    /// [`FakeSource::lose_at_prepare`].
    lost_at_prepare: bool,
    /// Column names compare without case, as MySQL's do (DA-SRC-25).
    fold: bool,
    /// [`FakeSource::set_row_estimates`].
    estimates: BTreeMap<TableRef, u64>,
    /// [`FakeSource::replaying`].
    capabilities: SourceCapabilities,
    /// What each `open_replaying` with replays was asked.
    replays: Vec<Vec<Replay>>,
    /// The tables each stream was opened to read live, in order.
    opened_tables: Vec<Vec<TableRef>>,
    /// [`FakeSource::interleave_live_first`].
    interleave_live: bool,
    /// [`FakeSource::inject_item`].
    injected: Vec<(usize, StreamItem)>,
}

/// The scripted source. Cloning shares the database.
#[derive(Debug, Clone)]
pub struct FakeSource {
    db: Arc<Mutex<Db>>,
    /// Wakes open streams when the log grows, and held reads.
    wake: Arc<Notify>,
}

/// The fake's server UUID in [`FakeSource::gtid_dialect`].
const GTID_UUID: &str = "00000000-0000-0000-0000-000000000001";

/// `l` as a position of the source's dialect: PostgreSQL's LSN, or (with `gtid`) the GTID set
/// `uuid:1-l`, which orders and covers as the LSN does.
fn place(gtid: bool, l: Lsn) -> SourcePosition {
    if gtid {
        let set = format!("{GTID_UUID}:1-{}", l.0.max(1))
            .parse()
            .expect("a GTID set");
        SourcePosition::MySqlGtid(set)
    } else {
        SourcePosition::Pg(l)
    }
}

fn lsn(p: &SourcePosition) -> Lsn {
    match p {
        SourcePosition::Pg(l) => *l,
        SourcePosition::MySqlGtid(set) => {
            let text = set.to_string();
            let top = text.rsplit(['-', ':']).next().expect("a number");
            Lsn(top.parse().expect("a transaction number"))
        }
        other => panic!("the fake source speaks PostgreSQL positions, not {other}"),
    }
}

impl FakeSource {
    /// A database holding `tables`, empty, with its log at `0/100`.
    pub fn new(tables: Vec<TableSchema>) -> Self {
        let mut db = Db {
            catalog: BTreeMap::new(),
            origin: None,
            unconfigured: BTreeSet::new(),
            looks: false,
            look_calls: 0,
            hold_looks: false,
            next_source_id: 1000,
            rows: BTreeMap::new(),
            stalled: BTreeMap::new(),
            open: BTreeMap::new(),
            wal: vec![],
            wal_end: Lsn(0x100),
            next_xid: 700,
            next_ts: 1_700_000_000_000_000,
            slot: None,
            slot_lost: false,
            added: vec![],
            retained: None,
            behind: None,
            detail: None,
            detached: false,
            retained_stalled: false,
            faults: vec![],
            panics: vec![],
            hold_reads: false,
            hold_stream: false,
            flood: false,
            shared: false,
            half_read: 0,
            waiting: 0,
            after_rescan: None,
            acknowledged: vec![],
            opened: vec![],
            server: None,
            gtid: false,
            source_change_halts: false,
            followed: false,
            continuing: false,
            reads: BTreeMap::new(),
            rescans: 0,
            rescan_warnings: Vec::new(),
            in_flights: 0,
            readers_ended: 0,
            reconfigures: 0,
            teardowns: 0,
            closes: 0,
            hang_close: false,
            fetches: BTreeMap::new(),
            prepares: vec![],
            marks: vec![],
            halted: vec![],
            resume_at: None,
            lost_at_prepare: false,
            fold: false,
            estimates: BTreeMap::new(),
            capabilities: SourceCapabilities {
                snapshot: SnapshotRead::Keyset,
                fetch_rows: true,
                unchanged_values: true,
            },
            replays: vec![],
            opened_tables: vec![],
            interleave_live: false,
            injected: vec![],
        };
        for t in tables {
            db.create(t);
        }
        Self {
            db: Arc::new(Mutex::new(db)),
            wake: Arc::new(Notify::new()),
        }
    }

    /// The stream `open_stream` opens.
    fn stream(&self, from: &Checkpoint, tables: &[TableSchema]) -> Result<FakeStream, SourceError> {
        self.take_fault(Method::OpenStream)?;
        {
            let mut db = self.db();
            db.source_change(from, false)?;
            db.opened.push(from.clone());
            db.opened_tables
                .push(tables.iter().map(|t| t.table().clone()).collect());
        }
        Ok(FakeStream {
            source: self.clone(),
            gtid: self.db().gtid,
            after: lsn(&from.position),
            next_entry: 0,
            pending: VecDeque::new(),
            known: tables
                .iter()
                .map(|t| (t.table().clone(), shape(t.columns(), false)))
                .collect(),
        })
    }

    /// `chunks` with the injected items placed at their indices.
    fn splice(&self, chunks: Vec<StreamItem>) -> Vec<StreamItem> {
        let injected = self.db().injected.clone();
        let mut out = chunks;
        // Later indices first, so an earlier insertion doesn't move a later one; equal indices
        // keep their order.
        let mut order: Vec<usize> = (0..injected.len()).collect();
        order.sort_by_key(|&i| (std::cmp::Reverse(injected[i].0), std::cmp::Reverse(i)));
        for i in order {
            let (at, item) = injected[i].clone();
            out.insert(at.min(out.len()), item);
        }
        out
    }

    fn db(&self) -> MutexGuard<'_, Db> {
        self.db
            .lock()
            .expect("no test panics while holding the lock")
    }

    /// A log source from now on: snapshots replay the log, rows can't be read back by key.
    pub fn replaying(&self) {
        self.db().capabilities = SourceCapabilities {
            snapshot: SnapshotRead::Replay,
            fetch_rows: false,
            unchanged_values: true,
        };
    }

    /// The replays each stream opened with, in order (only those that had some).
    pub fn replays(&self) -> Vec<Vec<Replay>> {
        self.db().replays.clone()
    }

    /// The tables each stream was opened to read live (`open_stream`'s and `open_replaying`'s
    /// `tables`), in order.
    pub fn opened_tables(&self) -> Vec<Vec<TableRef>> {
        self.db().opened_tables.clone()
    }

    /// A misbehaving log source: a replaying stream delivers the log's first transaction, a live
    /// one, before its replay chunks. For testing the session's refusal of a live change of a
    /// table before its replay's last chunk.
    pub fn interleave_live_first(&self) {
        self.db().interleave_live = true;
    }

    /// A misbehaving or interleaving source: every stream a session opens from now on delivers
    /// `item` after its first `at` replay chunks (`usize::MAX`: after them all; a stream without
    /// replays: first). Several at one index keep their order.
    pub fn inject_item(&self, at: usize, item: StreamItem) {
        self.db().injected.push((at, item));
    }

    /// Rows present before the pipeline starts: in the table, not in the log.
    pub fn load(&self, table: &TableRef, rows: Vec<Row>) {
        let mut db = self.db();
        let schema = db.schema(table);
        for row in rows {
            let key = key_of(&schema, &row);
            db.rows.get_mut(table).expect("a table").insert(key, row);
        }
    }

    /// Deletes `key`'s row from `table` without logging the change: a row deleted while the
    /// pipeline didn't stream the table.
    pub fn forget(&self, table: &TableRef, key: &Row) {
        let mut db = self.db();
        let schema = db.schema(table);
        let key = key_of(&schema, key);
        db.rows.get_mut(table).expect("a table").remove(&key);
    }

    /// The schema the catalog has for `table` now, with its source id.
    pub fn schema(&self, table: &TableRef) -> TableSchema {
        self.db().schema(table)
    }

    /// Commits `txn`: the rows change and the stream delivers it. Returns its xid.
    pub fn commit(&self, txn: FakeTxn) -> u64 {
        let xid = self.db().commit(None, txn, false);
        self.wake.notify_waiters();
        xid
    }

    /// Commits `txn` into the log, but chunks don't see it until [`Self::release`]: a synchronous
    /// commit waiting for its standby.
    pub fn commit_stalled(&self, txn: FakeTxn) -> u64 {
        let xid = self.db().commit(None, txn, true);
        self.wake.notify_waiters();
        xid
    }

    /// The stalled transaction becomes visible.
    pub fn release(&self, xid: u64) {
        self.db()
            .stalled
            .remove(&xid)
            .expect("a stalled transaction");
    }

    /// A transaction that is running and writes `tables`: in flight, invisible, not in the log.
    pub fn open_writer(&self, tables: &[TableRef]) -> u64 {
        let mut db = self.db();
        let xid = db.next_xid;
        db.next_xid += 1;
        db.open.insert(xid, tables.to_vec());
        xid
    }

    /// The running transaction `xid` commits `txn`.
    pub fn commit_writer(&self, xid: u64, txn: FakeTxn) {
        let mut db = self.db();
        db.open.remove(&xid).expect("an open writer");
        db.commit(Some(xid), txn, false);
        drop(db);
        self.wake.notify_waiters();
    }

    /// The running transaction `xid` rolls back.
    pub fn abort_writer(&self, xid: u64) {
        self.db().open.remove(&xid).expect("an open writer");
    }

    /// A keep-alive at the log's end.
    pub fn keepalive(&self) {
        let mut db = self.db();
        db.wal_end = Lsn(db.wal_end.0 + 0x10);
        let at = db.wal_end;
        db.wal.push(WalEntry::KeepAlive(at));
        drop(db);
        self.wake.notify_waiters();
    }

    /// Column names compare without case from now on, as MySQL's do
    /// ([`SourceConnector::column_names_fold`]).
    pub fn fold_column_names(&self) {
        self.db().fold = true;
    }

    /// Changes `table`'s schema in the catalog. Stored rows lose dropped columns and read NULL in
    /// added ones. Keeps the source id.
    pub fn alter(&self, table: &TableRef, schema: TableSchema) {
        let mut db = self.db();
        let id = db.schema(table).source_id().expect("an id");
        let schema = schema.with_source_id(id);
        for row in db.rows.get_mut(table).expect("a table").values_mut() {
            *row = Row(schema
                .columns()
                .iter()
                .map(|c| {
                    let v = row.get(&c.name).cloned().unwrap_or(ColumnValue::Null);
                    (c.name.clone(), v)
                })
                .collect());
        }
        db.catalog.insert(table.clone(), schema);
    }

    /// `table` stays in the catalog, but the config doesn't include it: `resolve_tables` leaves
    /// it out, `describe_tables` finds it.
    pub fn outside_config(&self, table: &TableRef) {
        self.db().unconfigured.insert(table.clone());
    }

    /// Undoes [`FakeSource::outside_config`]: the config includes the table again.
    pub fn inside_config(&self, table: &TableRef) {
        self.db().unconfigured.remove(table);
    }

    /// `added_tables` names the catalog's tables the last start didn't resolve, as a Kafka
    /// source does; without this it names none, as a database does.
    pub fn look_for_tables(&self) {
        self.db().looks = true;
    }

    /// `added_tables` calls wait, before they read the catalog, until [`Self::release_looks`].
    pub fn hold_looks(&self) {
        self.db().hold_looks = true;
    }

    pub fn release_looks(&self) {
        self.db().hold_looks = false;
        self.wake.notify_waiters();
    }

    /// `added_tables` calls made so far, a held one included.
    pub fn looks(&self) -> usize {
        self.db().look_calls
    }

    /// Drops `table` from the catalog (it streams nothing more).
    pub fn drop_table(&self, table: &TableRef) {
        let mut db = self.db();
        db.catalog.remove(table);
        db.rows.remove(table);
    }

    /// Creates `schema`'s table (again): a new source id.
    pub fn create_table(&self, schema: TableSchema) {
        self.db().create(schema);
    }

    /// The source loses the slot's position: the next stream fails with `PositionUnreachable`,
    /// and the next `prepare` recreates the slot.
    pub fn lose_slot(&self) {
        self.db().slot_lost = true;
        self.wake.notify_waiters();
    }

    /// A failover to a replica whose WAL ends at `wal_end`, behind the old server's: the WAL past
    /// it is gone, the slot didn't come over, and `server` answers from now on (see
    /// [`Self::set_server`] for what a checkpoint read on the old one meets).
    pub fn fail_over(&self, server: ServerIdentity, wal_end: Lsn) {
        let mut db = self.db();
        db.wal.retain(|e| e.end() <= wal_end);
        db.wal_end = wal_end;
        db.slot = None;
        db.server = Some(server);
        db.followed = false;
    }

    /// A promotion the pipeline's slot followed (DA-SRC-33): `server` answers from now on, with
    /// the WAL and the slot as they were. A start told a marker the slot has confirmed
    /// ([`SourceConnector::prepare_marked`]) resumes there, as the PostgreSQL source does.
    pub fn promote_following(&self, server: ServerIdentity) {
        let mut db = self.db();
        db.server = Some(server);
        db.followed = true;
    }

    /// From now on a source change halts, as `source_change_action: error` does
    /// (`WAL_SOURCE_CHANGED`), instead of `re_snapshot`'s recovery.
    pub fn halt_on_source_change(&self) {
        self.db().source_change_halts = true;
    }

    /// The tables the next resuming `prepare` reports in `Prepared::added`.
    pub fn report_added(&self, tables: &[TableRef]) {
        self.db().added = tables.to_vec();
    }

    /// The rows `row_estimates` reports for these tables from now on (by default, none).
    pub fn set_row_estimates(&self, estimates: BTreeMap<TableRef, u64>) {
        self.db().estimates = estimates;
    }

    /// The bytes `retained` reports from now on (by default, the log from the slot to its end).
    pub fn set_retained(&self, bytes: Option<u64>) {
        self.db().retained = Some(bytes);
    }

    /// How far behind `retained` says the stream reads from now on (by default, it doesn't say).
    pub fn set_behind(&self, behind: Option<Duration>) {
        self.db().behind = behind;
    }

    /// What `detail` reports from now on (by default, nothing).
    pub fn set_detail(&self, detail: Option<SourceDetail>) {
        self.db().detail = detail;
    }

    /// `retained` reports that no stream reads the slot, whatever the open streams do: a stream
    /// the source dropped without the client hearing of it (DA-SRC-16).
    pub fn detach_stream(&self) {
        self.db().detached = true;
    }

    /// `retained` calls wait forever from now on: a source that accepts and never answers.
    pub fn stall_retained(&self) {
        self.db().retained_stalled = true;
    }

    /// The next call of `method` fails with `error`.
    pub fn fail(&self, method: Method, error: SourceError) {
        self.db().faults.push((method, error));
        self.wake.notify_waiters();
    }

    /// The next call of `method` panics.
    pub fn panic_in(&self, method: Method) {
        self.db().panics.push(method);
    }

    /// Chunk reads wait, after taking their snapshot, until [`Self::release_reads`].
    pub fn hold_reads(&self) {
        self.db().hold_reads = true;
    }

    /// Chunk reads, `retained` and `in_flight` share one connection from now on, as they do
    /// on PostgreSQL's catalog client, whose response channel holds one message: a read that has
    /// its rows hands them back only while one of those calls waits on the connection, and the
    /// call waits until no read is half done. A caller that awaits such a call without polling
    /// its reads deadlocks.
    pub fn share_connection(&self) {
        self.db().shared = true;
    }

    /// A call waits on the shared connection until no chunk read is half done.
    async fn connection(&self) {
        if !self.db().shared {
            return;
        }
        let _waiting = Waiting::new(self);
        loop {
            let done = self.wake.notified();
            if self.db().half_read == 0 {
                break;
            }
            done.await;
        }
    }

    /// The warnings every `rescan` reports (a source's note beside its halts).
    pub fn set_rescan_warnings(&self, warnings: Vec<String>) {
        self.db().rescan_warnings = warnings;
    }

    /// Runs `f` once, inside the next `rescan`, after it has read the catalog: a change made
    /// between a rescan and the position read after it.
    pub fn after_next_rescan(&self, f: impl FnOnce(&FakeSource) + Send + 'static) {
        self.db().after_rescan = Some(Action(Box::new(f)));
    }

    pub fn release_reads(&self) {
        self.db().hold_reads = false;
        self.wake.notify_waiters();
    }

    /// Open streams deliver nothing until [`Self::release_stream`], while commits and keep-alives
    /// still move the log's end: `current_position` runs ahead of the streams. An armed
    /// `Method::Next` fault waits too, as a lagging stream raises nothing.
    pub fn hold_stream(&self) {
        self.db().hold_stream = true;
    }

    pub fn release_stream(&self) {
        self.db().hold_stream = false;
        self.wake.notify_waiters();
    }

    /// Open streams never wait from now on: with nothing else to deliver, `next` returns a
    /// keep-alive at the log's end. Each `next` first spends a unit of the task's cooperative
    /// budget, as a read of a tokio channel does, so the reading task yields only once the budget
    /// is spent, and its stream is ready again whenever it is polled: a source with a backlog
    /// (PostgreSQL's read-ahead channel, full).
    pub fn flood_stream(&self) {
        self.db().flood = true;
        self.wake.notify_waiters();
    }

    /// Every position acknowledged so far, in order.
    pub fn acknowledged(&self) -> Vec<SourcePosition> {
        self.db().acknowledged.clone()
    }

    /// Where each stream was opened, in order.
    pub fn opened(&self) -> Vec<SourcePosition> {
        self.db()
            .opened
            .iter()
            .map(|c| c.position.clone())
            .collect()
    }

    /// The checkpoint each stream was opened at, with its server, in order.
    pub fn opened_at(&self) -> Vec<Checkpoint> {
        self.db().opened.clone()
    }

    /// What each start's `prepare_marked` was told the lake's highest marker is (DA-SRC-33).
    pub fn marks(&self) -> Vec<Option<SourcePosition>> {
        self.db().marks.clone()
    }

    /// The halted tables each start's `prepare_marked` was told.
    pub fn halted_told(&self) -> Vec<HaltedTables> {
        self.db().halted.clone()
    }

    /// The position the next resuming `prepare` reports in `Prepared::resume_at`.
    pub fn resume_at(&self, at: SourcePosition) {
        self.db().resume_at = Some(at);
    }

    /// The next `prepare` finds the checkpoint's position lost and recovers, though the open
    /// stream never met the loss ([`Self::lose_slot`] fails the stream).
    pub fn lose_at_prepare(&self) {
        self.db().lost_at_prepare = true;
    }

    /// The checkpoint's position each `prepare` was called with.
    pub fn prepares(&self) -> Vec<Option<SourcePosition>> {
        self.db()
            .prepares
            .iter()
            .map(|c| c.as_ref().map(|c| c.position.clone()))
            .collect()
    }

    /// The checkpoint each `prepare` was called with, with its server.
    pub fn prepared_at(&self) -> Vec<Option<Checkpoint>> {
        self.db().prepares.clone()
    }

    /// The server `prepare` and `reset_position` report from now on (`None`, the default: none).
    /// Changing it is a failover: the source answers from another server. A PostgreSQL server
    /// ([`ServerIdentity::Postgres`]) is checked as the PostgreSQL source checks it (DA-SRC-20): a
    /// checkpoint read on another one is a source change at every `prepare` (planned
    /// [`SnapshotReason::SourceChanged`]), `open_stream` and `reset_position` (refused with
    /// [`SourceError::SourceChanged`]), or a `WAL_SOURCE_CHANGED` halt after
    /// [`Self::halt_on_source_change`]. A MySQL server is a GTID-mode one: its checkpoints are
    /// carried across servers.
    pub fn set_server(&self, server: Option<ServerIdentity>) {
        let mut db = self.db();
        db.server = server;
        db.followed = false;
    }

    /// The origin the preflight reports from now on (`None`, the default: none).
    pub fn set_origin(&self, origin: Option<SourceOrigin>) {
        self.db().origin = origin;
    }

    /// Chunk reads of `table` so far.
    pub fn reads(&self, table: &TableRef) -> usize {
        self.db().reads.get(table).copied().unwrap_or(0)
    }

    /// `rescan` calls so far, failed ones included.
    pub fn rescans(&self) -> usize {
        self.db().rescans
    }

    /// `in_flight` calls that answered so far.
    pub fn in_flights(&self) -> usize {
        self.db().in_flights
    }

    /// `end_other_reader` calls that ended a reader: each takes away the busy-slot failures
    /// queued for `open_stream`.
    pub fn readers_ended(&self) -> usize {
        self.db().readers_ended
    }

    /// `reconfigure` calls so far: a reload's settings handed to the running source.
    pub fn reconfigures(&self) -> usize {
        self.db().reconfigures
    }

    /// `teardown` calls so far: a removed pipeline's cleanup.
    pub fn teardowns(&self) -> usize {
        self.db().teardowns
    }

    /// The streams closed so far (`ChangeStream::close`): a stream dropped unclosed isn't one.
    pub fn closes(&self) -> usize {
        self.db().closes
    }

    /// Makes every stream's `close` pend forever, as a client whose shutdown is stuck. The
    /// close still counts in `closes` once it is entered.
    pub fn hang_close(&self) {
        self.db().hang_close = true;
    }

    /// `fetch_rows` calls for `table` so far, failed ones included.
    pub fn fetches(&self, table: &TableRef) -> usize {
        self.db().fetches.get(table).copied().unwrap_or(0)
    }

    /// The slot's confirmed position; `None` without a slot.
    pub fn slot(&self) -> Option<SourcePosition> {
        let db = self.db();
        db.slot.map(|l| place(db.gtid, l))
    }

    /// From now on the source speaks MySQL GTID positions (`uuid:1-n`, ordered as the LSN `n`)
    /// instead of PostgreSQL LSNs: its checkpoints, stream items and chunks' frontiers. Call it
    /// before the first start.
    pub fn gtid_dialect(&self) {
        self.db().gtid = true;
    }

    /// The log's end.
    pub fn wal_end(&self) -> SourcePosition {
        let db = self.db();
        place(db.gtid, db.wal_end)
    }

    /// `table`'s visible rows in key order.
    pub fn rows(&self, table: &TableRef) -> Vec<Row> {
        self.db().visible(table).into_values().collect()
    }

    fn take_fault(&self, method: Method) -> Result<(), SourceError> {
        let mut db = self.db();
        if let Some(i) = db.panics.iter().position(|m| *m == method) {
            db.panics.remove(i);
            drop(db);
            panic!("{method:?} panicked");
        }
        match db.faults.iter().position(|(m, _)| *m == method) {
            Some(i) => Err(db.faults.remove(i).1),
            None => Ok(()),
        }
    }
}

impl Db {
    /// `r`'s chunks: the table's logged row changes up to `to`, after its cursor (the number of
    /// its events already replayed), `r.limit` at a time, then an empty last chunk.
    fn replay(&self, r: &Replay, to: Lsn) -> Vec<ReplayChunk> {
        let table = r.schema.table();
        let skip: usize = r
            .after
            .as_deref()
            .map_or(0, |c| c.parse().expect("the fake's replay cursor"));
        let events: Vec<CdcEvent> = self
            .wal
            .iter()
            .filter(|e| e.end() <= to)
            .flat_map(|e| match e {
                WalEntry::Txn { changes, .. } => changes.as_slice(),
                WalEntry::KeepAlive(_) => &[],
            })
            .filter_map(|c| match c {
                WalChange::Change { event, .. } if event.table == *table => Some(event.clone()),
                _ => None,
            })
            .skip(skip)
            .collect();
        let limit = r.limit.max(1);
        let mut chunks: Vec<ReplayChunk> = events
            .chunks(limit)
            .enumerate()
            .map(|(i, c)| ReplayChunk {
                table: table.clone(),
                events: c.to_vec(),
                next: Some((skip + i * limit + c.len()).to_string()),
            })
            .collect();
        chunks.push(ReplayChunk {
            table: table.clone(),
            events: vec![],
            next: None,
        });
        chunks
    }

    /// The PostgreSQL source's server check (DA-SRC-20) of a checkpoint `at`, read on another
    /// server: a halt after [`FakeSource::halt_on_source_change`]; otherwise at a start
    /// (`at_start`) `Ok(true)`, a source-change start, and at a reconnect `SourceChanged`. A
    /// reconnect to a later timeline of the checkpoint's system (a promoted standby) is
    /// `SourceChanged` either way: the start decides whether the stream continues (DA-SRC-33).
    fn source_change(&self, at: &Checkpoint, at_start: bool) -> Result<bool, SourceError> {
        let (Some(was @ ServerIdentity::Postgres { .. }), Some(now)) = (&at.server, &self.server)
        else {
            return Ok(false);
        };
        if was == now {
            return Ok(false);
        }
        if let (
            ServerIdentity::Postgres {
                system_identifier: a,
                timeline: t,
            },
            ServerIdentity::Postgres {
                system_identifier: b,
                timeline: u,
            },
        ) = (was, now)
            && !at_start
            && a == b
            && u > t
        {
            return Err(SourceError::SourceChanged(format!(
                "WAL_SOURCE_CHANGED: the checkpoint {} was read on {was}, and the stream's reconnect reaches {now}, a promoted server of the same system",
                at.position
            )));
        }
        let why = format!(
            "WAL_SOURCE_CHANGED: the checkpoint {} was read on {was}, and the pipeline now reads {now}",
            at.position
        );
        if self.source_change_halts {
            Err(SourceError::Permanent(why))
        } else if at_start {
            Ok(true)
        } else {
            Err(SourceError::SourceChanged(why))
        }
    }

    fn create(&mut self, schema: TableSchema) {
        let schema = schema.with_source_id(self.next_source_id);
        self.next_source_id += 1;
        self.rows.insert(schema.table().clone(), BTreeMap::new());
        self.catalog.insert(schema.table().clone(), schema);
    }

    fn schema(&self, table: &TableRef) -> TableSchema {
        self.catalog
            .get(table)
            .unwrap_or_else(|| panic!("no table {table}"))
            .clone()
    }

    fn held(&self, table: &TableRef, key: &Key) -> bool {
        self.stalled
            .values()
            .any(|c| c.iter().any(|(t, k, _)| t == table && k == key))
    }

    fn commit(&mut self, xid: Option<u64>, txn: FakeTxn, stalled: bool) -> u64 {
        let xid = xid.unwrap_or_else(|| {
            self.next_xid += 1;
            self.next_xid - 1
        });
        let ts = self.next_ts;
        self.next_ts += 1_000;
        let mut undo = vec![];
        let mut changes = vec![];
        let mut next = self.wal_end.0;
        let mut seq = || {
            next += 0x10;
            SourceSeq::Pg(Lsn(next))
        };
        for op in txn.ops {
            let mut write =
                |db: &mut Self, table: &TableRef, key: Key, row: Option<Row>| -> Option<Row> {
                    assert!(
                        !db.held(table, &key),
                        "{table}: a stalled transaction holds {key:?}; PostgreSQL would block"
                    );
                    let rows = db.rows.get_mut(table).expect("a table");
                    let old = match row {
                        Some(r) => rows.insert(key.clone(), r),
                        None => rows.remove(&key),
                    };
                    undo.push((table.clone(), key, old.clone()));
                    old
                };
            match op {
                FakeOp::Insert(t, row) => {
                    let schema = self.schema(&t);
                    write(self, &t, key_of(&schema, &row), Some(row.clone()));
                    changes.push(self.change(&t, Op::Insert, None, Some(row), seq()));
                }
                FakeOp::Update(t, row) => {
                    let schema = self.schema(&t);
                    let key = key_of(&schema, &row);
                    let stored = self.rows[&t].get(&key).cloned();
                    let merged = merged(&row, stored.as_ref());
                    write(self, &t, key, Some(merged));
                    changes.push(self.change(&t, Op::Update, None, Some(row), seq()));
                }
                FakeOp::Move(t, old, row) => {
                    let schema = self.schema(&t);
                    let stored = write(self, &t, key_of(&schema, &old), None);
                    let merged = merged(&row, stored.as_ref());
                    write(self, &t, key_of(&schema, &row), Some(merged));
                    changes.push(self.change(&t, Op::Update, Some(old), Some(row), seq()));
                }
                FakeOp::Delete(t, key) => {
                    let schema = self.schema(&t);
                    write(self, &t, key_of(&schema, &key), None);
                    changes.push(self.change(&t, Op::Delete, Some(key), None, seq()));
                }
                FakeOp::Truncate(tables) => {
                    for t in &tables {
                        let keys: Vec<Key> = self.rows[t].keys().cloned().collect();
                        for k in keys {
                            write(self, t, k, None);
                        }
                    }
                    changes.push(WalChange::Truncate(tables, seq()));
                }
            }
        }
        let gtid = self.gtid;
        let commit_lsn = Lsn(next + 0x10);
        let commit = Lsn(next + 0x18);
        self.wal_end = commit;
        for c in &mut changes {
            if let WalChange::Change { event, .. } = c {
                event.xid = xid;
                event.commit_ts_micros = ts;
                event.source_pos = place(gtid, commit_lsn);
            }
        }
        self.wal.push(WalEntry::Txn {
            xid,
            ts,
            changes,
            commit_lsn,
            commit,
            commit_seq: txn.commit_seq,
        });
        if stalled {
            self.stalled.insert(xid, undo);
        }
        xid
    }

    fn change(
        &self,
        table: &TableRef,
        op: Op,
        before: Option<Row>,
        after: Option<Row>,
        seq: SourceSeq,
    ) -> WalChange {
        WalChange::Change {
            event: CdcEvent {
                op,
                table: table.clone(),
                before,
                after,
                source_pos: SourcePosition::Pg(Lsn(0)),
                change_seq: seq,
                xid: 0,
                commit_ts_micros: 0,
            },
            columns: self.schema(table).columns().to_vec(),
        }
    }

    /// The rows a new snapshot sees: stalled transactions' changes undone.
    fn visible(&self, table: &TableRef) -> BTreeMap<Key, Row> {
        let mut rows = self.rows.get(table).cloned().unwrap_or_default();
        for changes in self.stalled.values() {
            for (t, key, old) in changes.iter().rev() {
                if t == table {
                    match old {
                        Some(r) => rows.insert(key.clone(), r.clone()),
                        None => rows.remove(key),
                    };
                }
            }
        }
        rows
    }

    fn snapshot(&self) -> XidSnapshot {
        let xip: Vec<u64> = self
            .stalled
            .keys()
            .chain(self.open.keys())
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        XidSnapshot {
            xmin: xip.first().copied().unwrap_or(self.next_xid),
            xmax: self.next_xid,
            xip,
        }
    }
}

/// `row` with each column named as `schema` spells it, matched without case.
fn respell(row: Row, schema: &TableSchema) -> Row {
    Row(row
        .0
        .into_iter()
        .map(|(n, v)| {
            let named = schema
                .columns()
                .iter()
                .find(|c| c.name.to_lowercase() == n.to_lowercase())
                .map_or(n, |c| c.name.clone());
            (named, v)
        })
        .collect())
}

/// What `augment` and `rescan` compare: columns by name, with their types.
fn shape(
    columns: &[ColumnSchema],
    fold: bool,
) -> Vec<(String, data_avalanche_core::ColumnValueType)> {
    columns
        .iter()
        .map(|c| match fold {
            true => (c.name.to_lowercase(), c.value_type.clone()),
            false => (c.name.clone(), c.value_type.clone()),
        })
        .collect()
}

/// The columns the stream carries (`hint`), in its order, as PostgreSQL's `scope` reads them: the
/// stream's types, and the nullability and ordinal of the catalog's column of that name (or the
/// cached one, for a column the catalog dropped since). A column known to neither, or an
/// identifier column the stream doesn't carry, is a guess the table halts on.
fn scoped(
    cached: &TableSchema,
    hint: &[ColumnSchema],
    now: &TableSchema,
) -> Result<TableSchema, SourceError> {
    let table = now.table().clone();
    let mut columns = Vec::with_capacity(hint.len());
    for h in hint {
        let Some(known) = now.column(&h.name).or_else(|| cached.column(&h.name)) else {
            return Err(SourceError::TableHalt {
                table,
                reason: HaltReason::SchemaMismatch {
                    column: h.name.clone(),
                    detail: "the stream carries a column the catalog doesn't have; re-snapshot"
                        .into(),
                },
            });
        };
        columns.push(ColumnSchema {
            nullable: known.nullable,
            source_ordinal: known.source_ordinal,
            ..h.clone()
        });
    }
    let halt = |reason| SourceError::TableHalt {
        table: table.clone(),
        reason,
    };
    if let Some(k) = now
        .identifier()
        .iter()
        .find(|k| !columns.iter().any(|c| &c.name == *k))
    {
        return Err(halt(HaltReason::SchemaMismatch {
            column: k.clone(),
            detail: "the identifier column isn't in the stream's columns".into(),
        }));
    }
    let scoped =
        TableSchema::new(table.clone(), columns, now.identifier().to_vec()).map_err(halt)?;
    Ok(match now.source_id() {
        Some(id) => scoped.with_source_id(id),
        None => scoped,
    })
}

fn diff(cached: &TableSchema, now: &TableSchema) -> Vec<SchemaChange> {
    let mut changes = vec![];
    for c in cached.columns() {
        let Some(n) = now.column(&c.name) else {
            changes.push(SchemaChange::DropColumn(c.name.clone()));
            continue;
        };
        if n.value_type != c.value_type {
            changes.push(SchemaChange::ChangeType {
                column: c.name.clone(),
                from: c.clone(),
                to: n.clone(),
                narrowed: false,
            });
        }
        match (c.nullable, n.nullable) {
            (true, false) => changes.push(SchemaChange::SetNotNull(c.name.clone())),
            (false, true) => changes.push(SchemaChange::DropNotNull(c.name.clone())),
            _ => {}
        }
    }
    for c in now.columns() {
        if cached.column(&c.name).is_none() {
            changes.push(SchemaChange::AddColumn(c.clone()));
        }
    }
    if cached.identifier() != now.identifier() {
        changes.push(SchemaChange::IdentifierChanged);
    }
    changes
}

#[async_trait]
impl SourceConnector for FakeSource {
    fn capabilities(&self) -> SourceCapabilities {
        self.db().capabilities
    }

    fn column_names_fold(&self) -> bool {
        self.db().fold
    }

    async fn preflight(&self) -> Result<Preflight, SourceError> {
        self.take_fault(Method::Preflight)?;
        let db = self.db();
        Ok(Preflight {
            server_version: "fake".into(),
            warnings: vec![],
            server: db.server.clone(),
            origin: db.origin.clone(),
        })
    }

    async fn prepare_marked(
        &self,
        checkpoint: Option<&Checkpoint>,
        tables: &[TableRef],
        marked: Option<&SourcePosition>,
        halted: &HaltedTables,
    ) -> Result<Prepared, SourceError> {
        {
            let mut db = self.db();
            db.marks.push(marked.cloned());
            db.halted.push(halted.clone());
            // As `continues` decides: the slot confirmed exactly the checkpoint, and no marker
            // is past it.
            db.continuing = db.followed
                && checkpoint.is_some_and(|c| {
                    let at = lsn(&c.position);
                    db.slot == Some(at) && marked.is_some_and(|m| lsn(m) <= at)
                });
        }
        self.prepare(checkpoint, tables).await
    }

    async fn resolve_tables(&self) -> Result<ResolvedTables, SourceError> {
        self.take_fault(Method::ResolveTables)?;
        let db = self.db();
        Ok(ResolvedTables {
            tables: db
                .catalog
                .values()
                .filter(|t| !db.unconfigured.contains(t.table()))
                .cloned()
                .collect(),
            ..ResolvedTables::default()
        })
    }

    async fn describe_tables(&self, tables: &[TableRef]) -> Result<ResolvedTables, SourceError> {
        self.take_fault(Method::DescribeTables)?;
        let db = self.db();
        let mut out = ResolvedTables::default();
        for t in tables {
            match db.catalog.get(t) {
                Some(schema) => out.tables.push(schema.clone()),
                None => out.skipped.push((t.clone(), "no such table".into())),
            }
        }
        Ok(out)
    }

    async fn prepare(
        &self,
        checkpoint: Option<&Checkpoint>,
        _tables: &[TableRef],
    ) -> Result<Prepared, SourceError> {
        self.take_fault(Method::Prepare)?;
        let mut db = self.db();
        db.prepares.push(checkpoint.cloned());
        let server = db.server.clone();
        let continuing = std::mem::take(&mut db.continuing);
        let changed = match checkpoint {
            Some(_) if continuing => false,
            Some(c) => db.source_change(c, true)?,
            None => false,
        };
        let checkpoint = checkpoint.map(|c| lsn(&c.position));
        let lost = std::mem::take(&mut db.lost_at_prepare);
        let reason = match (checkpoint, db.slot) {
            (Some(_), _) if changed => Some(SnapshotReason::SourceChanged),
            (Some(_), Some(_)) if lost => Some(SnapshotReason::PositionLost),
            (None, None) => Some(SnapshotReason::FirstStart),
            (None, Some(_)) => {
                return Err(SourceError::Permanent(
                    "replication slot exists but the pipeline has no state (an orphan)".into(),
                ));
            }
            (Some(_), None) => Some(SnapshotReason::PositionLost),
            (Some(_), Some(_)) if db.slot_lost => Some(SnapshotReason::PositionLost),
            (Some(at), Some(s)) if s > at => Some(SnapshotReason::PositionLost),
            (Some(_), Some(_)) => None,
        };
        Ok(match reason {
            None => Prepared {
                plan: StartPlan::Resume,
                added: std::mem::take(&mut db.added),
                resume_at: db.resume_at.take(),
                warnings: vec![],
                server,
            },
            Some(reason) => {
                db.slot = Some(db.wal_end);
                db.slot_lost = false;
                Prepared {
                    plan: StartPlan::Snapshot {
                        from: place(db.gtid, db.wal_end),
                        reason,
                    },
                    added: vec![],
                    resume_at: None,
                    warnings: vec![],
                    server,
                }
            }
        })
    }

    async fn reset_position(&self, lost: &Checkpoint) -> Result<Checkpoint, SourceError> {
        self.take_fault(Method::ResetPosition)?;
        let mut db = self.db();
        db.source_change(lost, false)?;
        db.slot = Some(db.wal_end);
        db.slot_lost = false;
        Ok(Checkpoint {
            position: place(db.gtid, db.wal_end),
            server: db.server.clone(),
        })
    }

    async fn detail(&self) -> Result<Option<SourceDetail>, SourceError> {
        self.take_fault(Method::Detail)?;
        Ok(self.db().detail.clone())
    }

    async fn retained(&self) -> Result<Option<RetainedLog>, SourceError> {
        self.take_fault(Method::Retained)?;
        if self.db().retained_stalled {
            std::future::pending::<()>().await;
        }
        self.connection().await;
        let db = self.db();
        let bytes = match db.retained {
            Some(r) => r,
            None => db.slot.map(|s| db.wal_end.0.saturating_sub(s.0)),
        };
        Ok(bytes.map(|bytes| RetainedLog {
            bytes: Some(bytes),
            streamed: !db.detached,
            behind: db.behind,
        }))
    }

    async fn current_position(&self) -> Result<SourcePosition, SourceError> {
        self.take_fault(Method::CurrentPosition)?;
        let db = self.db();
        Ok(place(db.gtid, db.wal_end))
    }

    async fn row_estimates(
        &self,
        tables: &[TableRef],
    ) -> Result<BTreeMap<TableRef, u64>, SourceError> {
        self.take_fault(Method::RowEstimates)?;
        let db = self.db();
        Ok(tables
            .iter()
            .filter_map(|t| Some((t.clone(), *db.estimates.get(t)?)))
            .collect())
    }

    async fn in_flight(
        &self,
    ) -> Result<Option<Vec<data_avalanche_core::InFlightTxn>>, SourceError> {
        self.take_fault(Method::InFlight)?;
        self.connection().await;
        let mut db = self.db();
        db.in_flights += 1;
        let id = |t: &TableRef| db.catalog.get(t).and_then(TableSchema::source_id);
        let mut out: Vec<InFlightTxn> = db
            .stalled
            .iter()
            .map(|(xid, changes)| InFlightTxn {
                xid: *xid,
                tables: changes
                    .iter()
                    .filter_map(|(t, _, _)| id(t))
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect(),
            })
            .collect();
        out.extend(db.open.iter().map(|(xid, tables)| InFlightTxn {
            xid: *xid,
            tables: tables.iter().filter_map(id).collect(),
        }));
        Ok(Some(out))
    }

    async fn read_chunk(
        &self,
        table: &TableSchema,
        after: Option<&KeysetCursor>,
        limit: usize,
    ) -> Result<Chunk, SourceError> {
        if self.db().capabilities.snapshot == SnapshotRead::Replay {
            return Err(SourceError::Permanent(
                "the fake log source reads no chunk".into(),
            ));
        }
        self.take_fault(Method::ReadChunk)?;
        let (rows, visibility) = {
            let mut db = self.db();
            *db.reads.entry(table.table().clone()).or_default() += 1;
            let Some(now) = db.catalog.get(table.table()) else {
                return Err(SourceError::TableHalt {
                    table: table.table().clone(),
                    reason: HaltReason::TableDropped,
                });
            };
            // Where names fold, the read asks the cached spelling, as MySQL's reads it.
            let fold = db.fold;
            if shape(now.columns(), fold) != shape(table.columns(), fold) {
                return Err(SourceError::Transient(format!(
                    "{} changed under the snapshot",
                    table.table()
                )));
            }
            let from = after.map(|c| key_of(table, &c.key));
            let rows: Vec<Row> = db
                .visible(table.table())
                .into_iter()
                .filter(|(k, _)| from.as_ref().is_none_or(|f| k > f))
                .take(limit)
                .map(|(_, r)| match fold {
                    true => respell(r, table),
                    false => r,
                })
                .collect();
            (rows, db.snapshot())
        };
        loop {
            let held = self.wake.notified();
            if !self.db().hold_reads {
                break;
            }
            held.await;
        }
        if self.db().shared {
            let _half = HalfRead::new(self);
            loop {
                let called = self.wake.notified();
                if self.db().waiting > 0 {
                    break;
                }
                called.await;
            }
        }
        let next = rows.last().map(|r| KeysetCursor {
            key: identifier_values(table, r).expect("a key"),
            collation: None,
        });
        Ok(Chunk {
            rows,
            next,
            visibility: Some(ChunkVisibility::Xids(visibility)),
        })
    }

    async fn fetch_rows(
        &self,
        table: &TableSchema,
        keys: &[Row],
        xid: Option<u64>,
    ) -> Result<Vec<Row>, SourceError> {
        if !self.db().capabilities.fetch_rows {
            return Err(SourceError::Permanent(
                "the fake log source reads no row back".into(),
            ));
        }
        *self.db().fetches.entry(table.table().clone()).or_default() += 1;
        self.take_fault(Method::FetchRows)?;
        if xid.is_some_and(|x| !self.db().snapshot().sees(x)) {
            return Err(SourceError::Transient(
                "a read doesn't see the transaction's commit yet".into(),
            ));
        }
        let visible = self.db().visible(table.table());
        Ok(keys
            .iter()
            .filter_map(|k| visible.get(&key_of(table, k)).cloned())
            .collect())
    }

    async fn open_stream(
        &self,
        from: &Checkpoint,
        tables: &[TableSchema],
    ) -> Result<Box<dyn ChangeStream>, SourceError> {
        let mut stream = self.stream(from, tables)?;
        let injected = self.splice(vec![]);
        stream.pending.extend(injected);
        Ok(Box::new(stream))
    }

    async fn open_replaying(
        &self,
        from: &Checkpoint,
        tables: &[TableSchema],
        replays: &[Replay],
    ) -> Result<Box<dyn ChangeStream>, SourceError> {
        if replays.is_empty() {
            return self.open_stream(from, tables).await;
        }
        if self.db().capabilities.snapshot != SnapshotRead::Replay {
            return Err(SourceError::Permanent("the fake replays nothing".into()));
        }
        let chunks = {
            let mut db = self.db();
            db.replays.push(replays.to_vec());
            let to = lsn(&from.position);
            replays
                .iter()
                .flat_map(|r| db.replay(r, to))
                .map(StreamItem::Replay)
                .collect::<Vec<_>>()
        };
        let mut stream = self.stream(from, tables)?;
        if self.db().interleave_live {
            // The log's first transaction, as a live one, ahead of the chunks.
            let to = stream.after;
            stream.after = Lsn(0);
            let db = self.db();
            stream.fill(&db);
            stream.after = to;
        }
        let chunks = self.splice(chunks);
        stream.pending.extend(chunks);
        Ok(Box::new(stream))
    }

    async fn end_other_reader(&self) -> Result<bool, SourceError> {
        self.take_fault(Method::EndOtherReader)?;
        let mut db = self.db();
        let before = db.faults.len();
        db.faults
            .retain(|(m, e)| !(*m == Method::OpenStream && matches!(e, SourceError::Contended(_))));
        let ended = db.faults.len() < before;
        db.readers_ended += usize::from(ended);
        Ok(ended)
    }

    async fn augment(
        &self,
        cached: &TableSchema,
        hint: &SchemaHint,
    ) -> Result<(SchemaDelta, Option<TableSchema>), SourceError> {
        self.take_fault(Method::Augment)?;
        let table = cached.table().clone();
        Ok(match self.db().catalog.get(&table) {
            None => (
                SchemaDelta {
                    table,
                    changes: vec![SchemaChange::TableDropped],
                },
                None,
            ),
            Some(now) => {
                let now = match hint {
                    SchemaHint::Columns(columns) => scoped(cached, columns, now)?,
                    SchemaHint::Ddl(_) => now.clone(),
                };
                (
                    SchemaDelta {
                        table,
                        changes: diff(cached, &now),
                    },
                    Some(now),
                )
            }
        })
    }

    async fn added_tables(&self, known: &BTreeSet<TableRef>) -> Result<Vec<TableRef>, SourceError> {
        self.db().look_calls += 1;
        loop {
            let released = self.wake.notified();
            if !self.db().hold_looks {
                break;
            }
            released.await;
        }
        self.take_fault(Method::AddedTables)?;
        let db = self.db();
        Ok(db
            .catalog
            .keys()
            .filter(|t| db.looks && !known.contains(t) && !db.unconfigured.contains(t))
            .cloned()
            .collect())
    }

    async fn rescan(&self, known: &[TableSchema]) -> Result<RescanReport, SourceError> {
        self.db().rescans += 1;
        self.take_fault(Method::Rescan)?;
        let mut db = self.db();
        let mut report = RescanReport {
            warnings: db.rescan_warnings.clone(),
            ..Default::default()
        };
        for k in known {
            match db.catalog.get(k.table()) {
                Some(now) if now.source_id() != k.source_id() && k.source_id().is_some() => {
                    report.dropped.push(k.table().clone())
                }
                None => report.dropped.push(k.table().clone()),
                // Where names fold, a change of case alone is none (DA-SRC-25).
                Some(now) if shape(now.columns(), db.fold) != shape(k.columns(), db.fold) => {
                    report.changed.push(now.clone())
                }
                Some(_) => {}
            }
        }
        let after = db.after_rescan.take();
        drop(db);
        if let Some(Action(f)) = after {
            f(self);
        }
        Ok(report)
    }

    async fn teardown(&self) -> Result<(), SourceError> {
        self.db().teardowns += 1;
        self.take_fault(Method::Teardown)
    }

    fn reconfigure(&self, _: &dyn std::any::Any) {
        self.db().reconfigures += 1;
    }
}

/// The stream of one `open_stream`: the log after its start, then whatever is committed later.
struct FakeStream {
    source: FakeSource,
    gtid: bool,
    after: Lsn,
    next_entry: usize,
    pending: VecDeque<StreamItem>,
    known: BTreeMap<TableRef, Vec<(String, data_avalanche_core::ColumnValueType)>>,
}

impl FakeStream {
    /// Queues the next log entry past the start; false when there is none yet.
    fn fill(&mut self, db: &Db) -> bool {
        while let Some(entry) = db.wal.get(self.next_entry) {
            self.next_entry += 1;
            if entry.end() <= self.after {
                continue;
            }
            match entry {
                WalEntry::KeepAlive(at) => {
                    self.pending
                        .push_back(StreamItem::KeepAlive(place(self.gtid, *at)));
                }
                WalEntry::Txn {
                    xid,
                    ts,
                    changes,
                    commit_lsn,
                    commit,
                    commit_seq,
                } => {
                    self.pending.push_back(StreamItem::Begin {
                        xid: *xid,
                        commit_ts_micros: *ts,
                        txn: place(self.gtid, *commit_lsn),
                    });
                    for c in changes {
                        match c {
                            WalChange::Change { event, columns } => {
                                let Some(known) = self.known.get_mut(&event.table) else {
                                    continue;
                                };
                                let now = shape(columns, false);
                                if *known != now {
                                    *known = now;
                                    self.pending.push_back(StreamItem::SchemaSignal {
                                        table: event.table.clone(),
                                        seq: event.change_seq,
                                        hint: SchemaHint::Columns(columns.clone()),
                                    });
                                }
                                self.pending.push_back(StreamItem::Change(event.clone()));
                            }
                            WalChange::Truncate(tables, seq) => {
                                let tables: Vec<TableRef> = tables
                                    .iter()
                                    .filter(|t| self.known.contains_key(t))
                                    .cloned()
                                    .collect();
                                if !tables.is_empty() {
                                    self.pending
                                        .push_back(StreamItem::Truncate { tables, seq: *seq });
                                }
                            }
                        }
                    }
                    self.pending
                        .push_back(StreamItem::Commit(TransactionBoundary {
                            xid: *xid,
                            commit_pos: place(self.gtid, *commit),
                            commit_ts_micros: *ts,
                            commit_seq: *commit_seq,
                        }));
                }
            }
            return true;
        }
        false
    }
}

#[async_trait]
impl ChangeStream for FakeStream {
    async fn next(&mut self) -> Result<StreamItem, SourceError> {
        let source = self.source.clone();
        if source.db().flood {
            tokio::task::coop::consume_budget().await;
        }
        loop {
            let wake = source.wake.notified();
            {
                let mut db = source.db();
                if db.slot_lost {
                    return Err(SourceError::PositionUnreachable {
                        position: self.after.to_string(),
                        detail: "the fake slot lost its position".into(),
                    });
                }
                if !db.hold_stream {
                    if let Some(item) = self.pending.pop_front() {
                        return Ok(item);
                    }
                    if let Some(i) = db.faults.iter().position(|(m, _)| *m == Method::Next) {
                        return Err(db.faults.remove(i).1);
                    }
                    if self.fill(&db) {
                        continue;
                    }
                    if db.flood {
                        return Ok(StreamItem::KeepAlive(place(self.gtid, db.wal_end)));
                    }
                }
            }
            wake.await;
        }
    }

    async fn acknowledge(&mut self, durable: &SourcePosition) -> Result<(), SourceError> {
        let mut db = self.source.db();
        let at = lsn(durable);
        db.slot = Some(db.slot.map_or(at, |s| s.max(at)));
        db.acknowledged.push(durable.clone());
        Ok(())
    }

    async fn close(self: Box<Self>) -> Result<(), SourceError> {
        let hang = {
            let mut db = self.source.db();
            db.closes += 1;
            db.hang_close
        };
        if hang {
            std::future::pending::<()>().await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use data_avalanche_core::{ColumnValue as Val, ColumnValueType as V};

    use super::*;

    fn t() -> TableRef {
        TableRef::new("public", "t")
    }

    fn schema() -> TableSchema {
        TableSchema::new(
            t(),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("v", V::Text, "text"),
            ],
            vec!["id".into()],
        )
        .unwrap()
    }

    fn row(id: i64, v: &str) -> Row {
        Row(vec![
            ("id".into(), Val::Int64(id)),
            ("v".into(), Val::Text(v.into())),
        ])
    }

    fn key(id: i64) -> Row {
        Row(vec![("id".into(), Val::Int64(id))])
    }

    async fn items(s: &mut Box<dyn ChangeStream>, n: usize) -> Vec<StreamItem> {
        let mut out = vec![];
        for _ in 0..n {
            out.push(s.next().await.unwrap());
        }
        out
    }

    /// A `Columns` hint behind the catalog, as PostgreSQL's `scope` reads it: the stream's types
    /// and columns, the catalog's nullability; a column known to neither halts the table.
    #[tokio::test]
    async fn augment_reads_a_columns_hint_as_postgresql_does() {
        let src = FakeSource::new(vec![schema()]);
        let cached = src.schema(&t());
        let ahead = TableSchema::new(
            t(),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("v", V::Text, "text").not_null(),
                ColumnSchema::new("w", V::Text, "text"),
            ],
            vec!["id".into()],
        )
        .unwrap();
        src.alter(&t(), ahead);
        let hint = vec![
            ColumnSchema::new("id", V::Int64, "bigint"),
            ColumnSchema::new("v", V::Text, "character varying(9)"),
        ];
        let (delta, now) = src
            .augment(&cached, &SchemaHint::Columns(hint))
            .await
            .unwrap();
        let now = now.unwrap();
        let got: Vec<(&str, &str, bool)> = now
            .columns()
            .iter()
            .map(|c| (c.name.as_str(), c.source_type.as_str(), c.nullable))
            .collect();
        assert_eq!(
            got,
            [
                ("id", "bigint", false),
                ("v", "character varying(9)", false)
            ],
            "not `w`, the stream's type, the catalog's nullability"
        );
        assert_eq!(now.source_id(), cached.source_id());
        assert_eq!(delta.changes, [SchemaChange::SetNotNull("v".into())]);
        let unknown = vec![
            ColumnSchema::new("id", V::Int64, "bigint"),
            ColumnSchema::new("q", V::Text, "text"),
        ];
        match src.augment(&cached, &SchemaHint::Columns(unknown)).await {
            Err(SourceError::TableHalt { reason, .. }) => {
                assert_eq!(reason.code(), "SCHEMA_MISMATCH")
            }
            other => panic!("{other:?}"),
        }
        let keyless = vec![ColumnSchema::new("v", V::Text, "text")];
        match src.augment(&cached, &SchemaHint::Columns(keyless)).await {
            Err(SourceError::TableHalt {
                reason: HaltReason::SchemaMismatch { column, .. },
                ..
            }) => assert_eq!(column, "id", "the table halts, not the worker"),
            other => panic!("{other:?}"),
        }
    }

    /// With a server set, the fake answers as a MySQL source: `prepare` and `reset_position` name
    /// it, and the checkpoints it was handed are kept with theirs.
    #[tokio::test]
    async fn a_server_is_reported_and_the_checkpoints_kept() {
        let src = FakeSource::new(vec![schema()]);
        assert_eq!(src.prepare(None, &[t()]).await.unwrap().server, None);
        let a = ServerIdentity::Mariadb { server_id: 1 };
        src.set_server(Some(a.clone()));
        let at = Checkpoint {
            position: src.wal_end(),
            server: Some(a.clone()),
        };
        let p = src.prepare(Some(&at), &[t()]).await.unwrap();
        assert_eq!((p.plan, p.server), (StartPlan::Resume, Some(a.clone())));
        assert_eq!(src.prepared_at().last(), Some(&Some(at.clone())));
        assert_eq!(src.prepares().last(), Some(&Some(at.position.clone())));
        src.open_stream(&at, &[]).await.unwrap();
        assert_eq!(src.opened_at(), std::slice::from_ref(&at));
        assert_eq!(src.opened(), std::slice::from_ref(&at.position));
        let b = ServerIdentity::Mariadb { server_id: 2 };
        src.set_server(Some(b.clone()));
        assert_eq!(src.reset_position(&at).await.unwrap().server, Some(b));
    }

    /// D-M21a.2: a replaying fake replays a table's logged changes up to the position its
    /// stream opens at, `limit` at a time, after the cursor it is given, then an empty last
    /// chunk; then the live stream.
    #[tokio::test]
    async fn a_replaying_source_replays_the_log_up_to_the_open_position() {
        let src = FakeSource::new(vec![schema()]);
        src.replaying();
        assert_eq!(src.capabilities().snapshot, SnapshotRead::Replay);
        src.commit(FakeTxn::new().insert(&t(), row(1, "a")));
        src.commit(
            FakeTxn::new()
                .update(&t(), row(1, "b"))
                .insert(&t(), row(2, "c")),
        );
        let to = Checkpoint::from(src.wal_end());
        src.commit(FakeTxn::new().delete(&t(), key(2)));
        let replay = |after: Option<&str>| Replay {
            schema: schema(),
            after: after.map(str::to_owned),
            then_stream: true,
            limit: 2,
        };
        let mut s = src
            .open_replaying(&to, &[schema()], &[replay(None)])
            .await
            .unwrap();
        let got = items(&mut s, 5).await;
        let chunk = |i: usize| match &got[i] {
            StreamItem::Replay(c) => (
                c.events.iter().map(|e| e.op).collect::<Vec<_>>(),
                c.next.clone(),
            ),
            other => panic!("{other:?}"),
        };
        assert_eq!(chunk(0), (vec![Op::Insert, Op::Update], Some("2".into())));
        assert_eq!(chunk(1), (vec![Op::Insert], Some("3".into())));
        assert_eq!(chunk(2), (vec![], None));
        assert!(
            matches!(&got[3], StreamItem::Begin { .. }),
            "then the live delete"
        );
        assert!(matches!(&got[4], StreamItem::Change(e) if e.op == Op::Delete));
        let mut s = src
            .open_replaying(&to, &[schema()], &[replay(Some("2"))])
            .await
            .unwrap();
        let got = items(&mut s, 2).await;
        assert!(
            matches!(&got[0], StreamItem::Replay(c) if c.events.len() == 1 && c.next.as_deref() == Some("3"))
        );
        assert_eq!(src.replays().len(), 2);
    }

    #[tokio::test]
    async fn a_first_start_snapshots_then_streams_from_the_slot() {
        let src = FakeSource::new(vec![schema()]);
        src.load(&t(), vec![row(1, "a")]);
        let p = src.prepare(None, &[t()]).await.unwrap();
        let StartPlan::Snapshot { from, reason } = p.plan else {
            panic!("{p:?}")
        };
        assert_eq!(reason, SnapshotReason::FirstStart);
        assert_eq!(src.slot(), Some(from.clone()));
        let tables = src.resolve_tables().await.unwrap().tables;
        assert_eq!(tables[0].source_id(), Some(1000));
        let mut s = src.open_stream(&from.into(), &tables).await.unwrap();
        src.commit(FakeTxn::new().insert(&t(), row(2, "b")));
        let got = items(&mut s, 3).await;
        let StreamItem::Change(e) = &got[1] else {
            panic!("{got:?}")
        };
        // The Begin names the transaction as its changes' `source_pos` (S-M19a.3).
        assert!(
            matches!(&got[0], StreamItem::Begin { xid: 700, txn, .. } if txn == &e.source_pos),
            "{got:?}"
        );
        assert_eq!(
            (e.op, e.after.clone(), e.xid),
            (Op::Insert, Some(row(2, "b")), 700)
        );
        let StreamItem::Commit(b) = &got[2] else {
            panic!()
        };
        // PostgreSQL: a change carries its commit record's start, the Commit the record's end.
        let (SourcePosition::Pg(at), SourcePosition::Pg(end)) = (&e.source_pos, &b.commit_pos)
        else {
            panic!("{got:?}")
        };
        assert_eq!(end.0, at.0 + 8);
        let chunk = src.read_chunk(&tables[0], None, 10).await.unwrap();
        assert_eq!(chunk.rows, vec![row(1, "a"), row(2, "b")]);
        s.acknowledge(&b.commit_pos).await.unwrap();
        assert_eq!(src.slot(), Some(b.commit_pos.clone()));
        let resumed = src
            .prepare(Some(&Checkpoint::from(b.commit_pos.clone())), &[t()])
            .await
            .unwrap();
        assert_eq!(resumed.plan, StartPlan::Resume);
    }

    #[tokio::test]
    async fn a_stalled_commit_streams_before_chunks_see_it() {
        let src = FakeSource::new(vec![schema()]);
        src.load(&t(), vec![row(1, "a")]);
        let tables = src.resolve_tables().await.unwrap().tables;
        let mut s = src
            .open_stream(&src.wal_end().into(), &tables)
            .await
            .unwrap();
        let xid = src.commit_stalled(FakeTxn::new().update(&t(), row(1, "b")));
        let got = items(&mut s, 3).await;
        assert!(matches!(&got[2], StreamItem::Commit(b) if b.xid == xid));
        let chunk = src.read_chunk(&tables[0], None, 10).await.unwrap();
        assert_eq!(chunk.rows, vec![row(1, "a")], "the old row");
        let Some(ChunkVisibility::Xids(snap)) = &chunk.visibility else {
            panic!()
        };
        assert!(!snap.sees(xid));
        let in_flight = src.in_flight().await.unwrap().unwrap();
        assert_eq!(
            in_flight,
            vec![InFlightTxn {
                xid,
                tables: vec![1000]
            }]
        );
        src.release(xid);
        let chunk = src.read_chunk(&tables[0], None, 10).await.unwrap();
        assert_eq!(chunk.rows, vec![row(1, "b")]);
        let Some(ChunkVisibility::Xids(snap)) = &chunk.visibility else {
            panic!()
        };
        assert!(snap.sees(xid));
    }

    #[tokio::test]
    async fn changes_keys_truncates_and_unchanged_values_stream_as_sent() {
        let src = FakeSource::new(vec![schema()]);
        let tables = src.resolve_tables().await.unwrap().tables;
        let mut s = src
            .open_stream(&src.wal_end().into(), &tables)
            .await
            .unwrap();
        src.commit(
            FakeTxn::new()
                .insert(&t(), row(1, "a"))
                .update(
                    &t(),
                    Row(vec![
                        ("id".into(), Val::Int64(1)),
                        ("v".into(), Val::Unchanged),
                    ]),
                )
                .update_key(&t(), key(1), row(2, "c"))
                .delete(&t(), key(2))
                .truncate(&[t()]),
        );
        let got = items(&mut s, 7).await;
        let ops: Vec<_> = got
            .iter()
            .filter_map(|i| match i {
                StreamItem::Change(e) => Some(e.op),
                _ => None,
            })
            .collect();
        assert_eq!(ops, [Op::Insert, Op::Update, Op::Update, Op::Delete]);
        let StreamItem::Change(e) = &got[2] else {
            panic!()
        };
        assert_eq!(e.after.as_ref().unwrap().get("v"), Some(&Val::Unchanged));
        // REPLICA IDENTITY DEFAULT: no old tuple unless the key changes.
        assert_eq!(e.before, None);
        let StreamItem::Change(e) = &got[3] else {
            panic!()
        };
        assert_eq!(e.before, Some(key(1)));
        assert!(matches!(&got[5], StreamItem::Truncate { tables, .. } if tables == &[t()]));
        assert!(src.rows(&t()).is_empty());
    }

    #[tokio::test]
    async fn an_alter_signals_before_the_next_change() {
        let src = FakeSource::new(vec![schema()]);
        let tables = src.resolve_tables().await.unwrap().tables;
        let mut s = src
            .open_stream(&src.wal_end().into(), &tables)
            .await
            .unwrap();
        let wider = TableSchema::new(
            t(),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("v", V::Text, "text"),
                ColumnSchema::new("n", V::Int32, "integer"),
            ],
            vec!["id".into()],
        )
        .unwrap();
        src.alter(&t(), wider.clone());
        let mut r = row(1, "a");
        r.0.push(("n".into(), Val::Int32(5)));
        src.commit(FakeTxn::new().insert(&t(), r));
        let got = items(&mut s, 4).await;
        let StreamItem::SchemaSignal { table, hint, .. } = &got[1] else {
            panic!("{got:?}")
        };
        assert_eq!(table, &t());
        assert!(matches!(hint, SchemaHint::Columns(c) if c.len() == 3));
        let (delta, now) = src.augment(&tables[0], hint).await.unwrap();
        assert!(
            matches!(&delta.changes[..], [SchemaChange::AddColumn(c)] if c.name == "n"),
            "{delta:?}"
        );
        assert_eq!(now.unwrap().source_id(), Some(1000));
        let report = src.rescan(&tables).await.unwrap();
        assert_eq!(report.changed.len(), 1);
    }

    #[tokio::test]
    async fn faults_fire_once_and_a_lost_slot_fails_the_stream() {
        let src = FakeSource::new(vec![schema()]);
        src.fail(Method::ReadChunk, SourceError::Transient("reset".into()));
        let tables = src.resolve_tables().await.unwrap().tables;
        assert!(
            src.read_chunk(&tables[0], None, 1)
                .await
                .unwrap_err()
                .is_transient()
        );
        assert!(src.read_chunk(&tables[0], None, 1).await.is_ok());
        let p = src.prepare(None, &[t()]).await.unwrap();
        let StartPlan::Snapshot { from, .. } = p.plan else {
            panic!()
        };
        let mut s = src
            .open_stream(&from.clone().into(), &tables)
            .await
            .unwrap();
        src.lose_slot();
        assert!(matches!(
            s.next().await,
            Err(SourceError::PositionUnreachable { .. })
        ));
        let again = src
            .prepare(Some(&Checkpoint::from(from.clone())), &[t()])
            .await
            .unwrap();
        assert!(matches!(
            again.plan,
            StartPlan::Snapshot {
                reason: SnapshotReason::PositionLost,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn a_held_read_returns_its_earlier_snapshot() {
        let src = FakeSource::new(vec![schema()]);
        src.load(&t(), vec![row(1, "a")]);
        let tables = src.resolve_tables().await.unwrap().tables;
        src.hold_reads();
        let reader = {
            let src = src.clone();
            let t0 = tables[0].clone();
            tokio::spawn(async move { src.read_chunk(&t0, None, 10).await })
        };
        while src.reads(&t()) == 0 {
            tokio::task::yield_now().await;
        }
        let xid = src.commit(FakeTxn::new().update(&t(), row(1, "b")));
        src.release_reads();
        let chunk = reader.await.unwrap().unwrap();
        assert_eq!(chunk.rows, vec![row(1, "a")]);
        let Some(ChunkVisibility::Xids(snap)) = &chunk.visibility else {
            panic!()
        };
        assert!(!snap.sees(xid), "committed after the snapshot");
    }

    /// A held stream delivers nothing while the log grows; released, it delivers what it held.
    #[tokio::test]
    async fn a_held_stream_falls_behind_the_position() {
        let src = FakeSource::new(vec![schema()]);
        let tables = src.resolve_tables().await.unwrap().tables;
        let mut s = src
            .open_stream(&src.wal_end().into(), &tables)
            .await
            .unwrap();
        src.hold_stream();
        src.keepalive();
        let at = src.current_position().await.unwrap();
        let held = tokio::time::timeout(std::time::Duration::from_millis(20), s.next()).await;
        assert!(held.is_err(), "held: {held:?}");
        src.release_stream();
        assert_eq!(s.next().await.unwrap(), StreamItem::KeepAlive(at));
    }

    /// A table the config doesn't include stays in the catalog: the resolve leaves it out, a
    /// describe by name finds it; a name the catalog lacks is skipped.
    #[tokio::test]
    async fn a_table_outside_the_config_is_described_by_its_name() {
        let extra = TableRef::new("public", "extra");
        let src = FakeSource::new(vec![
            schema(),
            TableSchema::new(
                extra.clone(),
                vec![ColumnSchema::new("id", V::Int64, "bigint").not_null()],
                vec!["id".into()],
            )
            .unwrap(),
        ]);
        src.outside_config(&extra);
        let resolved = src.resolve_tables().await.unwrap();
        let names: Vec<&TableRef> = resolved.tables.iter().map(TableSchema::table).collect();
        assert_eq!(names, [&t()]);
        let missing = TableRef::new("public", "missing");
        let described = src
            .describe_tables(&[extra.clone(), missing.clone()])
            .await
            .unwrap();
        assert_eq!(described.tables, [src.schema(&extra)]);
        assert_eq!(described.skipped, [(missing, "no such table".to_string())]);
        src.fail(
            Method::DescribeTables,
            SourceError::Transient("down".into()),
        );
        assert!(src.describe_tables(&[extra]).await.is_err());
    }
}
