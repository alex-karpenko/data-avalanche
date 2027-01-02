//! A model of the copy: random histories of two tables, streamed through the accumulator into the
//! reference sink while the tables are read in chunks. The interleaving is the model's: a chunk's
//! read may miss transactions the stream already applied (the commit is stalled, or came after
//! the read), or see some the stream hasn't brought yet, and is emitted later. Now and then the
//! worker restarts from what its last flush saved, or the one before. Once the copy is done and
//! the stream has caught up, the lake must equal the source.
//!
//! One difference is allowed: a large value left out by an update that moved its row to another
//! key, and not sent since, may be NULL (D-M21n.3). It is never another row's, but for one known
//! gap (DA-SNAP-35): a chunk read ahead of the stream can put a later row under a key, and a row
//! that the stream then moves away from the key and back, in one flush, keeps that row's value.
//! So the value of a moved row isn't checked under a key such a chunk wrote.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use data_avalanche_core::position::Lsn;
use data_avalanche_core::{
    CdcEvent, ChunkVisibility, ColumnSchema, ColumnValue, ColumnValueType, CommitMarker, Op, Row,
    Sink, SourcePosition, SourceSeq, TableChanges, TableRef, TableSchema, TableSpec,
    TransactionBoundary, WriteMode, XidSnapshot,
};
use data_avalanche_testkit::MemorySink;

use super::{Reconciler, Ticket, Touched};
use crate::buffer::identity;
use crate::{Accumulator, FlushPolicy, Lineage};

const TABLES: [&str; 2] = ["a", "b"];
const COLUMNS: [&str; 3] = ["big", "huge", "n"];
const KEYS: u64 = 5;
const CHUNK: usize = 3;
const HISTORIES: u64 = 300;
const STEPS: usize = 60;

/// A xorshift generator: a seed is a history.
struct Random(u64);

impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 16) % n
    }

    fn percent(&mut self, p: u64) -> bool {
        self.below(100) < p
    }
}

/// A row in the source.
#[derive(Debug, Clone)]
struct Stored {
    values: [String; 3],
    /// The value was left out by an update that moved the row, and not sent since.
    lost: [bool; 3],
}

type Table = BTreeMap<i64, Stored>;

struct Txn {
    xid: u64,
    commit: u64,
    /// A stalled commit: the stream has it, no read sees it.
    stalled: bool,
    changes: Vec<CdcEvent>,
}

/// The chunk read a table waits for.
enum Read {
    Issued(Ticket),
    Done(Ticket, Vec<Row>, ChunkVisibility),
}

#[derive(Default)]
struct Running {
    place: Place,
    read: Option<Read>,
    /// The commits stalled when the worker started: the copy waits until they are visible.
    waits_for: Vec<usize>,
}

/// How far a copy is: after this key, or done.
#[derive(Debug, Clone, Copy, Default)]
struct Place {
    after: i64,
    done: bool,
}

/// What a flush saves: the transactions delivered, and each copy's place.
type Saved = (usize, [Place; 2]);

/// What the histories exercised.
#[derive(Debug, Default)]
struct Seen {
    /// Chunk rows dropped, and completed from.
    dropped: usize,
    completed: usize,
    /// Transactions a read saw before the stream brought them.
    ahead: usize,
    /// Values of moved rows the lake holds as NULL.
    lost: usize,
    /// Values of moved rows that aren't checked (DA-SNAP-35), and are another's.
    gap: usize,
}

struct Model {
    random: Random,
    schemas: Vec<TableSchema>,
    start: Vec<Table>,
    now: Vec<Table>,
    log: Vec<Txn>,
    /// Transactions begun and not committed: in no snapshot, and older than later commits.
    open: BTreeSet<u64>,
    next_xid: u64,
    values: u64,
    delivered: usize,
    /// The last flush's, and the one's before.
    saved: [Saved; 2],
    acc: Accumulator,
    reconciler: Reconciler,
    copies: Vec<Running>,
    /// The keys a chunk wrote whose read saw a change of them the stream hadn't brought.
    ahead: BTreeSet<(usize, i64)>,
    sink: MemorySink,
    seen: Seen,
}

fn table(i: usize) -> TableRef {
    TableRef::new("public", TABLES[i])
}

fn key_of(row: &Row) -> i64 {
    match row.get("id") {
        Some(ColumnValue::Int64(id)) => *id,
        other => panic!("{other:?}"),
    }
}

fn id_only(id: i64) -> Row {
    Row(vec![("id".into(), ColumnValue::Int64(id))])
}

fn row(id: i64, values: [ColumnValue; 3]) -> Row {
    let mut row = id_only(id);
    for (name, value) in COLUMNS.iter().zip(values) {
        row.0.push(((*name).into(), value));
    }
    row
}

/// The source's own effect of a change.
fn write(table: &mut Table, e: &CdcEvent) {
    let before = e.before.as_ref().map(key_of);
    let Some(after) = &e.after else {
        table.remove(&before.expect("a delete's key"));
        return;
    };
    let key = key_of(after);
    let old = table.remove(&before.unwrap_or(key));
    let moved = before.is_some();
    let mut new = Stored {
        values: Default::default(),
        lost: [false; 3],
    };
    for (i, name) in COLUMNS.iter().enumerate() {
        match after.get(name) {
            Some(ColumnValue::Text(v)) => new.values[i].clone_from(v),
            _ => {
                let old = old.as_ref().expect("an updated row");
                new.values[i].clone_from(&old.values[i]);
                new.lost[i] = moved || old.lost[i];
            }
        }
    }
    table.insert(key, new);
}

impl Model {
    async fn new(seed: u64) -> Self {
        let schemas: Vec<TableSchema> = (0..TABLES.len())
            .map(|i| {
                let mut columns =
                    vec![ColumnSchema::new("id", ColumnValueType::Int64, "bigint").not_null()];
                let text = |name| ColumnSchema::new(name, ColumnValueType::Text, "text");
                columns.extend(COLUMNS.map(text));
                TableSchema::new(table(i), columns, vec!["id".into()]).unwrap()
            })
            .collect();
        let sink = MemorySink::new();
        for s in &schemas {
            sink.ensure_table(&TableSpec::new(s, vec![]).unwrap())
                .await
                .unwrap();
        }
        let mut m = Self {
            random: Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1),
            start: vec![],
            now: vec![],
            log: vec![],
            open: BTreeSet::new(),
            next_xid: 700,
            values: 0,
            delivered: 0,
            saved: Default::default(),
            acc: accumulator(&schemas, 1),
            reconciler: Reconciler::default(),
            copies: vec![],
            ahead: BTreeSet::new(),
            sink,
            seen: Seen::default(),
            schemas,
        };
        for _ in TABLES {
            let mut rows = Table::new();
            for id in 1..=KEYS as i64 {
                if m.random.percent(75) {
                    let values = [m.value(), m.value(), m.value()];
                    let lost = [false; 3];
                    rows.insert(id, Stored { values, lost });
                }
            }
            m.start.push(rows);
            m.copies.push(Running::default());
        }
        m.now.clone_from(&m.start);
        m
    }

    /// A value no other row or moment has.
    fn value(&mut self) -> String {
        self.values += 1;
        format!("v{}", self.values)
    }

    /// A value sent, or a large one left out.
    fn sent(&mut self, left_out: u64) -> ColumnValue {
        if self.random.percent(left_out) {
            ColumnValue::Unchanged
        } else {
            ColumnValue::Text(self.value())
        }
    }

    fn image(&mut self, id: i64, left_out: u64) -> Row {
        let values = [self.sent(left_out), self.sent(left_out), self.sent(0)];
        row(id, values)
    }

    /// The keys the stalled transactions hold: no other transaction writes them.
    fn locked(&self) -> BTreeSet<(usize, i64)> {
        let stalled = self.log.iter().filter(|t| t.stalled);
        stalled
            .flat_map(|t| &t.changes)
            .flat_map(|e| {
                let t = usize::from(e.table == table(1));
                let images = e.before.iter().chain(&e.after);
                images.map(move |r| (t, key_of(r)))
            })
            .collect()
    }

    /// A transaction of one to five changes commits, perhaps stalled, perhaps begun long before.
    fn commit(&mut self) {
        let locked = self.locked();
        let xid = match self.open.first() {
            Some(xid) if self.random.percent(50) => *xid,
            _ => self.new_xid(),
        };
        self.open.remove(&xid);
        if self.random.percent(20) {
            let begun = self.new_xid();
            self.open.insert(begun);
        }
        let commit = 1000 * (self.log.len() as u64 + 1);
        let mut changes: Vec<CdcEvent> = vec![];
        for _ in 0..=self.random.below(5) {
            let t = self.random.below(2) as usize;
            let (id, to) = (self.key(), self.key());
            if locked.contains(&(t, id)) || locked.contains(&(t, to)) {
                continue;
            }
            let moves = to != id && self.random.percent(20);
            let wrote = if !self.now[t].contains_key(&id) {
                vec![(Op::Insert, None, Some(self.image(id, 0)))]
            } else if moves {
                let mut wrote = vec![];
                if self.now[t].contains_key(&to) {
                    wrote.push((Op::Delete, Some(id_only(to)), None));
                }
                let image = self.image(to, 80);
                wrote.push((Op::Update, Some(id_only(id)), Some(image)));
                wrote
            } else if self.random.percent(10) {
                vec![(Op::Delete, Some(id_only(id)), None)]
            } else {
                let left_out = [0, 60, 100][self.random.below(3) as usize];
                vec![(Op::Update, None, Some(self.image(id, left_out)))]
            };
            for (op, before, after) in wrote {
                let e = CdcEvent {
                    op,
                    table: table(t),
                    before,
                    after,
                    source_pos: SourcePosition::Pg(Lsn(commit)),
                    change_seq: SourceSeq::Pg(Lsn(commit - 900 + changes.len() as u64)),
                    xid,
                    commit_ts_micros: 1,
                };
                write(&mut self.now[t], &e);
                changes.push(e);
            }
        }
        let stalled = self.random.percent(25);
        self.log.push(Txn {
            xid,
            commit,
            stalled,
            changes,
        });
    }

    fn key(&mut self) -> i64 {
        1 + self.random.below(KEYS) as i64
    }

    fn new_xid(&mut self) -> u64 {
        self.next_xid += 1;
        self.next_xid - 1
    }

    /// The stream brings the next transaction.
    async fn deliver(&mut self) {
        let Some(txn) = self.log.get(self.delivered) else {
            return;
        };
        self.delivered += 1;
        let commit = SourcePosition::Pg(Lsn(txn.commit));
        let mut touched = Touched::default();
        self.acc.begin(txn.xid, commit.clone()).unwrap();
        for e in &txn.changes {
            let schema = self.schemas.iter().find(|s| *s.table() == e.table);
            touched.change(schema.unwrap(), e);
            self.acc.apply(e, Instant::now()).unwrap();
        }
        self.acc
            .commit(&boundary(txn.xid, commit), Instant::now())
            .unwrap();
        self.reconciler.applied(txn.xid, touched);
        if self.random.percent(50) {
            self.flush(false).await;
        }
    }

    async fn flush(&mut self, snapshot: bool) {
        let (changes, _) = self.acc.flush().into_changes();
        for mut c in changes {
            if snapshot {
                c.set_snapshot(None);
            }
            let marker = CommitMarker {
                owner_epoch: 1,
                committed_position: c.position().end.clone(),
                pipeline_id: "p".into(),
                pin: None,
                snapshot: None,
            };
            let TableChanges::Set(set) = c else {
                panic!("a mirror's changes")
            };
            self.sink.commit(set, marker).await.unwrap();
        }
        let places = [self.copies[0].place, self.copies[1].place];
        self.saved = [(self.delivered, places), self.saved[0]];
    }

    /// The worker stops and starts again: after its last flush saved its progress, or before.
    fn restart(&mut self) {
        let (delivered, places) = self.saved[self.random.below(2) as usize];
        self.saved = [(delivered, places); 2];
        self.delivered = delivered;
        let at = delivered
            .checked_sub(1)
            .map_or(1, |last| self.log[last].commit);
        self.acc = accumulator(&self.schemas, at);
        self.reconciler = Reconciler::default();
        let stalled: Vec<usize> = (0..self.log.len())
            .filter(|i| self.log[*i].stalled)
            .collect();
        for (copy, place) in self.copies.iter_mut().zip(places) {
            *copy = Running {
                place,
                read: None,
                waits_for: stalled.clone(),
            };
        }
    }

    /// The next step of a table's copy: its read is issued, or done, or emitted.
    async fn copy(&mut self, t: usize) {
        let copy = &self.copies[t];
        if copy.place.done || copy.waits_for.iter().any(|i| self.log[*i].stalled) {
            return;
        }
        match self.copies[t].read.take() {
            None => self.copies[t].read = Some(Read::Issued(self.reconciler.issue())),
            Some(Read::Issued(ticket)) if self.random.percent(10) => self.reconciler.cancel(ticket),
            Some(Read::Issued(ticket)) => {
                let (rows, visibility) = self.read(t);
                self.copies[t].read = Some(Read::Done(ticket, rows, visibility));
            }
            Some(Read::Done(ticket, rows, visibility)) => {
                self.emit(t, ticket, rows, &visibility).await;
            }
        }
    }

    fn read(&mut self, t: usize) -> (Vec<Row>, ChunkVisibility) {
        let mut rows = self.start[t].clone();
        for txn in self.log.iter().filter(|txn| !txn.stalled) {
            for e in txn.changes.iter().filter(|e| e.table == table(t)) {
                write(&mut rows, e);
            }
        }
        let stalled = self.log.iter().filter(|t| t.stalled).map(|t| t.xid);
        let xip: BTreeSet<u64> = stalled.chain(self.open.iter().copied()).collect();
        let visibility = ChunkVisibility::Xids(XidSnapshot {
            xmin: xip.first().copied().unwrap_or(self.next_xid),
            xmax: self.next_xid,
            xip: xip.into_iter().collect(),
        });
        self.seen.ahead += self.log[self.delivered..]
            .iter()
            .filter(|t| !t.stalled)
            .count();
        let rows = rows
            .range(self.copies[t].place.after + 1..)
            .take(CHUNK)
            .map(|(id, r)| row(*id, r.values.clone().map(ColumnValue::Text)))
            .collect();
        (rows, visibility)
    }

    async fn emit(
        &mut self,
        t: usize,
        ticket: Ticket,
        rows: Vec<Row>,
        visibility: &ChunkVisibility,
    ) {
        let keyed = rows
            .iter()
            .map(|r| (identity(&self.schemas[t], r).unwrap(), r.clone()))
            .collect();
        let kept = self
            .reconciler
            .reconcile(ticket, &table(t), Some(visibility), keyed)
            .expect("no columns change here");
        self.seen.dropped += rows.len() - kept.len();
        self.seen.completed += kept.iter().filter(|r| !rows.contains(r)).count();
        let ChunkVisibility::Xids(snapshot) = visibility;
        let to_come = self.log[self.delivered..].iter();
        for e in to_come
            .filter(|txn| snapshot.sees(txn.xid))
            .flat_map(|txn| &txn.changes)
            .filter(|e| e.table == table(t))
        {
            for id in e.before.iter().chain(&e.after).map(key_of) {
                if kept.iter().any(|r| key_of(r) == id) {
                    self.ahead.insert((t, id));
                }
            }
        }
        // As `Session::emit_snapshot` does it: the stream's changes first, and the chunk's place
        // saved with its rows.
        if !kept.is_empty() {
            self.flush(false).await;
        }
        match rows.last() {
            Some(last) => self.copies[t].place.after = key_of(last),
            None => self.copies[t].place.done = true,
        }
        if kept.is_empty() {
            self.flush(false).await;
            return;
        }
        let (made_at, made_seq) = self.acc.made_order();
        let at = self.acc.frontier().clone();
        self.acc.begin(0, at.clone()).unwrap();
        for row in kept {
            let e = CdcEvent {
                op: Op::Snapshot,
                table: table(t),
                before: None,
                after: Some(row),
                source_pos: made_at.clone(),
                change_seq: made_seq,
                xid: 0,
                commit_ts_micros: 1,
            };
            self.acc.apply(&e, Instant::now()).unwrap();
        }
        self.acc.commit(&boundary(0, at), Instant::now()).unwrap();
        self.flush(true).await;
    }

    async fn step(&mut self) {
        if self.random.percent(3) {
            self.restart();
        }
        match self.random.below(12) {
            0..=3 => self.commit(),
            4..=7 => self.deliver().await,
            8 => {
                let stalled: Vec<usize> = (0..self.log.len())
                    .filter(|i| self.log[*i].stalled)
                    .collect();
                if !stalled.is_empty() {
                    let i = self.random.below(stalled.len() as u64) as usize;
                    self.log[stalled[i]].stalled = false;
                }
            }
            n => self.copy(usize::from(n % 2 == 0)).await,
        }
    }

    /// Ends the history: every commit visible, every transaction delivered, both copies done.
    async fn finish(&mut self) {
        for txn in &mut self.log {
            txn.stalled = false;
        }
        while self.delivered < self.log.len() || self.copies.iter().any(|c| !c.place.done) {
            match self.random.below(3) {
                0 => self.deliver().await,
                n => self.copy(n as usize - 1).await,
            }
        }
        self.flush(false).await;
    }

    fn lake(&self, t: usize) -> BTreeMap<i64, [Option<String>; 3]> {
        let Some(b) = self.sink.content(&table(t)) else {
            return BTreeMap::new();
        };
        let ids = b.column_by_name("id").unwrap();
        let ids = ids.as_primitive::<Int64Type>();
        let value = |name: &str, i: usize| {
            let c = b.column_by_name(name).unwrap().as_string::<i32>();
            c.is_valid(i).then(|| c.value(i).to_owned())
        };
        (0..b.num_rows())
            .map(|i| (ids.value(i), COLUMNS.map(|name| value(name, i))))
            .collect()
    }

    fn check(&mut self, seed: u64) {
        for t in 0..TABLES.len() {
            let lake = self.lake(t);
            let keys: Vec<&i64> = lake.keys().collect();
            let want: Vec<&i64> = self.now[t].keys().collect();
            assert_eq!(keys, want, "history {seed}, table {}: its keys", TABLES[t]);
            for (id, row) in &self.now[t] {
                for (i, name) in COLUMNS.iter().enumerate() {
                    let have = lake[id][i].as_deref();
                    if have.is_none() && row.lost[i] {
                        self.seen.lost += 1;
                        continue;
                    }
                    if row.lost[i] && self.ahead.contains(&(t, *id)) {
                        self.seen.gap += usize::from(have != Some(row.values[i].as_str()));
                        continue;
                    }
                    assert_eq!(
                        have,
                        Some(row.values[i].as_str()),
                        "history {seed}, table {}, row {id}: {name}",
                        TABLES[t]
                    );
                }
            }
        }
    }
}

fn accumulator(schemas: &[TableSchema], from: u64) -> Accumulator {
    let lineage = Lineage {
        source_db: "db".into(),
        pipeline: "p".into(),
    };
    let policy = FlushPolicy {
        seconds: None,
        rows: None,
        bytes: None,
    };
    let from = SourcePosition::Pg(Lsn(from));
    let mut acc = Accumulator::new(lineage, policy, from, WriteMode::Mirror);
    for s in schemas {
        acc.add_table(s.clone(), &[]).unwrap();
    }
    acc
}

fn boundary(xid: u64, commit_pos: SourcePosition) -> TransactionBoundary {
    TransactionBoundary {
        xid,
        commit_pos,
        commit_ts_micros: 1,
        commit_seq: None,
    }
}

#[tokio::test]
async fn after_the_copy_the_lake_is_the_source() {
    let mut seen = Seen::default();
    for seed in 1..=HISTORIES {
        let mut m = Model::new(seed).await;
        m.seen = seen;
        for _ in 0..STEPS {
            m.step().await;
        }
        m.finish().await;
        m.check(seed);
        seen = m.seen;
    }
    // The histories met what they are for.
    assert!(
        seen.dropped > 100 && seen.completed > 50 && seen.ahead > 100 && seen.lost > 100,
        "{seen:?}"
    );
}
