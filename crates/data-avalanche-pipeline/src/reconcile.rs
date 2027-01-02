//! A snapshot chunk against the stream (DA-SNAP-9, Data-Flow Phase 1). A chunk row must not undo
//! a change the pipeline already took from the stream. That can happen when the chunk's read
//! didn't see the change's transaction: it committed after the read started, or it was committed
//! and decoded but not yet visible (a synchronous commit waiting for its standby, measured on
//! PostgreSQL 18).
//!
//! The reconciler logs the transactions applied from the stream while a snapshot runs, with the
//! keys they wrote in the tables being snapshotted. Before a chunk is emitted, its rows for keys
//! that a logged transaction wrote, and that the chunk's read didn't see, are dropped: the stream
//! already has those keys. A logged TRUNCATE the read didn't see drops the whole chunk.
//!
//! A logged transaction is kept until a chunk proves it visible, and until every chunk still
//! being read was issued after that proof: a read that starts later sees what an earlier read
//! saw. A source that can't say what a chunk's read saw ([`Chunk::visibility`] `None`) gets the
//! window rule: the transactions applied after the chunk was issued.
//!
//! A key is logged under its latest writer only (DA-SNAP-11): a chunk row for the key is kept
//! only when the read saw that writer, and then it holds the latest change already, so an older
//! writer of the key decides nothing. The log holds each key written once, however often it is
//! written while a read waits.
//!
//! An update can leave a large value out (PostgreSQL's unchanged TOAST): the sink then has NULL
//! for a row not copied yet, and the chunk's row holds the only copy (DA-SNAP-34). So the log
//! keeps, with a key whose writers all left some column out, the row as they made it. In place of
//! the dropped chunk row goes that image, whole, with the missing values from the chunk's row:
//! the read saw none of those writers, and none of them changed these values.
//! - A value one logged writer sent isn't missing: a later image that leaves it out takes it
//!   from the image before. Once nothing is missing the image goes.
//! - A chunk's row completes an image only when it is the same row, under the same columns. After
//!   a move onto the key, or a change of the table's columns, that holds only for a read that saw
//!   it happen: one that missed the move read another row there, which is only dropped; one
//!   that missed the change is read again. That is rare where the source locks the table before
//!   the read's snapshot, as PostgreSQL's does when the role may.
//!
//! The images are all that the log keeps of the rows, so they bound its memory beyond the keys:
//! one per key whose writers all left a value out, without that value, until a read proves
//! the key's latest writer visible.
//!
//! [`Chunk::visibility`]: data_avalanche_core::Chunk::visibility

use std::collections::{BTreeMap, BTreeSet, HashMap};

use data_avalanche_core::{CdcEvent, ChunkVisibility, ColumnValue, Op, Row, TableRef, TableSchema};

use crate::ReconcileLog;
use crate::buffer::{Key, identity};

/// What one stream transaction did to a key.
#[derive(Debug)]
enum Wrote {
    /// It sent the whole row, or took it away: a chunk's row has nothing to add.
    Whole,
    /// It updated the row in place and left values out: they are still unchanged in the image.
    Part(Row),
    /// A chunk's row read before it isn't the key's row after it.
    Broke(Break),
}

/// Why a chunk's row read before a transaction can't complete an image made after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Break {
    /// Another row was moved onto the key, with values left out.
    Moved,
    /// The table's columns changed.
    Columns,
}

/// What one stream transaction wrote in the tables being snapshotted.
#[derive(Debug, Default)]
pub(crate) struct Touched {
    keys: HashMap<TableRef, HashMap<Key, Wrote>>,
    pub truncated: BTreeSet<TableRef>,
}

impl Touched {
    /// A change of a table with `schema`.
    pub fn change(&mut self, schema: &TableSchema, e: &CdcEvent) {
        let before = e.before.as_ref().and_then(|row| identity(schema, row));
        let after = e.after.as_ref().and_then(|row| identity(schema, row));
        let moved = before.is_some() && before != after;
        if let Some(old) = before.filter(|_| moved) {
            self.wrote(&e.table, old, Wrote::Whole);
        }
        if let (Some(key), Some(row)) = (after, &e.after) {
            let wrote = match left_out(e.op, row, e.before.as_ref()) {
                None => Wrote::Whole,
                Some(_) if moved => Wrote::Broke(Break::Moved),
                Some(image) => Wrote::Part(image),
            };
            self.wrote(&e.table, key, wrote);
        }
    }

    fn wrote(&mut self, table: &TableRef, key: Key, next: Wrote) {
        let keys = self.keys.entry(table.clone()).or_default();
        let now = match (keys.remove(&key), next) {
            (Some(Wrote::Part(older)), Wrote::Part(row)) => {
                let image = completed(row, &older);
                if lacks_values(&image) {
                    Wrote::Part(image)
                } else {
                    Wrote::Whole
                }
            }
            (Some(before), Wrote::Part(_)) => before,
            (_, next) => next,
        };
        keys.insert(key, now);
    }

    /// The columns of `table` change here.
    pub fn columns_changed(&mut self, table: &TableRef) {
        for wrote in self
            .keys
            .get_mut(table)
            .into_iter()
            .flat_map(HashMap::values_mut)
        {
            *wrote = Wrote::Broke(Break::Columns);
        }
    }
}

/// The image of an update that left values out, those its before-image sent (REPLICA IDENTITY
/// FULL) put in; `None` when nothing is left out.
fn left_out(op: Op, after: &Row, before: Option<&Row>) -> Option<Row> {
    if op != Op::Update || !lacks_values(after) {
        return None;
    }
    let image = match before {
        Some(before) => completed(after.clone(), before),
        None => after.clone(),
    };
    lacks_values(&image).then_some(image)
}

fn lacks_values(row: &Row) -> bool {
    row.0.iter().any(|(_, v)| *v == ColumnValue::Unchanged)
}

/// `row` with each value it left out taken from `from`, by column name.
fn completed(mut row: Row, from: &Row) -> Row {
    for (name, value) in &mut row.0 {
        if *value == ColumnValue::Unchanged
            && let Some(v) = from.get(name)
        {
            *value = v.clone();
        }
    }
    row
}

/// What a chunk's row still has to add to a logged key's row (DA-SNAP-34).
#[derive(Debug)]
struct Missing {
    /// The row as the logged writers made it, the values they all left out still unchanged;
    /// `None` while the latest writer is `since`'s: a read that saw it has the row already.
    image: Option<Row>,
    /// Only the row of a read that saw this transaction completes the image.
    since: Option<Since>,
}

#[derive(Debug, Clone, Copy)]
struct Since {
    at: u64,
    xid: u64,
    why: Break,
}

impl Missing {
    /// After the transaction `xid`, applied at `at`, wrote the key. `before` is what was missing
    /// then: outer `None` when no logged transaction had written the key, inner when nothing was.
    fn after(before: Option<Option<Self>>, wrote: Wrote, at: u64, xid: u64) -> Option<Self> {
        match (wrote, before) {
            (Wrote::Whole, _) | (Wrote::Part(_), Some(None)) => None,
            (Wrote::Broke(why), _) => Some(Self {
                image: None,
                since: Some(Since { at, xid, why }),
            }),
            (Wrote::Part(row), None) => Some(Self {
                image: Some(row),
                since: None,
            }),
            (Wrote::Part(row), Some(Some(missing))) => {
                let image = match &missing.image {
                    Some(older) => completed(row, older),
                    None => row,
                };
                lacks_values(&image).then_some(Self {
                    image: Some(image),
                    since: missing.since,
                })
            }
        }
    }
}

/// One chunk read in progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Ticket {
    id: u64,
    issued: u64,
}

#[derive(Debug)]
struct Entry {
    /// When it was applied, on the reconciler's clock.
    at: u64,
    xid: u64,
    /// The keys it is the latest writer of.
    keys: HashMap<TableRef, HashMap<Key, Option<Missing>>>,
    truncated: BTreeSet<TableRef>,
    /// When a chunk first proved it visible.
    seen: Option<u64>,
}

impl Entry {
    fn is_empty(&self) -> bool {
        self.keys.is_empty() && self.truncated.is_empty()
    }

    fn key_count(&self) -> usize {
        self.keys.values().map(HashMap::len).sum()
    }
}

#[derive(Debug, Default)]
pub(crate) struct Reconciler {
    /// Orders applies, issues and reconciliations.
    clock: u64,
    next_id: u64,
    log: Vec<Entry>,
    /// The keys the log's entries hold, summed.
    keys: usize,
    /// The chunks being read: id → when issued.
    outstanding: BTreeMap<u64, u64>,
    /// Each logged key's latest writer, by its `at`.
    writers: HashMap<(TableRef, Key), u64>,
}

impl Reconciler {
    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    /// A stream transaction the pipeline applied.
    pub fn applied(&mut self, xid: u64, touched: Touched) {
        let at = self.tick();
        let mut keys: HashMap<TableRef, HashMap<Key, Option<Missing>>> = HashMap::new();
        for (table, wrote) in touched.keys {
            let logged = keys.entry(table.clone()).or_default();
            for (key, wrote) in wrote {
                let before = self
                    .writers
                    .insert((table.clone(), key.clone()), at)
                    .and_then(|older| self.forget(older, &table, &key));
                logged.insert(key, Missing::after(before, wrote, at, xid));
            }
        }
        let entry = Entry {
            at,
            xid,
            keys,
            truncated: touched.truncated,
            seen: None,
        };
        if !entry.is_empty() {
            self.keys += entry.key_count();
            self.log.push(entry);
        }
    }

    /// Takes `key` of `table` out of the entry applied at `at`, and returns what was missing of
    /// its row; an entry left with nothing goes.
    fn forget(&mut self, at: u64, table: &TableRef, key: &Key) -> Option<Option<Missing>> {
        let i = self.log.binary_search_by_key(&at, |e| e.at).ok()?;
        let e = &mut self.log[i];
        let keys = e.keys.get_mut(table)?;
        let missing = keys.remove(key)?;
        self.keys -= 1;
        if keys.is_empty() {
            e.keys.remove(table);
        }
        if e.is_empty() {
            self.log.remove(i);
        }
        Some(missing)
    }

    /// The columns of `table` changed: an image made before has others than the chunks read from
    /// now on.
    pub fn columns_changed(&mut self, table: &TableRef) {
        for e in &mut self.log {
            let since = Since {
                at: e.at,
                xid: e.xid,
                why: Break::Columns,
            };
            for missing in e
                .keys
                .get_mut(table)
                .into_iter()
                .flat_map(HashMap::values_mut)
            {
                *missing = Some(Missing {
                    image: None,
                    since: Some(since),
                });
            }
        }
    }

    /// A chunk read starts.
    pub fn issue(&mut self) -> Ticket {
        let issued = self.tick();
        self.next_id += 1;
        self.outstanding.insert(self.next_id, issued);
        Ticket {
            id: self.next_id,
            issued,
        }
    }

    /// A chunk read failed: nothing of it is emitted.
    pub fn cancel(&mut self, ticket: Ticket) {
        self.outstanding.remove(&ticket.id);
    }

    /// The rows a chunk of `table` adds: those the stream holds no newer change for, and the
    /// images completed from those it does (DA-SNAP-34). Called when the chunk is emitted, so it
    /// counts every transaction applied until then. `None`: the chunk must be read again.
    pub fn reconcile(
        &mut self,
        ticket: Ticket,
        table: &TableRef,
        visibility: Option<&ChunkVisibility>,
        rows: Vec<(Key, Row)>,
    ) -> Option<Vec<Row>> {
        self.outstanding.remove(&ticket.id);
        let now = self.tick();
        let hidden = |at: u64, xid: u64| match visibility {
            Some(ChunkVisibility::Xids(s)) => !s.sees(xid),
            None => at > ticket.issued,
        };
        let mut stale: HashMap<&Key, Option<&Missing>> = HashMap::new();
        let mut truncated = false;
        for e in &mut self.log {
            if hidden(e.at, e.xid) {
                truncated |= e.truncated.contains(table);
                if let Some(keys) = e.keys.get(table) {
                    stale.extend(keys.iter().map(|(k, m)| (k, m.as_ref())));
                }
            } else if visibility.is_some() {
                e.seen.get_or_insert(now);
            }
        }
        let rows = if truncated { vec![] } else { rows };
        let mut kept = Vec::with_capacity(rows.len());
        for (key, row) in rows {
            match stale.get(&key) {
                None => kept.push(row),
                Some(None) => {}
                Some(Some(missing)) => match (&missing.since, &missing.image) {
                    (Some(s), _) if hidden(s.at, s.xid) => match s.why {
                        Break::Moved => {}
                        Break::Columns => return None,
                    },
                    (_, Some(image)) => kept.push(completed(image.clone(), &row)),
                    // The latest writer is `since`'s, and the read missed it: matched above.
                    (_, None) => {}
                },
            }
        }
        let horizon = self.outstanding.values().min().copied().unwrap_or(u64::MAX);
        let keys = &mut self.keys;
        let writers = &mut self.writers;
        self.log.retain(|e| {
            let keep = match visibility {
                Some(_) => e.seen.is_none_or(|seen| seen >= horizon),
                None => e.at >= horizon,
            };
            if !keep {
                *keys -= e.key_count();
                for (table, ks) in &e.keys {
                    for k in ks.keys() {
                        writers.remove(&(table.clone(), k.clone()));
                    }
                }
            }
            keep
        });
        Some(kept)
    }

    /// No snapshot runs any more: nothing needs the log.
    pub fn clear(&mut self) {
        self.log.clear();
        self.keys = 0;
        self.outstanding.clear();
        self.writers.clear();
    }

    /// The log's size: its transactions and their keys.
    pub fn size(&self) -> ReconcileLog {
        ReconcileLog {
            entries: self.log.len(),
            keys: self.keys,
        }
    }

    #[cfg(test)]
    fn logged(&self) -> Vec<u64> {
        self.log.iter().map(|e| e.xid).collect()
    }
}

#[cfg(test)]
mod model;

#[cfg(test)]
mod tests {
    use data_avalanche_core::position::Lsn;
    use data_avalanche_core::{
        ColumnSchema, ColumnValueType, SourcePosition, SourceSeq, XidSnapshot,
    };

    use super::*;
    use crate::test_support::{row, schema, t};

    impl Reconciler {
        /// [`Self::reconcile`] of a chunk that needn't be read again.
        fn kept(
            &mut self,
            ticket: Ticket,
            table: &TableRef,
            visibility: Option<&ChunkVisibility>,
            rows: Vec<(Key, Row)>,
        ) -> Vec<Row> {
            self.reconcile(ticket, table, visibility, rows)
                .expect("not to be read again")
        }
    }

    fn key(id: i64) -> Key {
        identity(&schema("a"), &row(id, "x")).unwrap()
    }

    fn chunk(ids: &[i64]) -> Vec<(Key, Row)> {
        ids.iter().map(|&id| (key(id), row(id, "snap"))).collect()
    }

    fn ids(rows: &[Row]) -> Vec<i64> {
        rows.iter()
            .map(|r| match r.get("id") {
                Some(ColumnValue::Int64(i)) => *i,
                other => panic!("{other:?}"),
            })
            .collect()
    }

    fn wrote(table: &str, ids: &[i64]) -> Touched {
        let mut t = Touched::default();
        for &id in ids {
            t.wrote(&TableRef::new("public", table), key(id), Wrote::Whole);
        }
        t
    }

    /// A snapshot that sees every transaction below `xmax` except `xip`.
    fn snap(xmax: u64, xip: &[u64]) -> ChunkVisibility {
        ChunkVisibility::Xids(XidSnapshot {
            xmin: xip.iter().copied().min().unwrap_or(xmax),
            xmax,
            xip: xip.to_vec(),
        })
    }

    #[test]
    fn a_change_the_read_didnt_see_drops_its_rows() {
        let mut r = Reconciler::default();
        let c = r.issue();
        r.applied(700, wrote("a", &[2]));
        let kept = r.kept(c, &t("a"), Some(&snap(700, &[])), chunk(&[1, 2, 3]));
        assert_eq!(ids(&kept), [1, 3], "700 committed after the read began");
    }

    #[test]
    fn a_change_applied_before_the_issue_but_still_invisible_drops_its_rows() {
        let mut r = Reconciler::default();
        r.applied(700, wrote("a", &[2]));
        let c = r.issue();
        let kept = r.kept(c, &t("a"), Some(&snap(701, &[700])), chunk(&[1, 2]));
        assert_eq!(
            ids(&kept),
            [1],
            "a synchronous commit decoded before it was visible"
        );
        assert_eq!(r.logged(), [700], "kept until a read sees it");
    }

    #[test]
    fn a_change_the_read_saw_keeps_the_rows_and_goes() {
        let mut r = Reconciler::default();
        r.applied(700, wrote("a", &[2]));
        let c = r.issue();
        let kept = r.kept(c, &t("a"), Some(&snap(701, &[])), chunk(&[1, 2]));
        assert_eq!(ids(&kept), [1, 2]);
        assert!(r.logged().is_empty(), "seen, and no read is open");
    }

    #[test]
    fn an_unseen_truncate_drops_the_chunk() {
        let mut r = Reconciler::default();
        let c = r.issue();
        let mut tr = Touched::default();
        tr.truncated.insert(t("a"));
        r.applied(700, tr);
        let kept = r.kept(c, &t("a"), Some(&snap(700, &[])), chunk(&[1, 2]));
        assert!(kept.is_empty());
    }

    #[test]
    fn another_tables_keys_dont_drop_rows() {
        let mut r = Reconciler::default();
        let c = r.issue();
        r.applied(700, wrote("b", &[1]));
        let kept = r.kept(c, &t("a"), Some(&snap(700, &[])), chunk(&[1]));
        assert_eq!(ids(&kept), [1]);
    }

    /// D was issued before C proved 700 visible, so D's read may be older than C's: 700 stays
    /// until D is reconciled.
    #[test]
    fn a_proof_covers_only_the_reads_issued_after_it() {
        let mut r = Reconciler::default();
        r.applied(700, wrote("a", &[2]));
        let d = r.issue();
        let c = r.issue();
        let kept = r.kept(c, &t("a"), Some(&snap(701, &[])), chunk(&[2]));
        assert_eq!(ids(&kept), [2]);
        assert_eq!(r.logged(), [700], "D is still being read");
        let kept = r.kept(d, &t("a"), Some(&snap(701, &[700])), chunk(&[2, 3]));
        assert_eq!(ids(&kept), [3], "D's read didn't see 700");
        assert!(r.logged().is_empty());
    }

    #[test]
    fn a_failed_read_doesnt_hold_the_log() {
        let mut r = Reconciler::default();
        r.applied(700, wrote("a", &[2]));
        let d = r.issue();
        let c = r.issue();
        r.kept(c, &t("a"), Some(&snap(701, &[])), chunk(&[]));
        r.cancel(d);
        let e = r.issue();
        r.kept(e, &t("a"), Some(&snap(701, &[])), chunk(&[]));
        assert!(r.logged().is_empty());
    }

    /// The log's size counts its transactions and their keys, and follows the pruning.
    #[test]
    fn the_logs_size_follows_its_entries() {
        let mut r = Reconciler::default();
        let c = r.issue();
        r.applied(700, wrote("a", &[1, 2]));
        r.applied(701, wrote("a", &[3, 4]));
        r.applied(702, Touched::default());
        assert_eq!(
            r.size(),
            ReconcileLog {
                entries: 2,
                keys: 4
            }
        );
        r.kept(c, &t("a"), Some(&snap(701, &[])), chunk(&[]));
        assert_eq!(
            r.size(),
            ReconcileLog {
                entries: 1,
                keys: 2
            },
            "700 proven visible"
        );
        r.clear();
        assert_eq!(r.size(), ReconcileLog::default());
    }

    #[test]
    fn without_visibility_the_changes_applied_after_the_issue_drop_their_rows() {
        let mut r = Reconciler::default();
        r.applied(700, wrote("a", &[1]));
        let c = r.issue();
        r.applied(701, wrote("a", &[2]));
        let kept = r.kept(c, &t("a"), None, chunk(&[1, 2, 3]));
        assert_eq!(ids(&kept), [1, 3]);
        assert!(r.logged().is_empty(), "no read is open");
    }

    /// DA-SNAP-11: a key is logged under its latest writer only, so the log holds each key
    /// once however often it is written while the reads wait.
    #[test]
    fn a_key_written_again_is_logged_once_under_its_latest_writer() {
        let mut r = Reconciler::default();
        for xid in 700..800 {
            r.applied(xid, wrote("a", &[1, 2]));
        }
        r.applied(800, wrote("b", &[1]));
        assert_eq!(
            r.size(),
            ReconcileLog {
                entries: 2,
                keys: 3
            }
        );
        assert_eq!(r.logged(), [799, 800]);
        let c = r.issue();
        let kept = r.kept(c, &t("a"), Some(&snap(801, &[799])), chunk(&[1, 2, 3]));
        assert_eq!(ids(&kept), [3], "the latest writer wasn't seen");
        let c = r.issue();
        let kept = r.kept(c, &t("a"), Some(&snap(801, &[])), chunk(&[1, 2, 3]));
        assert_eq!(
            ids(&kept),
            [1, 2, 3],
            "the latest writer was seen: its rows are current"
        );
        assert!(r.logged().is_empty());
        r.applied(900, wrote("a", &[1]));
        assert_eq!(
            r.logged(),
            [900],
            "a key whose writer went is logged afresh"
        );
    }

    /// A writer that keeps some of its keys stays, with those keys.
    #[test]
    fn a_writer_keeps_the_keys_no_later_one_wrote() {
        let mut r = Reconciler::default();
        r.applied(700, wrote("a", &[1, 2]));
        r.applied(701, wrote("a", &[2]));
        assert_eq!(r.logged(), [700, 701]);
        assert_eq!(r.size().keys, 2);
        let c = r.issue();
        let kept = r.kept(c, &t("a"), Some(&snap(702, &[700])), chunk(&[1, 2]));
        assert_eq!(ids(&kept), [2], "700 still drops key 1; 701 was seen");
    }

    /// `public.a` with two large values, `a` and `b`, and a small one, `n`.
    fn large() -> TableSchema {
        let text = |name| ColumnSchema::new(name, ColumnValueType::Text, "text");
        TableSchema::new(
            t("a"),
            vec![
                ColumnSchema::new("id", ColumnValueType::Int64, "bigint").not_null(),
                text("a"),
                text("b"),
                text("n"),
            ],
            vec!["id".into()],
        )
        .unwrap()
    }

    /// A row of [`large`]; a value `~` is left out.
    fn image(id: i64, values: [&str; 3]) -> Row {
        let value = |v: &str| match v {
            "~" => ColumnValue::Unchanged,
            v => ColumnValue::Text(v.into()),
        };
        let [a, b, n] = values.map(value);
        Row(vec![
            ("id".into(), ColumnValue::Int64(id)),
            ("a".into(), a),
            ("b".into(), b),
            ("n".into(), n),
        ])
    }

    fn event(op: Op, before: Option<Row>, after: Option<Row>) -> CdcEvent {
        CdcEvent {
            op,
            table: t("a"),
            before,
            after,
            source_pos: SourcePosition::Pg(Lsn(1)),
            change_seq: SourceSeq::Pg(Lsn(1)),
            xid: 1,
            commit_ts_micros: 1,
        }
    }

    fn id_only(id: i64) -> Row {
        Row(vec![("id".into(), ColumnValue::Int64(id))])
    }

    fn insert(id: i64, values: [&str; 3]) -> CdcEvent {
        event(Op::Insert, None, Some(image(id, values)))
    }

    fn update(id: i64, values: [&str; 3]) -> CdcEvent {
        event(Op::Update, None, Some(image(id, values)))
    }

    fn moves(from: i64, to: i64, values: [&str; 3]) -> CdcEvent {
        event(Op::Update, Some(id_only(from)), Some(image(to, values)))
    }

    fn delete(id: i64) -> CdcEvent {
        event(Op::Delete, Some(id_only(id)), None)
    }

    fn changes(events: &[CdcEvent]) -> Touched {
        let mut touched = Touched::default();
        for e in events {
            touched.change(&large(), e);
        }
        touched
    }

    /// What a chunk holding row 1 as `("A", "B", "0")` adds, read before every one of `txns`.
    fn added(txns: &[&[CdcEvent]]) -> Vec<Row> {
        let mut r = Reconciler::default();
        let c = r.issue();
        for (xid, events) in (700..).zip(txns) {
            r.applied(xid, changes(events));
        }
        r.kept(c, &t("a"), Some(&snap(700, &[])), chunk_of_one())
    }

    fn chunk_of_one() -> Vec<(Key, Row)> {
        vec![(key(1), image(1, ["A", "B", "0"]))]
    }

    /// DA-SNAP-34: the values no update sent come from the chunk, the others from the latest
    /// update that sent them, in one transaction as in several.
    #[test]
    fn updates_that_left_values_out_take_them_from_the_chunks_row() {
        let whole = |values| vec![image(1, values)];
        type Case<'a> = (&'a str, Vec<CdcEvent>, Vec<Row>);
        let cases: Vec<Case<'_>> = vec![
            (
                "one",
                vec![update(1, ["~", "~", "1"])],
                whole(["A", "B", "1"]),
            ),
            (
                "two",
                vec![update(1, ["~", "~", "1"]), update(1, ["~", "~", "2"])],
                whole(["A", "B", "2"]),
            ),
            (
                "a later one sends one of the two",
                vec![
                    update(1, ["~", "~", "1"]),
                    update(1, ["a", "~", "2"]),
                    update(1, ["~", "~", "3"]),
                ],
                whole(["a", "B", "3"]),
            ),
            (
                "a whole one first: the sink has its values",
                vec![update(1, ["a", "b", "1"]), update(1, ["~", "~", "2"])],
                vec![],
            ),
            (
                "a whole one last",
                vec![update(1, ["~", "~", "1"]), update(1, ["a", "b", "2"])],
                vec![],
            ),
            (
                "whole between them",
                vec![update(1, ["a", "~", "1"]), update(1, ["~", "b", "2"])],
                vec![],
            ),
            ("a delete", vec![delete(1)], vec![]),
            (
                "a delete after one",
                vec![update(1, ["~", "~", "1"]), delete(1)],
                vec![],
            ),
            (
                "a move away after one",
                vec![update(1, ["~", "~", "1"]), moves(1, 9, ["~", "~", "2"])],
                vec![],
            ),
            (
                "a delete, then an insert, then one",
                vec![
                    delete(1),
                    insert(1, ["a", "b", "1"]),
                    update(1, ["~", "~", "2"]),
                ],
                vec![],
            ),
            (
                "another row moved onto the key, then one",
                vec![
                    delete(1),
                    moves(2, 1, ["~", "~", "1"]),
                    update(1, ["~", "b", "2"]),
                ],
                vec![],
            ),
        ];
        for (name, events, want) in cases {
            let each: Vec<&[CdcEvent]> = events.chunks(1).collect();
            assert_eq!(added(&each), want, "{name}, a transaction each");
            assert_eq!(added(&[&events]), want, "{name}, one transaction");
        }
    }

    /// REPLICA IDENTITY FULL: the before-image has the value, and the stream's row is whole.
    #[test]
    fn a_value_the_before_image_sent_isnt_missing() {
        let e = event(
            Op::Update,
            Some(image(1, ["A", "B", "0"])),
            Some(image(1, ["~", "~", "1"])),
        );
        assert!(added(&[&[e]]).is_empty());
    }

    /// The chunk read the key after 700 put its row there, and missed only 701: it holds that
    /// row, and the value 700 left out.
    #[test]
    fn a_read_that_saw_the_move_completes_the_moved_row() {
        let mut r = Reconciler::default();
        r.applied(700, changes(&[delete(1), moves(2, 1, ["~", "~", "0"])]));
        let c = r.issue();
        r.applied(701, changes(&[update(1, ["~", "b", "1"])]));
        let kept = r.kept(c, &t("a"), Some(&snap(701, &[])), chunk_of_one());
        assert_eq!(kept, [image(1, ["A", "b", "1"])]);
    }

    /// An image goes with its entry: a later update is completed afresh.
    #[test]
    fn an_update_the_read_saw_leaves_its_values_to_the_chunks_row() {
        let mut r = Reconciler::default();
        r.applied(700, changes(&[update(1, ["old", "~", "1"])]));
        let c = r.issue();
        let kept = r.kept(c, &t("a"), Some(&snap(701, &[])), chunk_of_one());
        assert_eq!(kept, [image(1, ["A", "B", "0"])], "the row as read");
        let c = r.issue();
        r.applied(701, changes(&[update(1, ["~", "~", "2"])]));
        let kept = r.kept(c, &t("a"), Some(&snap(701, &[])), chunk_of_one());
        assert_eq!(kept, [image(1, ["A", "B", "2"])]);
    }

    #[test]
    fn without_visibility_an_update_after_the_issue_is_completed() {
        let mut r = Reconciler::default();
        let c = r.issue();
        r.applied(700, changes(&[update(1, ["~", "b", "1"])]));
        let kept = r.kept(c, &t("a"), None, chunk_of_one());
        assert_eq!(kept, [image(1, ["A", "b", "1"])]);
    }

    /// An image made under other columns doesn't fit the chunk's row: a read that missed the
    /// change it came from is done again, and one that saw it completes what came since.
    #[test]
    fn a_chunk_that_missed_a_change_under_the_old_columns_is_read_again() {
        let mut r = Reconciler::default();
        r.applied(700, changes(&[update(1, ["~", "~", "1"])]));
        r.columns_changed(&t("b"));
        r.columns_changed(&t("a"));
        r.applied(701, changes(&[update(1, ["~", "b", "2"])]));
        let size = r.size();
        let c = r.issue();
        let read = r.reconcile(c, &t("a"), Some(&snap(700, &[])), chunk_of_one());
        assert_eq!(read, None);
        assert_eq!(r.size(), size, "the log stays");
        let c = r.issue();
        let other_key = vec![(key(2), image(2, ["A", "B", "0"]))];
        let kept = r.kept(c, &t("a"), Some(&snap(700, &[])), other_key.clone());
        assert_eq!(kept, [other_key[0].1.clone()], "only the key's own chunk");
        let c = r.issue();
        let kept = r.kept(c, &t("a"), Some(&snap(701, &[])), chunk_of_one());
        assert_eq!(kept, [image(1, ["A", "b", "2"])]);
    }

    /// The columns change inside the transaction that wrote the key.
    #[test]
    fn a_change_of_columns_inside_a_transaction_breaks_its_images() {
        let mut touched = changes(&[update(1, ["~", "~", "1"]), delete(2)]);
        touched.columns_changed(&t("a"));
        touched.change(&large(), &update(1, ["~", "~", "2"]));
        touched.change(&large(), &insert(2, ["a", "b", "2"]));
        let mut r = Reconciler::default();
        r.applied(700, touched);
        let c = r.issue();
        let read = r.reconcile(c, &t("a"), Some(&snap(700, &[])), chunk_of_one());
        assert_eq!(read, None);
        let c = r.issue();
        let two = vec![(key(2), image(2, ["A", "B", "0"]))];
        let kept = r.kept(c, &t("a"), Some(&snap(700, &[])), two);
        assert!(kept.is_empty(), "a whole row under the new columns");
    }
}
