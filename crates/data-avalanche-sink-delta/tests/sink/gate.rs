//! The node's MERGE gate (config §6.9): `off`, a number of MERGEs, or `auto`'s byte budget, in
//! arrival order; and a sink's MERGE waits at it and says how long.

use std::sync::Arc;
use std::time::Duration;

use data_avalanche_core::{CommitOutcome, Sink};
use data_avalanche_sink_delta::{DeltaLocation, MergeGate, MergeLimit, TableDefaults, node_memory};
use futures_util::FutureExt;

use crate::common::{commit, cs, items, sink, spec, upserts};

#[test]
fn off_admits_every_merge_at_once() {
    let gate = MergeGate::new(MergeLimit::Off, Some(2048));
    let held: Vec<_> = (0..64)
        .map(|_| gate.admit(u64::MAX).now_or_never().expect("admitted"))
        .collect();
    assert!(held.iter().all(|p| p.waited() == Duration::ZERO));
}

/// Under `off` a MERGE never waits for the line, even with one already in it (a reload from a number).
#[test]
fn under_off_no_merge_waits_for_the_line() {
    let gate = MergeGate::new(MergeLimit::Count(1), None);
    let a = gate.admit(0).now_or_never().expect("the first");
    let mut b = Box::pin(gate.admit(0));
    assert!((&mut b).now_or_never().is_none(), "a second waits");
    gate.set(MergeLimit::Off);
    let c = gate.admit(0).now_or_never().expect("off admits at once");
    assert_eq!(c.waited(), Duration::ZERO);
    assert!(b.now_or_never().is_some(), "and the one waiting");
    drop(a);
}

/// `auto` without the node's memory is no limit, as `off`: a MERGE doesn't wait for the line.
#[test]
fn under_auto_without_the_nodes_memory_no_merge_waits_for_the_line() {
    let gate = MergeGate::new(MergeLimit::Count(1), None);
    let a = gate.admit(0).now_or_never().expect("the first");
    let mut b = Box::pin(gate.admit(0));
    assert!((&mut b).now_or_never().is_none(), "a second waits");
    gate.set(MergeLimit::Auto);
    let c = gate
        .admit(u64::MAX)
        .now_or_never()
        .expect("auto, with no budget, admits at once");
    assert_eq!(c.waited(), Duration::ZERO);
    assert!(b.now_or_never().is_some(), "and the one waiting");
    drop(a);
}

#[test]
fn a_number_admits_that_many_and_the_next_when_one_ends() {
    let gate = MergeGate::new(MergeLimit::Count(2), None);
    let a = gate.admit(0).now_or_never().expect("the first");
    let _b = gate.admit(0).now_or_never().expect("the second");
    let mut c = Box::pin(gate.admit(0));
    assert!((&mut c).now_or_never().is_none(), "a third waits");
    drop(a);
    assert!(c.now_or_never().is_some(), "and goes when one ends");
}

/// Half the node's memory is the budget; a MERGE weighs three times its table's bytes.
#[test]
fn auto_weighs_a_merge_at_three_times_its_table() {
    let gate = MergeGate::new(MergeLimit::Auto, Some(2048));
    assert_eq!(gate.budget(), Some(1024));
    let _a = gate.admit(300).now_or_never().expect("900 of 1024");
    let b = gate.admit(41).now_or_never().expect("1023 of 1024");
    let mut c = Box::pin(gate.admit(1));
    assert!((&mut c).now_or_never().is_none(), "1026 is over");
    drop(b);
    assert!(c.now_or_never().is_some());
}

/// Without the node's memory there is no budget: `auto` admits every MERGE, as `off` does.
#[test]
fn auto_without_the_nodes_memory_admits_every_merge() {
    let gate = MergeGate::new(MergeLimit::Auto, None);
    assert_eq!(gate.budget(), None);
    let held: Vec<_> = (0..8)
        .map(|_| gate.admit(u64::MAX).now_or_never().expect("admitted"))
        .collect();
    assert_eq!(held.len(), 8);
}

#[test]
fn a_merge_over_the_whole_budget_runs_alone() {
    let gate = MergeGate::new(MergeLimit::Auto, Some(2048));
    let big = gate
        .admit(10_000)
        .now_or_never()
        .expect("alone, on an idle node");
    let mut small = Box::pin(gate.admit(1));
    assert!((&mut small).now_or_never().is_none(), "nothing beside it");
    drop(big);
    let small = small.now_or_never().expect("after it");
    let mut big = Box::pin(gate.admit(10_000));
    assert!(
        (&mut big).now_or_never().is_none(),
        "it waits for an idle node"
    );
    drop(small);
    assert!(big.now_or_never().is_some());
}

/// A small MERGE doesn't overtake a big one that waits: the big one would wait for ever.
#[test]
fn merges_are_admitted_in_arrival_order() {
    let gate = MergeGate::new(MergeLimit::Auto, Some(2048));
    let a = gate.admit(200).now_or_never().expect("600 of 1024");
    let mut big = Box::pin(gate.admit(200));
    assert!((&mut big).now_or_never().is_none(), "1200 is over");
    let mut small = Box::pin(gate.admit(1));
    assert!(
        (&mut small).now_or_never().is_none(),
        "603 fits, but it came later"
    );
    drop(a);
    assert!(
        (&mut small).now_or_never().is_none(),
        "still behind the big one"
    );
    let _big = big.now_or_never().expect("first in line");
    assert!(small.now_or_never().is_some(), "then the next");
}

/// A MERGE given up while it waits (its pipeline stopped) leaves the line.
#[test]
fn a_merge_given_up_while_waiting_leaves_the_line() {
    let gate = MergeGate::new(MergeLimit::Count(1), None);
    let a = gate.admit(0).now_or_never().expect("the first");
    let mut gone = Box::pin(gate.admit(0));
    assert!((&mut gone).now_or_never().is_none());
    let mut next = Box::pin(gate.admit(0));
    assert!((&mut next).now_or_never().is_none());
    drop(gone);
    drop(a);
    assert!(
        next.now_or_never().is_some(),
        "not stuck behind the one that left"
    );
}

/// A reload's new limit applies to the MERGEs waiting; the ones running finish.
#[test]
fn a_new_limit_applies_to_the_merges_waiting() {
    let gate = MergeGate::new(MergeLimit::Count(1), None);
    let a = gate.admit(0).now_or_never().expect("the first");
    let mut b = Box::pin(gate.admit(0));
    assert!((&mut b).now_or_never().is_none());
    gate.set(MergeLimit::Count(2));
    let b = b.now_or_never().expect("the reload let it in");
    gate.set(MergeLimit::Count(1));
    let mut c = Box::pin(gate.admit(0));
    drop(a);
    assert!(
        (&mut c).now_or_never().is_none(),
        "one still runs, at the new limit of one"
    );
    drop(b);
    assert!(c.now_or_never().is_some());
}

#[tokio::test]
async fn a_permit_says_how_long_its_merge_waited() {
    let gate = Arc::new(MergeGate::new(MergeLimit::Count(1), None));
    let a = gate.admit(0).await;
    assert_eq!(a.waited(), Duration::ZERO, "no wait, no time");
    let g = Arc::clone(&gate);
    let b = tokio::spawn(async move { g.admit(0).await.waited() });
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(a);
    assert!(b.await.unwrap() >= Duration::from_millis(100));
}

#[test]
fn the_node_memory_is_read() {
    assert!(node_memory().is_some_and(|m| m > 0));
}

fn local() -> (tempfile::TempDir, DeltaLocation) {
    let dir = tempfile::tempdir().unwrap();
    let location = DeltaLocation::Local {
        root: dir.path().to_path_buf(),
    };
    (dir, location)
}

/// A sink's MERGE waits while another holds the node's only place, and its commit says it waited.
#[tokio::test]
async fn a_sink_merges_through_the_node_gate() {
    let (_dir, location) = local();
    let gate = Arc::new(MergeGate::new(MergeLimit::Count(1), None));
    let s = Arc::new(sink(location, TableDefaults::default()).with_merge_gate(Arc::clone(&gate)));
    s.ensure_table(&spec()).await.unwrap();
    let held = gate.admit(0).await;
    let task = tokio::spawn(async move {
        commit(
            s.as_ref(),
            cs(10, vec![upserts(&[(1, Some("a"))], None)], vec![]),
            1,
        )
        .await
    });
    while gate.waiting() == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !task.is_finished(),
        "another pipeline's MERGE holds the place"
    );
    drop(held);
    let CommitOutcome::Committed { cost, .. } = task.await.unwrap() else {
        panic!("committed")
    };
    assert!(cost.waited > Duration::ZERO, "{cost:?}");
}

/// Under `auto` a sink weighs its MERGE at three times its table's bytes on storage.
#[tokio::test]
async fn under_auto_a_sink_weighs_its_merge_by_its_table() {
    let (_dir, location) = local();
    let plain = sink(location.clone(), TableDefaults::default());
    plain.ensure_table(&spec()).await.unwrap();
    commit(
        &plain,
        cs(10, vec![upserts(&[(1, Some("a"))], None)], vec![]),
        1,
    )
    .await;
    for (end, over, waits) in [(20, 0, false), (30, 1, true)] {
        let bytes = plain.facts(&items()).await.unwrap().unwrap().bytes.unwrap();
        let budget = 3 * bytes - over;
        let gate = Arc::new(MergeGate::new(MergeLimit::Auto, Some(2 * budget)));
        let s = sink(location.clone(), TableDefaults::default()).with_merge_gate(Arc::clone(&gate));
        let held = gate.admit(0).await;
        let mut task = tokio::spawn(async move {
            commit(
                &s,
                cs(end, vec![upserts(&[(end as i64, Some("b"))], None)], vec![]),
                1,
            )
            .await
        });
        let outcome = if waits {
            while gate.waiting() != 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            drop(held);
            task.await.unwrap()
        } else {
            // It must not wait: it finishes while `held` still holds the only place.
            let outcome = tokio::time::timeout(Duration::from_secs(10), &mut task)
                .await
                .expect("it didn't wait")
                .unwrap();
            drop(held);
            outcome
        };
        let CommitOutcome::Committed { cost, .. } = outcome else {
            panic!("committed")
        };
        assert_eq!(
            cost.waited > Duration::ZERO,
            waits,
            "a budget of {budget} bytes, a table of {bytes}"
        );
    }
}
