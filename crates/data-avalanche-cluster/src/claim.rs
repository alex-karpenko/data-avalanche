//! Getting a pipeline's lease and giving it back (Clustering §5.3, §8.3). A free lease (absent,
//! or a released tombstone) is acquired at once. A live holder's lease is taken over only after
//! it stayed unchanged for a full `lease_duration` on this node's clock: a holder that renews in
//! the meantime keeps it. A lease naming this process (its node id and incarnation) is its own
//! earlier term, taken over at once under the next epoch. A patient claim waits for its own
//! holder's lease too.

use data_avalanche_state::{Acquired, Holder, LeaseDoc, Leases, StateError, Versioned};
use data_avalanche_storage::ObjectVersion;
use jiff::Timestamp;
use tokio::time::Instant;

use crate::LeaseTiming;

/// What one [`Claim::step`] found.
#[derive(Debug)]
pub enum Claimed {
    /// This node holds the lease; `written` is when its write was sent (the renewer's first
    /// `last_renew_local`). `jumped`: the floor ([`Claim::at_least`]) set its epoch.
    /// `taken_from`: the node whose live lease this one took over, after it went a full
    /// `lease_duration` unrenewed (a failover); `None` for a free or given-back lease, or this
    /// process's own earlier term.
    Mine {
        lease: Versioned<LeaseDoc>,
        written: Instant,
        jumped: bool,
        taken_from: Option<String>,
    },
    /// Another holder has it. Unless it renews, a step at or after `takeover_at` takes it over.
    HeldBy {
        node_id: String,
        takeover_at: Instant,
    },
}

/// Acquire and takeover-evaluation for one pipeline, stepped by its controller.
#[derive(Debug)]
pub struct Claim {
    leases: Leases,
    pipeline_id: String,
    holder: Holder,
    timing: LeaseTiming,
    /// The live holder's lease version this node watches, and when it first read it.
    watched: Option<(ObjectVersion, Instant)>,
    /// The least epoch this process's own lease is taken over at (DA-CLUS-14); 0 for none.
    floor: u64,
    /// Whether a lease naming this holder is watched like another's ([`Self::patient`]).
    patient: bool,
}

impl Claim {
    pub fn new(leases: Leases, pipeline_id: &str, holder: Holder, timing: LeaseTiming) -> Self {
        Self {
            leases,
            pipeline_id: pipeline_id.to_owned(),
            holder,
            timing,
            watched: None,
            floor: 0,
            patient: false,
        }
    }

    /// A claim that never takes over its own holder's lease at once: one naming this process is
    /// watched as another holder's is, and taken over only after a full `lease_duration` without a
    /// renewal. A removal's teardown (the sweep's orphan) claims this way, so it never takes a
    /// pipeline from this node's own live controller (DA-OPS-9).
    pub fn patient(mut self) -> Self {
        self.patient = true;
        self
    }

    /// The next takeover of this process's own lease runs at an epoch of at least `epoch`: a
    /// table was written at `epoch - 1`, later than the lease knew (DA-CLUS-14). Another
    /// holder's lease is claimed as ever, and the floor is dropped.
    pub fn at_least(&mut self, epoch: u64) {
        self.floor = epoch;
    }

    /// One attempt: acquire a free lease, or watch a live one and take it over once it went a
    /// full `lease_duration` without changing.
    ///
    /// # Errors
    /// A storage failure; the next step tries again.
    pub async fn step(&mut self) -> Result<Claimed, StateError> {
        let sent = Instant::now();
        let seen = match self
            .leases
            .acquire(
                &self.pipeline_id,
                &self.holder,
                self.timing.duration,
                Timestamp::now(),
            )
            .await?
        {
            Acquired::Mine(lease) => {
                self.watched = None;
                self.floor = 0;
                return Ok(Claimed::Mine {
                    lease,
                    written: sent,
                    jumped: false,
                    taken_from: None,
                });
            }
            Acquired::HeldBy(seen) => seen,
        };
        // A lease naming this holder is this process's own earlier term: one its renewer gave up
        // as lost, or an earlier step's write that landed behind its error. No one else holds
        // it, so it is taken over at once, under the next epoch: a new term never shares an
        // epoch with a worker that already ran. This rests on (node id, incarnation) naming one
        // process: the incarnation is its start in milliseconds, so a restarted process waits.
        if self.patient || !seen.doc.is_held_by(&self.holder) {
            self.floor = 0;
            // The wait runs from when the version was read, never from before: a renewal that
            // landed while the read was in flight must count.
            let read = Instant::now();
            let since = match &self.watched {
                Some((version, since)) if *version == seen.version => *since,
                _ => {
                    self.watched = Some((seen.version.clone(), read));
                    read
                }
            };
            let takeover_at = since + self.timing.duration;
            if read < takeover_at {
                return Ok(Claimed::HeldBy {
                    node_id: seen.doc.holder_node_id,
                    takeover_at,
                });
            }
        }
        let taken_from =
            (!seen.doc.is_held_by(&self.holder)).then(|| seen.doc.holder_node_id.clone());
        // The floor holds until a takeover lands: a failed write tries it again.
        let floor = self.floor;
        let proposed = seen.doc.owner_epoch.checked_add(1).map(|e| e.max(floor));
        let sent = Instant::now();
        match self
            .leases
            .take_over_at(
                &seen,
                &self.holder,
                self.timing.duration,
                Timestamp::now(),
                floor,
            )
            .await
        {
            Ok(lease) => {
                self.watched = None;
                self.floor = 0;
                let jumped = Some(lease.doc.owner_epoch) != seen.doc.owner_epoch.checked_add(1);
                Ok(Claimed::Mine {
                    lease,
                    written: sent,
                    jumped,
                    taken_from,
                })
            }
            // The holder renewed, or another challenger won: watch again.
            Err(e) if e.is_conflict() => {
                self.watched = None;
                Ok(Claimed::HeldBy {
                    node_id: seen.doc.holder_node_id,
                    takeover_at: Instant::now() + self.timing.duration,
                })
            }
            Err(e) => {
                // An unknown outcome: the takeover landed if the lease names this holder with
                // the epoch it proposed.
                let now = self.leases.observe(&self.pipeline_id).await?;
                match now {
                    Some(lease)
                        if lease.doc.is_held_by(&self.holder)
                            && Some(lease.doc.owner_epoch) == proposed =>
                    {
                        self.watched = None;
                        self.floor = 0;
                        let jumped =
                            Some(lease.doc.owner_epoch) != seen.doc.owner_epoch.checked_add(1);
                        Ok(Claimed::Mine {
                            lease,
                            written: sent,
                            jumped,
                            taken_from,
                        })
                    }
                    _ => Err(e),
                }
            }
        }
    }
}

/// Gives a held lease back as a tombstone (a planned stop or drain, §8.3): the next acquirer
/// takes it without waiting. A failed write is checked against the stored lease: one that is no
/// longer this holder's live lease (released by the write itself, taken, deleted) leaves nothing
/// to give back; one that still is gets the write again.
///
/// # Errors
/// A storage failure that outlasted the attempts.
pub async fn release(leases: &Leases, lease: &Versioned<LeaseDoc>) -> Result<(), StateError> {
    const ATTEMPTS: usize = 3;
    let mut from = lease.clone();
    let mut attempt = 0;
    loop {
        attempt += 1;
        let Err(e) = leases.release(&from, Timestamp::now()).await else {
            return Ok(());
        };
        match leases.observe(&lease.doc.pipeline_id).await? {
            Some(now)
                if !now.doc.released
                    && now.doc.holder_node_id == lease.doc.holder_node_id
                    && now.doc.holder_incarnation == lease.doc.holder_incarnation
                    && now.doc.owner_epoch == lease.doc.owner_epoch =>
            {
                if attempt >= ATTEMPTS {
                    return Err(e);
                }
                from = now;
            }
            _ => return Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::LeaseRun;
    use crate::test_support::{
        Fault, Kind, ScriptedStore, acquired, holder, leases, metrics, timing,
    };

    fn claim(store: &std::sync::Arc<ScriptedStore>, node: &str) -> Claim {
        Claim::new(leases(store), "p", holder(node), timing())
    }

    async fn advance(ms: u64) {
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }

    fn epoch(c: &Claimed) -> u64 {
        match c {
            Claimed::Mine { lease, .. } => lease.doc.owner_epoch,
            Claimed::HeldBy { .. } => panic!("{c:?}"),
        }
    }

    fn taken_from(c: &Claimed) -> Option<&str> {
        match c {
            Claimed::Mine { taken_from, .. } => taken_from.as_deref(),
            Claimed::HeldBy { .. } => panic!("{c:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_free_lease_is_acquired_at_once() {
        let store = ScriptedStore::new();
        assert_eq!(epoch(&claim(&store, "b").step().await.unwrap()), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_released_lease_is_acquired_at_once_with_the_next_epoch() {
        let store = ScriptedStore::new();
        let lease = acquired(&leases(&store), "a").await;
        release(&leases(&store), &lease).await.unwrap();
        let mine = claim(&store, "b").step().await.unwrap();
        assert_eq!(epoch(&mine), 2);
        assert_eq!(taken_from(&mine), None, "given back, not taken");
    }

    #[tokio::test(start_paused = true)]
    async fn a_holder_that_renews_keeps_its_lease() {
        let store = ScriptedStore::new();
        let lease = acquired(&leases(&store), "a").await;
        let (_m, p) = metrics();
        let _run = LeaseRun::start(
            leases(&store),
            lease,
            holder("a"),
            timing(),
            Instant::now(),
            p,
        );
        let mut b = claim(&store, "b");
        for _ in 0..40 {
            match b.step().await.unwrap() {
                Claimed::HeldBy { node_id, .. } => assert_eq!(node_id, "a"),
                mine => panic!("took a live lease: {mine:?}"),
            }
            advance(1_000).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_holders_lease_is_taken_over_after_a_full_lease_duration() {
        let store = ScriptedStore::new();
        acquired(&leases(&store), "a").await;
        let mut b = claim(&store, "b");
        let start = Instant::now();
        let Claimed::HeldBy { takeover_at, .. } = b.step().await.unwrap() else {
            panic!("held by a")
        };
        assert_eq!(takeover_at, start + timing().duration);
        advance(14_990).await;
        assert!(matches!(b.step().await.unwrap(), Claimed::HeldBy { .. }));
        advance(10).await;
        let mine = b.step().await.unwrap();
        assert_eq!(epoch(&mine), 2);
        assert_eq!(
            taken_from(&mine),
            Some("a"),
            "a failover names whom it took over from"
        );
        let stored = leases(&store).observe("p").await.unwrap().unwrap();
        assert!(stored.doc.is_held_by(&holder("b")));
    }

    /// A patient claim watches its own holder's lease as another's: held while it renews, taken
    /// over only after a full lease duration once it stops (DA-OPS-9).
    #[tokio::test(start_paused = true)]
    async fn a_patient_claim_waits_for_its_own_holders_lease() {
        let store = ScriptedStore::new();
        let lease = acquired(&leases(&store), "a").await;
        let (_m, p) = metrics();
        let run = LeaseRun::start(
            leases(&store),
            lease,
            holder("a"),
            timing(),
            Instant::now(),
            p,
        );
        let mut a = claim(&store, "a").patient();
        for _ in 0..40 {
            match a.step().await.unwrap() {
                Claimed::HeldBy { node_id, .. } => assert_eq!(node_id, "a"),
                mine => panic!("took its own live lease: {mine:?}"),
            }
            advance(1_000).await;
        }
        // Dropped, not stopped: a stop releases the lease, and a silent holder's is not released.
        drop(run);
        let Claimed::HeldBy { takeover_at, .. } = a.step().await.unwrap() else {
            panic!("held by its silent holder")
        };
        tokio::time::sleep_until(takeover_at - Duration::from_millis(10)).await;
        assert!(matches!(a.step().await.unwrap(), Claimed::HeldBy { .. }));
        tokio::time::sleep_until(takeover_at).await;
        assert_eq!(epoch(&a.step().await.unwrap()), 2);
    }

    /// DA-CLUS-14: the lake saw epoch 5 while this node's own lease names 1. The takeover
    /// jumps to 6, and keeps the floor through a write that failed.
    #[tokio::test(start_paused = true)]
    async fn its_own_lease_is_taken_over_at_the_floor() {
        let store = ScriptedStore::new();
        acquired(&leases(&store), "a").await;
        let mut a = claim(&store, "a");
        a.at_least(6);
        store.fail_next(Fault {
            kind: Kind::Transient,
            lands: false,
        });
        assert!(a.step().await.is_err());
        let jumped = a.step().await.unwrap();
        assert!(
            matches!(jumped, Claimed::Mine { jumped: true, .. }),
            "{jumped:?}"
        );
        assert_eq!(epoch(&jumped), 6);
        // Spent: the next own takeover is the next epoch.
        let next = a.step().await.unwrap();
        assert!(
            matches!(next, Claimed::Mine { jumped: false, .. }),
            "{next:?}"
        );
        assert_eq!(epoch(&next), 7);
    }

    /// The floor is for this process's own lease: another holder's is claimed as ever.
    #[tokio::test(start_paused = true)]
    async fn the_floor_leaves_another_holders_lease_alone() {
        let store = ScriptedStore::new();
        acquired(&leases(&store), "a").await;
        let mut b = claim(&store, "b");
        b.at_least(9);
        assert!(matches!(b.step().await.unwrap(), Claimed::HeldBy { .. }));
        advance(15_000).await;
        assert_eq!(epoch(&b.step().await.unwrap()), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_takeover_that_landed_behind_an_error_is_this_nodes() {
        let store = ScriptedStore::new();
        acquired(&leases(&store), "a").await;
        let mut b = claim(&store, "b");
        b.step().await.unwrap();
        advance(15_000).await;
        store.fail_next(Fault {
            kind: Kind::Contention,
            lands: true,
        });
        assert_eq!(epoch(&b.step().await.unwrap()), 2);
    }

    /// An acquire whose write landed behind an error: the next step finds the lease naming this
    /// holder and takes it over at once, under the next epoch (`written` when that write was
    /// sent), never after a lease duration.
    #[tokio::test(start_paused = true)]
    async fn an_acquire_that_landed_behind_an_error_is_this_nodes() {
        let store = ScriptedStore::new();
        let mut b = claim(&store, "b");
        store.fail_next(Fault {
            kind: Kind::Transient,
            lands: true,
        });
        assert!(b.step().await.is_err());
        // The takeover is slow: `written` is still when it was sent.
        store.fail_next(Fault {
            kind: Kind::Slow(Duration::from_secs(2)),
            lands: true,
        });
        let before = Instant::now();
        let mine = b.step().await.unwrap();
        assert_eq!(epoch(&mine), 2);
        let Claimed::Mine { written, .. } = mine else {
            unreachable!()
        };
        assert_eq!(written, before);
    }

    /// `written` is taken before the write is sent, whether it acquires or takes over: a slow
    /// write mustn't move the renewer's first deadline past what the lease allows.
    #[tokio::test(start_paused = true)]
    async fn written_is_taken_before_the_write() {
        let store = ScriptedStore::new();
        let slow = Fault {
            kind: Kind::Slow(Duration::from_secs(2)),
            lands: true,
        };
        let mut a = claim(&store, "a");
        let before = Instant::now();
        store.fail_next(slow);
        let Claimed::Mine { written, .. } = a.step().await.unwrap() else {
            panic!("acquired")
        };
        assert_eq!(written, before, "the acquire's write was sent at once");
        let mut b = claim(&store, "b");
        b.step().await.unwrap();
        advance(15_000).await;
        let before = Instant::now();
        store.fail_next(slow);
        let Claimed::Mine { written, .. } = b.step().await.unwrap() else {
            panic!("taken over")
        };
        assert_eq!(written, before, "the takeover's write was sent at once");
    }

    /// The takeover wait runs from when the holder's lease was read, not from when the read was
    /// sent: a renewal landing while the read is in flight counts.
    #[tokio::test(start_paused = true)]
    async fn the_takeover_wait_runs_from_when_the_read_returned() {
        let store = ScriptedStore::new();
        acquired(&leases(&store), "a").await;
        store.slow_reads(Duration::from_secs(2));
        let sent = Instant::now();
        let Claimed::HeldBy { takeover_at, .. } = claim(&store, "b").step().await.unwrap() else {
            panic!("held by a")
        };
        assert_eq!(
            takeover_at,
            sent + Duration::from_secs(2) + timing().duration
        );
    }

    /// A restarted process has the node id of the lease's holder but another incarnation: the
    /// holder may still be alive, so it waits a full lease duration like any other node.
    #[tokio::test(start_paused = true)]
    async fn a_restarted_process_waits_a_full_lease_duration() {
        let store = ScriptedStore::new();
        acquired(&leases(&store), "b").await;
        let reborn = Holder {
            node_id: "b".into(),
            incarnation: 2,
        };
        let mut b = Claim::new(leases(&store), "p", reborn, timing());
        assert!(matches!(b.step().await.unwrap(), Claimed::HeldBy { .. }));
        advance(14_990).await;
        assert!(matches!(b.step().await.unwrap(), Claimed::HeldBy { .. }));
        advance(10).await;
        assert_eq!(epoch(&b.step().await.unwrap()), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_takeover_that_failed_is_tried_again_at_the_next_step() {
        let store = ScriptedStore::new();
        acquired(&leases(&store), "a").await;
        let mut b = claim(&store, "b");
        b.step().await.unwrap();
        advance(15_000).await;
        store.fail_next(Fault {
            kind: Kind::Transient,
            lands: false,
        });
        assert!(b.step().await.is_err());
        assert_eq!(epoch(&b.step().await.unwrap()), 2, "no second wait");
    }

    #[tokio::test(start_paused = true)]
    async fn a_release_whose_write_landed_behind_an_error_is_done() {
        let store = ScriptedStore::new();
        let lease = acquired(&leases(&store), "a").await;
        store.fail_next(Fault {
            kind: Kind::Transient,
            lands: true,
        });
        release(&leases(&store), &lease).await.unwrap();
        assert!(
            leases(&store)
                .observe("p")
                .await
                .unwrap()
                .unwrap()
                .doc
                .released
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_release_of_a_lease_taken_meanwhile_leaves_it_to_its_holder() {
        let store = ScriptedStore::new();
        let ls = leases(&store);
        let lease = acquired(&ls, "a").await;
        let seen = ls.observe("p").await.unwrap().unwrap();
        ls.take_over(
            &seen,
            &holder("b"),
            timing().duration,
            jiff::Timestamp::now(),
        )
        .await
        .unwrap();
        release(&ls, &lease).await.unwrap();
        let stored = ls.observe("p").await.unwrap().unwrap();
        assert!(stored.doc.is_held_by(&holder("b")), "{stored:?}");
    }
}
