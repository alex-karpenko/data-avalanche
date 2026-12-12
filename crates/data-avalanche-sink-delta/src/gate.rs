//! [`MergeGate`]: how many Delta MERGEs a node runs at once (`globals.sink.delta.merge_concurrency`,
//! config §6.9), shared by every pipeline's sink on the node.
//!
//! A MERGE's memory follows its table's size, not its change set's: random-key churn rewrites
//! every file (D-MS.15), and DataFusion's memory pool doesn't track the files read and written
//! (M17d). Under `auto` the gate admits MERGEs while their tables fit half the node's memory.

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use sysinfo::{MemoryRefreshKind, System};
use tokio::sync::Notify;

/// Under `auto`, a MERGE is counted at this many times its table's bytes on storage: measured at
/// 2–2.6 times on loader-shaped tables of 20 k to 1 M rows (M17d).
pub const MERGE_WEIGHT: u64 = 3;

/// The limit (config §6.9's `merge_concurrency`, mapped by the runtime).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MergeLimit {
    /// No limit.
    #[default]
    Off,
    /// At most this many at once (config V-141: 1–1024).
    Count(u32),
    /// As many as half the node's memory holds, each at [`MERGE_WEIGHT`] times its table; one
    /// larger than the whole budget runs alone.
    Auto,
}

#[derive(Debug, Default)]
struct State {
    limit: MergeLimit,
    running: u32,
    /// The weight of the MERGEs running, whatever the limit (a reload may switch to `auto`).
    used: u64,
    /// The MERGEs waiting, first come first.
    line: VecDeque<u64>,
    next: u64,
}

/// The node's MERGE gate. Admits in arrival order, so a large MERGE isn't overtaken for ever.
#[derive(Debug)]
pub struct MergeGate {
    state: Mutex<State>,
    wake: Notify,
    /// Half the node's memory; `None` when it couldn't be read, and `auto` then admits all.
    budget: Option<u64>,
}

impl MergeGate {
    /// `memory`: the node's, from [`node_memory`] (a test gives its own).
    pub fn new(limit: MergeLimit, memory: Option<u64>) -> Self {
        Self {
            state: Mutex::new(State {
                limit,
                ..State::default()
            }),
            wake: Notify::new(),
            budget: memory.map(|m| m / 2),
        }
    }

    /// `auto`'s budget in bytes: half the node's memory.
    pub fn budget(&self) -> Option<u64> {
        self.budget
    }

    /// The limit in force.
    pub fn limit(&self) -> MergeLimit {
        self.lock().limit
    }

    /// The MERGEs waiting in line.
    pub fn waiting(&self) -> usize {
        self.lock().line.len()
    }

    /// A reload's limit: applies to the MERGEs waiting and the next ones; those running finish.
    pub fn set(&self, limit: MergeLimit) {
        self.lock().limit = limit;
        self.wake.notify_waiters();
    }

    /// Waits for this MERGE's turn. `table_bytes`: the table's files on storage. The MERGE runs
    /// while the permit is held.
    pub async fn admit(&self, table_bytes: u64) -> MergePermit<'_> {
        let start = Instant::now();
        let weight = table_bytes.saturating_mul(MERGE_WEIGHT);
        let mut place = Place {
            gate: self,
            id: {
                let mut s = self.lock();
                let id = s.next;
                s.next += 1;
                s.line.push_back(id);
                id
            },
            admitted: false,
        };
        let mut waited = false;
        loop {
            let mut wake = std::pin::pin!(self.wake.notified());
            wake.as_mut().enable();
            {
                let mut s = self.lock();
                // Without the node's memory `auto` is no limit, and no one waits for the line.
                let unlimited = match s.limit {
                    MergeLimit::Off => true,
                    MergeLimit::Auto => self.budget.is_none(),
                    MergeLimit::Count(_) => false,
                };
                let turn = unlimited || s.line.front() == Some(&place.id);
                if turn && self.fits(&s, weight) {
                    s.line.retain(|id| *id != place.id);
                    s.running += 1;
                    s.used = s.used.saturating_add(weight);
                    place.admitted = true;
                    drop(s);
                    // The next in line may fit beside this one.
                    self.wake.notify_waiters();
                    return MergePermit {
                        gate: self,
                        weight,
                        waited: if waited {
                            start.elapsed()
                        } else {
                            Duration::ZERO
                        },
                    };
                }
            }
            wake.await;
            waited = true;
        }
    }

    fn fits(&self, s: &State, weight: u64) -> bool {
        match s.limit {
            MergeLimit::Off => true,
            MergeLimit::Count(n) => s.running < n.max(1),
            MergeLimit::Auto => self
                .budget
                .is_none_or(|b| s.running == 0 || s.used.saturating_add(weight) <= b),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A MERGE's place in line; one given up (its future dropped) leaves the line.
struct Place<'a> {
    gate: &'a MergeGate,
    id: u64,
    admitted: bool,
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        if !self.admitted {
            self.gate.lock().line.retain(|id| *id != self.id);
            self.gate.wake.notify_waiters();
        }
    }
}

/// A running MERGE; dropping it lets the next in.
#[derive(Debug)]
pub struct MergePermit<'a> {
    gate: &'a MergeGate,
    weight: u64,
    waited: Duration,
}

impl MergePermit<'_> {
    /// How long the MERGE waited; zero when it was let in at once.
    pub fn waited(&self) -> Duration {
        self.waited
    }
}

impl Drop for MergePermit<'_> {
    fn drop(&mut self) {
        let mut s = self.gate.lock();
        s.running -= 1;
        s.used = s.used.saturating_sub(self.weight);
        drop(s);
        self.gate.wake.notify_waiters();
    }
}

/// The node's memory: its cgroup limit when one is set, else its RAM; `None` when neither can be
/// read. Read as delta-rs reads it for its upload budget (deltalake-core 1.1 `writer.rs`).
pub fn node_memory() -> Option<u64> {
    let mut system = System::new().ok()?;
    system.refresh_memory_specifics(MemoryRefreshKind::nothing().with_ram());
    if system.total_memory() == 0 {
        return None;
    }
    let memory = system
        .cgroup_limits()
        .map_or_else(|| system.total_memory(), |l| l.total_memory);
    (memory > 0).then_some(memory)
}
