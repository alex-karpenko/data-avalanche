//! Data-Flow Phase 0 step 2: whether a table snapshots at this start, by its `snapshot_mode`
//! (System-Overview §Data snapshotting) and what the start found.

use data_avalanche_config::SnapshotMode;
use data_avalanche_core::SnapshotReason;
use data_avalanche_state::IfCancelled;

/// How the stream starts, as `prepare` decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Plan {
    /// From the pipeline's checkpoint.
    Resume,
    /// From a new position (the slot was created or recreated).
    Fresh(SnapshotReason),
}

/// What the start knows about one table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Facts {
    /// The pipeline tracked it before (its schema is cached): it "has a confirmed offset".
    pub tracked_before: bool,
    /// Its snapshot document says `in_progress`: a snapshot to resume from its cursor, unless it
    /// starts over ([`decide`]).
    pub in_progress: bool,
    /// The sink has the table (`table_state().exists`, before `ensure_table`).
    pub sink_has_table: bool,
    /// `prepare` began publishing it at this start (`Prepared::added`): its changes before now
    /// never reached the stream.
    pub added: bool,
    /// A resume reads it for the first time, from a source with one position for every table: its
    /// changes before that position went by unread (a MySQL binlog; a PostgreSQL publication that
    /// held the table already).
    pub first_read: bool,
    /// A resume takes a log source's table for the first time, and a copy of it that no job runs
    /// any more didn't finish. The pipeline may have halted that copy while the source read on to
    /// its end and moved the topic's position there, past messages that reached no sink.
    pub copy_left: bool,
    /// It has no identifier (a changelog pipeline's table without a primary key): it is never
    /// snapshotted, since a chunk can't be reconciled with the stream without a key.
    pub keyless: bool,
    /// An earlier start dumped or stopped it (a `dump_*` mode) or left it out (the config excluded
    /// it, or the source didn't list it), and no start has streamed it since (`dumps.json`): it has
    /// no confirmed offset (Data-Flow Phase 0 step 2 ‡).
    pub dumped: bool,
}

/// Why a keyless table isn't copied: at a start that would snapshot it, and for a job that asks.
pub(crate) const KEYLESS_NOT_COPIED: &str = "it has no primary key, so it isn't copied: its \
     changelog holds the changes the stream brought since the pipeline first tracked it";

/// Why a keyless table isn't copied after a gap (the position lost, an orphan adopted, the
/// source changed) or when it is added to the stream again: its log misses what the gap held.
pub(crate) const KEYLESS_GAP: &str = "it has no primary key, so it isn't copied: its changelog \
     lacks the changes made before this start that the stream didn't bring";

/// A warning [`decide`] returns says that the table's changes before now are missing (Data-Flow
/// Phase 0 step 2 §): every one but [`KEYLESS_NOT_COPIED`], which says the table's log starts
/// where the pipeline first tracked it.
pub(crate) fn is_gap(warning: &str) -> bool {
    warning != KEYLESS_NOT_COPIED
}

/// Why `never` leaves a gap in a table `dumps.json` holds.
const NOT_STREAMED: &str = "the table wasn't streamed since an earlier start (a dump mode copied \
     it, or the config left it out)";

/// `never`'s gap in a table a resume reads for the first time: its rows from before.
const FIRST_READ_GAP: &str = "the table is new to the pipeline, and snapshot mode never takes no \
     snapshot: changes before the position the stream resumes from are missing; snapshot the table \
     on demand";

/// `never`'s gap in a table whose last copy was left unfinished: the mode's own before the switch
/// to `never` (`in_progress`, DA-SNAP-30), or a log source's that no job runs (`copy_left`).
const UNFINISHED_GAP: &str = "the table's last copy didn't finish, and snapshot mode never takes no \
     snapshot: rows it didn't copy may be missing or hold older values; snapshot the table on \
     demand";

/// Why a job's halted keyless table isn't copied: the job clears its halt, and it streams on.
pub(crate) const KEYLESS_HALT_CLEARED: &str = "it has no primary key, so it isn't copied: its \
     halt is cleared, and its changelog lacks the changes made while it was halted";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Decision {
    /// Stream it, without a snapshot.
    Stream,
    /// Snapshot it while streaming, from its cursor when `resume`. A `dump` stops once its
    /// snapshot is done (it isn't streamed further).
    Snapshot { resume: bool, dump: bool },
    /// Neither: a `dump_initial` table the sink already has.
    Stop,
}

/// The decision, and a warning when `never` leaves a gap: the position was lost, the table was
/// added to the stream at this start, or its copy isn't finished, and `never` takes no snapshot
/// (Q-M6a-1). A keyless table is never snapshotted: it is warned [`KEYLESS_NOT_COPIED`], or
/// [`KEYLESS_GAP`] after a gap, when added to the stream again, or when streamed after a start that
/// didn't stream it (`dumps.json`).
///
/// A snapshot in progress never resumes when rows before its cursor may have changed unread
/// (Data-Flow Phase 0 step 2 ¶, DA-SNAP-27). Three places see to it, each for a copy the others
/// can't judge:
/// - here, for a copy no job runs: after a gap (D-M6a.8), or of a table a resume takes for the
///   first time (`first_read`, `copy_left`), whatever left its document. A start of this pipeline's
///   own leaves such a table no cursor to lose: it caches the table's schema before its session
///   reads a chunk;
/// - the worker, for a job's running copy, which goes on whatever the mode, so this isn't asked:
///   after a gap, in the config or outside it, and when the config takes the table (`unread`);
/// - the worker's reset of the cursor of a table a start leaves out. The start that takes it back
///   finds it in `dumps.json`, where it can't be told from a dump's, whose copy resumes (D-M21l.6).
pub(crate) fn decide(mode: SnapshotMode, plan: Plan, f: Facts) -> (Decision, Option<String>) {
    let decided = by_mode(mode, plan, f);
    if !f.keyless {
        return decided;
    }
    // A keyless table streams where it would snapshot, and a dump has nothing to copy. Where a
    // keyed table is warned to snapshot on demand (`never` after a gap), a keyless one can't be.
    let decision = match decided {
        (Decision::Snapshot { dump: true, .. }, _) => Decision::Stop,
        (Decision::Snapshot { dump: false, .. }, _) => Decision::Stream,
        (decision, Some(_)) => decision,
        (_, None) => return decided,
    };
    // After a gap, added to the stream again, or streamed after a dump mode stopped it or a
    // start left it out, its log lacks what the stream didn't bring.
    let why = if recovers(plan) || (f.added && f.tracked_before) || (f.dumped && !is_dump(mode)) {
        KEYLESS_GAP
    } else {
        KEYLESS_NOT_COPIED
    };
    (decision, Some(why.to_owned()))
}

/// What a cancel would do to a table a job copies from this start (Data-Flow, Cancel and retry):
/// `None` when the table was whole before the job and its copy takes nothing from it.
///
/// `own` is [`decide`]'s answer had no job asked: the pipeline owes the table a copy, or the warning
/// of a gap. `before` is the answer so far: of the job whose copy this one takes over, or `OwnCopy`
/// for a table this start takes into the config. `from_halt`: a job cleared the table's halt.
/// `harms`: the copy takes from the table before it gives back: the job empties it, or replays a
/// log's old row versions over a mirror's newer ones.
pub(crate) fn if_cancelled(
    before: Option<IfCancelled>,
    from_halt: bool,
    own: &(Decision, Option<String>),
    harms: bool,
) -> Option<IfCancelled> {
    use IfCancelled::{Halts, OwnCopy};
    let copies = matches!(own.0, Decision::Snapshot { .. });
    let gap = own.1.as_deref().is_some_and(is_gap);
    if from_halt {
        return Some(Halts);
    }
    match before {
        Some(OwnCopy) if copies || gap => Some(OwnCopy),
        Some(Halts) => Some(Halts),
        _ if copies => Some(OwnCopy),
        _ if harms => Some(Halts),
        _ => gap.then_some(OwnCopy),
    }
}

/// The start follows a gap in the stream: the position lost, an orphan adopted, the source
/// changed.
fn recovers(plan: Plan) -> bool {
    matches!(
        plan,
        Plan::Fresh(
            SnapshotReason::PositionLost
                | SnapshotReason::AdoptedOrphan
                | SnapshotReason::SourceChanged
        )
    )
}

/// A `dump_*` mode: it snapshots and stops, and never streams the table.
fn is_dump(mode: SnapshotMode) -> bool {
    matches!(mode, SnapshotMode::DumpAlways | SnapshotMode::DumpInitial)
}

/// [`decide`] by the snapshot mode alone. A table a dump mode dumped or stopped, or a start left
/// out, is treated as added to the stream under a mode that streams it (Data-Flow Phase 0 step 2
/// ‡).
fn by_mode(mode: SnapshotMode, plan: Plan, f: Facts) -> (Decision, Option<String>) {
    let recovery = recovers(plan);
    let snapshot = |dump| Decision::Snapshot {
        resume: f.in_progress && !recovery && !f.first_read && !f.copy_left,
        dump,
    };
    match mode {
        SnapshotMode::Never => {
            let gap = if plan == Plan::Fresh(SnapshotReason::SourceChanged) {
                Some("the source server changed and the stream starts on the new one".to_string())
            } else if recovery {
                Some("the stream position was lost and recreated".to_string())
            } else if f.dumped {
                Some(NOT_STREAMED.to_string())
            } else if f.added {
                Some("the table was added to the stream at this start".to_string())
            } else {
                None
            };
            let warning = match gap {
                Some(why) => Some(format!(
                    "{why}, and snapshot mode never takes no snapshot: changes before now are \
                     missing; snapshot the table on demand"
                )),
                None if f.first_read => Some(FIRST_READ_GAP.to_owned()),
                None if f.copy_left || f.in_progress => Some(UNFINISHED_GAP.to_owned()),
                None => None,
            };
            (Decision::Stream, warning)
        }
        SnapshotMode::Initial
            if f.in_progress
                || !f.tracked_before
                || f.added
                || f.dumped
                || matches!(plan, Plan::Fresh(_)) =>
        {
            (snapshot(false), None)
        }
        SnapshotMode::Initial => (Decision::Stream, None),
        SnapshotMode::Always => (snapshot(false), None),
        SnapshotMode::DumpAlways => (snapshot(true), None),
        SnapshotMode::DumpInitial if f.in_progress || !f.tracked_before || !f.sink_has_table => {
            (snapshot(true), None)
        }
        SnapshotMode::DumpInitial => (Decision::Stop, None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use SnapshotMode as M;

    const RESUME: Plan = Plan::Resume;
    const FIRST: Plan = Plan::Fresh(SnapshotReason::FirstStart);
    const LOST: Plan = Plan::Fresh(SnapshotReason::PositionLost);
    const ADOPTED: Plan = Plan::Fresh(SnapshotReason::AdoptedOrphan);
    const CHANGED: Plan = Plan::Fresh(SnapshotReason::SourceChanged);

    fn facts(tracked_before: bool, in_progress: bool, sink_has_table: bool, added: bool) -> Facts {
        Facts {
            tracked_before,
            in_progress,
            sink_has_table,
            added,
            first_read: false,
            copy_left: false,
            keyless: false,
            dumped: false,
        }
    }

    /// Data-Flow Phase 0 step 2 §: every warning `decide` returns is a gap (`never`'s "changes
    /// before now are missing", a keyless table's [`KEYLESS_GAP`]) but [`KEYLESS_NOT_COPIED`],
    /// over every mode, plan and fact.
    #[test]
    fn every_warning_but_not_copied_is_a_gap() {
        let plans = [RESUME, FIRST, LOST, ADOPTED, CHANGED];
        let modes = [
            M::Initial,
            M::Always,
            M::Never,
            M::DumpAlways,
            M::DumpInitial,
        ];
        let (mut gaps, mut notes) = (0, 0);
        for bits in 0u8..=255 {
            let bit = |n: u8| bits & (1 << n) != 0;
            let f = Facts {
                tracked_before: bit(0),
                in_progress: bit(1),
                sink_has_table: bit(2),
                added: bit(3),
                keyless: bit(4),
                dumped: bit(5),
                first_read: bit(6),
                copy_left: bit(7),
            };
            for mode in modes {
                for plan in plans {
                    let Some(w) = decide(mode, plan, f).1 else {
                        continue;
                    };
                    if is_gap(&w) {
                        gaps += 1;
                        assert!(
                            w == KEYLESS_GAP
                                || w.contains("changes before now are missing")
                                || w.contains("resumes from are missing")
                                || w.contains("it didn't copy may be missing or hold older values"),
                            "{mode:?} {plan:?} {f:?}: {w}"
                        );
                    } else {
                        notes += 1;
                        assert_eq!(w, KEYLESS_NOT_COPIED, "{mode:?} {plan:?} {f:?}");
                    }
                }
            }
        }
        assert!(
            gaps > 0 && notes > 0,
            "both kinds met: {gaps} gaps, {notes} notes"
        );
    }

    /// M20a: a keyless table streams wherever a keyed one would snapshot, with the warning; a dump
    /// stops it; where a keyed one streams, it streams the same.
    #[test]
    fn a_keyless_table_is_never_snapshotted() {
        let keyless = |f: Facts| Facts { keyless: true, ..f };
        let new = keyless(facts(false, false, false, false));
        let known = keyless(facts(true, false, true, false));
        let warned = Some(KEYLESS_NOT_COPIED.to_owned());
        for (mode, plan, f, want) in [
            (M::Initial, FIRST, new, (Decision::Stream, warned.clone())),
            (M::Always, RESUME, known, (Decision::Stream, warned.clone())),
            (M::DumpAlways, FIRST, new, (Decision::Stop, warned.clone())),
            (M::DumpInitial, FIRST, new, (Decision::Stop, warned.clone())),
            (M::Initial, RESUME, known, (Decision::Stream, None)),
            (M::Never, FIRST, new, (Decision::Stream, None)),
        ] {
            assert_eq!(decide(mode, plan, f), want, "{mode:?} {plan:?}");
        }
    }

    /// M20a: after a gap, or added to the stream again, a keyless table is warned that its log
    /// lacks what the gap held, whatever the mode (`never`'s keyed warning would advise a
    /// snapshot it can't take); a table added but never tracked before isn't.
    #[test]
    fn a_keyless_table_is_warned_of_its_gap() {
        let keyless = |f: Facts| Facts { keyless: true, ..f };
        let new = keyless(facts(false, false, false, false));
        let known = keyless(facts(true, false, true, false));
        let known_added = keyless(facts(true, false, true, true));
        let new_added = keyless(facts(false, false, false, true));
        let gap = Some(KEYLESS_GAP.to_owned());
        let not_copied = Some(KEYLESS_NOT_COPIED.to_owned());
        for (mode, plan, f, want) in [
            (M::Initial, LOST, known, (Decision::Stream, gap.clone())),
            (M::Initial, ADOPTED, known, (Decision::Stream, gap.clone())),
            (M::Initial, CHANGED, known, (Decision::Stream, gap.clone())),
            (
                M::Initial,
                RESUME,
                known_added,
                (Decision::Stream, gap.clone()),
            ),
            (M::Always, LOST, known, (Decision::Stream, gap.clone())),
            (M::Never, LOST, known, (Decision::Stream, gap.clone())),
            (M::Never, CHANGED, known, (Decision::Stream, gap.clone())),
            (
                M::Never,
                RESUME,
                known_added,
                (Decision::Stream, gap.clone()),
            ),
            (M::DumpAlways, LOST, known, (Decision::Stop, gap.clone())),
            (
                M::DumpInitial,
                LOST,
                keyless(facts(true, false, false, false)),
                (Decision::Stop, gap.clone()),
            ),
            // No gap: the log holds everything since the table was first tracked.
            (
                M::Initial,
                RESUME,
                new_added,
                (Decision::Stream, not_copied.clone()),
            ),
            (
                M::Never,
                RESUME,
                new_added,
                (Decision::Stream, not_copied.clone()),
            ),
            (
                M::Initial,
                FIRST,
                new,
                (Decision::Stream, not_copied.clone()),
            ),
            // Where a keyed table neither snapshots nor is warned, neither is a keyless one.
            (M::DumpInitial, LOST, known, (Decision::Stop, None)),
            (M::Initial, RESUME, known, (Decision::Stream, None)),
        ] {
            assert_eq!(decide(mode, plan, f), want, "{mode:?} {plan:?} {f:?}");
        }
    }

    /// S-M20a.6: a table `dumps.json` holds (a dump mode dumped or stopped it, say), under a mode
    /// that streams it, is treated as added to the stream: `initial` snapshots it, `always` does as
    /// it would, `never` streams it and warns. Under a dump mode it changes nothing.
    #[test]
    fn a_dumped_table_is_treated_as_added_when_streamed() {
        let dumped = |f: Facts| Facts { dumped: true, ..f };
        let known = facts(true, false, true, false);
        let warned = "the table wasn't streamed since an earlier start (a dump mode copied it, or \
             the config left it out), and snapshot mode never takes no snapshot: changes before \
             now are missing; snapshot the table on demand";
        for (mode, plan, want) in [
            (M::Initial, RESUME, (snap(false, false), None)),
            (M::Always, RESUME, (snap(false, false), None)),
            (
                M::Never,
                RESUME,
                (Decision::Stream, Some(warned.to_owned())),
            ),
            (M::DumpInitial, RESUME, (Decision::Stop, None)),
            (M::DumpAlways, RESUME, (snap(false, true), None)),
        ] {
            assert_eq!(decide(mode, plan, dumped(known)), want, "{mode:?}");
            // Not dumped: as before.
            let before = decide(mode, plan, known);
            assert_eq!(before.1, None, "{mode:?}: a streamed table isn't warned");
        }
        // Under a dump mode, `dumped` changes nothing, the sink lacking the table included.
        let lacks = facts(true, false, false, false);
        for mode in [M::DumpInitial, M::DumpAlways] {
            for f in [known, lacks] {
                assert_eq!(decide(mode, RESUME, dumped(f)), decide(mode, RESUME, f));
            }
        }
        // A snapshot the dump left in progress resumes under `initial`.
        assert_eq!(
            decide(M::Initial, RESUME, dumped(facts(true, true, true, false))).0,
            snap(true, false)
        );
    }

    /// DA-SRC-47: under `never` a table a resume reads for the first time has its own gap, and so
    /// has a log source's whose last copy didn't finish; a keyless one is told it isn't copied,
    /// which is no gap.
    #[test]
    fn never_tells_a_first_read() {
        // A copy left unfinished: a log source's no job runs any more, or the mode's before the
        // switch to `never` (DA-SNAP-30).
        let copy_left = Facts {
            copy_left: true,
            ..Facts::default()
        };
        for unfinished in [copy_left, facts(true, true, true, false)] {
            assert_eq!(
                decide(M::Never, RESUME, unfinished),
                (Decision::Stream, Some(UNFINISHED_GAP.to_owned()))
            );
        }
        let first_read = Facts {
            first_read: true,
            ..Facts::default()
        };
        assert_eq!(
            decide(M::Never, RESUME, first_read),
            (Decision::Stream, Some(FIRST_READ_GAP.to_owned()))
        );
        let keyless = Facts {
            keyless: true,
            ..first_read
        };
        let (decision, warning) = decide(M::Never, RESUME, keyless);
        assert_eq!(
            (decision, warning.as_deref()),
            (Decision::Stream, Some(KEYLESS_NOT_COPIED))
        );
        assert!(!is_gap(KEYLESS_NOT_COPIED));
    }

    /// S-M20a.6: a keyless table a dump mode stopped, streamed under another mode, is warned of
    /// its gap and isn't copied; under a dump mode it is warned as before.
    #[test]
    fn a_keyless_dumped_table_is_warned_of_its_gap() {
        let f = |dumped| Facts {
            keyless: true,
            dumped,
            ..facts(true, false, true, false)
        };
        let gap = Some(KEYLESS_GAP.to_owned());
        for mode in [M::Initial, M::Always, M::Never] {
            assert_eq!(
                decide(mode, RESUME, f(true)),
                (Decision::Stream, gap.clone()),
                "{mode:?}"
            );
        }
        for mode in [M::DumpInitial, M::DumpAlways] {
            assert_eq!(
                decide(mode, RESUME, f(true)),
                decide(mode, RESUME, f(false))
            );
        }
    }

    fn snap(resume: bool, dump: bool) -> Decision {
        Decision::Snapshot { resume, dump }
    }

    /// The Data-Flow Phase 0 table, row by row, with the recovery cases.
    #[test]
    fn the_phase_0_table() {
        let new = facts(false, false, false, false);
        let known = facts(true, false, true, false);
        let cases = [
            // always: snapshot, then stream, either way
            (M::Always, RESUME, known, snap(false, false)),
            (M::Always, FIRST, new, snap(false, false)),
            // never: stream
            (M::Never, FIRST, new, Decision::Stream),
            (M::Never, RESUME, known, Decision::Stream),
            // initial: no confirmed offset → snapshot; confirmed → stream
            (M::Initial, FIRST, new, snap(false, false)),
            (M::Initial, RESUME, new, snap(false, false)),
            (M::Initial, RESUME, known, Decision::Stream),
            (M::Initial, LOST, known, snap(false, false)),
            (M::Initial, ADOPTED, known, snap(false, false)),
            (M::Initial, CHANGED, known, snap(false, false)),
            (
                M::Initial,
                RESUME,
                facts(true, false, true, true),
                snap(false, false),
            ),
            // dump_always: snapshot, then stop, either way
            (M::DumpAlways, RESUME, known, snap(false, true)),
            (M::DumpAlways, FIRST, new, snap(false, true)),
            // dump_initial: none → snapshot+stop; confirmed + sink has → stop; sink lacks → snapshot
            (M::DumpInitial, FIRST, new, snap(false, true)),
            (M::DumpInitial, RESUME, known, Decision::Stop),
            (
                M::DumpInitial,
                RESUME,
                facts(true, false, false, false),
                snap(false, true),
            ),
            (M::DumpInitial, LOST, known, Decision::Stop),
        ];
        for (mode, plan, f, want) in cases {
            assert_eq!(decide(mode, plan, f).0, want, "{mode:?} {plan:?} {f:?}");
        }
    }

    #[test]
    fn an_interrupted_snapshot_resumes() {
        let interrupted = facts(true, true, true, false);
        for (mode, dump) in [
            (M::Initial, false),
            (M::Always, false),
            (M::DumpAlways, true),
            (M::DumpInitial, true),
        ] {
            assert_eq!(
                decide(mode, RESUME, interrupted).0,
                snap(true, dump),
                "{mode:?}"
            );
        }
        assert_eq!(
            decide(M::Never, RESUME, interrupted).0,
            Decision::Stream,
            "never doesn't snapshot, not even to finish one"
        );
    }

    #[test]
    fn a_snapshot_interrupted_before_a_gap_starts_over() {
        let interrupted = facts(true, true, true, false);
        for plan in [LOST, ADOPTED, CHANGED] {
            for (mode, dump) in [
                (M::Initial, false),
                (M::Always, false),
                (M::DumpAlways, true),
                (M::DumpInitial, true),
            ] {
                assert_eq!(
                    decide(mode, plan, interrupted).0,
                    snap(false, dump),
                    "{mode:?} {plan:?}"
                );
            }
        }
    }

    /// DA-SNAP-27: a table a resume takes for the first time has a copy nothing streamed, or a log
    /// source's copy that didn't finish: it never resumes, it starts over.
    #[test]
    fn a_table_first_read_never_resumes_a_copy() {
        let interrupted = facts(false, true, true, false);
        for f in [
            Facts {
                first_read: true,
                ..interrupted
            },
            Facts {
                copy_left: true,
                ..interrupted
            },
        ] {
            for (mode, dump) in [
                (M::Initial, false),
                (M::Always, false),
                (M::DumpAlways, true),
                (M::DumpInitial, true),
            ] {
                assert_eq!(
                    decide(mode, RESUME, f).0,
                    snap(false, dump),
                    "{mode:?} {f:?}"
                );
            }
        }
    }

    #[test]
    fn never_warns_of_a_gap_it_doesnt_fill() {
        let known = facts(true, false, true, false);
        for plan in [LOST, ADOPTED] {
            let (d, w) = decide(M::Never, plan, known);
            assert_eq!(d, Decision::Stream);
            assert!(w.unwrap().contains("position was lost"));
        }
        let (d, w) = decide(M::Never, CHANGED, known);
        assert_eq!(d, Decision::Stream);
        assert!(w.unwrap().contains("source server changed"));
        let (_, w) = decide(M::Never, RESUME, facts(true, false, true, true));
        assert!(w.unwrap().contains("added to the stream"));
        assert_eq!(decide(M::Never, FIRST, Facts::default()).1, None);
        assert_eq!(decide(M::Initial, LOST, known).1, None);
    }

    /// S-M21m.1: what a cancel does. A cleared halt outweighs the rest; then the answer so far,
    /// `OwnCopy` only while the pipeline still owes the table something; then a copy it owes; then
    /// harm; then a gap to tell.
    #[test]
    fn a_cancel_gives_the_table_back_or_halts_it() {
        use IfCancelled::{Halts, OwnCopy};
        let copy = Decision::Snapshot {
            resume: true,
            dump: false,
        };
        let gap = Some("changes before now are missing".to_owned());
        let says = |before, from_halt, own: Decision, warning: &Option<String>, harms| {
            if_cancelled(before, from_halt, &(own, warning.clone()), harms)
        };
        let none = None;
        assert_eq!(says(None, false, Decision::Stream, &none, false), None);
        assert_eq!(
            says(None, false, Decision::Stream, &none, true),
            Some(Halts)
        );
        assert_eq!(
            says(None, false, Decision::Stream, &gap, false),
            Some(OwnCopy)
        );
        assert_eq!(says(None, false, Decision::Stream, &gap, true), Some(Halts));
        for harms in [false, true] {
            assert_eq!(
                says(Some(OwnCopy), false, Decision::Stream, &gap, harms),
                Some(OwnCopy)
            );
            assert_eq!(
                says(Some(Halts), false, Decision::Stream, &gap, harms),
                Some(Halts)
            );
            assert_eq!(
                says(Some(OwnCopy), true, Decision::Stream, &gap, harms),
                Some(Halts)
            );
            assert_eq!(
                says(Some(OwnCopy), false, Decision::Stream, &none, harms),
                harms.then_some(Halts)
            );
            assert_eq!(says(None, false, copy, &none, harms), Some(OwnCopy));
            assert_eq!(
                says(Some(OwnCopy), false, copy, &none, harms),
                Some(OwnCopy)
            );
            assert_eq!(says(Some(Halts), false, copy, &none, harms), Some(Halts));
            assert_eq!(says(None, true, copy, &none, harms), Some(Halts));
        }
    }
}
