---
updated: 2027-01-01
domain: Architecture
tags: [code-review, triage, v1.5, 1.5.3, 1.6.0]
---

# Triage of the full code review of 1.5.2

Every finding of [`code-review-full-20261231.md`](code-review-full-20261231.md) (110), checked against
`main` at `8c847c3`, whose code is the reviewed `b81b5cc`'s. Agreed by Oleksii, 2027-01-01: the bugs and
the safety work go into **1.5.3**, speed and structure into **1.6.0**, which starts with `deltalake` 2.0.0.
**103 need work, 7 don't.**

**How each was checked:**
- **Run:** a probe ran it here.
- **Read:** the code says so; not run.
- **Review's:** the review's own run or measurement, not repeated.

Not opened while triaging: P-18, P-24, P-25, P-29, T-8. Not repeated: the profile (section 3), the coverage
(T-3), the mutation sample (T-10) and the Debezium end-to-end runs (C-13's table, D-9).

## Where this differs from the review

- **C-5, D-2, P-16: MERGE memory is bounded already.** `globals.sink.delta.merge_concurrency: auto`
  (`sink-delta/src/gate.rs`, M17d) lets in only the MERGEs that fit half the node's memory, across its
  pipelines. The review missed it. The buffers (open transaction, committed changes, queue) have no shared
  bound, so C-5 stands for them, as Medium. P-16's Delta half doesn't wait for C-5.
- **C-1: the first attempt is open too**, not the retry alone: a stall between the writer's check and
  `modify`'s load reads the new owner's document and overwrites it with no conflict. The suggested check
  inside the closure covers both. Phase 0's writes (`worker.rs`, `session/snapshot.rs`) use the same
  calls.
- **C-2: Medium.** It takes 16 unread commands in one outage: a flush request a poll (5 s) at most, or
  reloads. Commits stay guarded.
- **C-12: one condition, not two.** `indcollation` holds the key columns alone (PostgreSQL 17: `indkey`
  `1 2`, `indcollation` `0`), so the second subquery is right as it is. What the review leaves out is the
  upgrade: the sink table records the wrong key.
- **C-14: `lease_duration: 0s` alone is refused** (V-073, through the default renewal interval). It loads
  only with `lease_renewal_interval: 0s`.
- **C-15 is as specified** (`Schema_Change_Detection_and_Evolution.md` §3 C: "Query failure → halt"). A
  change of the rule, not a fix.
- **A-4: Delta's half is done.** `sink-delta/src/write.rs` provokes both real errors
  (`a_merge_that_breaks_a_table_invariant_is_permanent` and the memory limit's test). PostgreSQL's half
  stands.

## No work

| Finding | Why |
|---|---|
| D-5 | The repository is public, so `release.yml`'s attestation step always runs |
| O-12 | Deliberate: an advisory warns on a PR and blocks the release |
| O-13 | Deliberate: that job reserves the ports before its checkout, whose connections would take them, and calls the script right after |
| P-3, P-10 | Not seen, and under 1%, in the review's profile |
| P-17 | About 1% of CPU, for a check that a bug in the collapse can't write a key twice |
| P-24 | Calls that are normally short (the review's own words), not measured |

## 1.5.3

### M21n — wrong data

| Finding | Verdict | Checked |
|---|---|---|
| C-12 `PRIMARY KEY … INCLUDE` | Actual, High | Run: PostgreSQL 17, our query gives `{id,name}`, with the condition `{id}` |
| C-13 Debezium's placeholders | Actual, High | Run: all five forms decode as data. Debezium's `UnchangedToastedPlaceholder` has `hstore`, `uuid[]`, `bytea[]` |
| C-23 silent NULL | Actual, Medium | Read: as specified, but the metric the spec names doesn't exist |
| C-3 binlog past 4 GiB | Actual, Medium | Run: an event ending at 4294967385 reads as 89 |
| C-16 a registry's refusal is kept | Actual, Low | Read |
| C-17 a decimal's scale | Actual, Low | Read |
| C-18 keyed by the placeholder | Plausible, Low | Read |
| C-19 catalog read without one snapshot | Actual, Low | Read |
| C-22 nested `float32` | Actual, Low | Run: `1.100000023841858` |
| C-6 timestamp overflow | Actual, Low | Read |
| C-7 `members()` | Actual, Low | Run: panics |
| C-20 a name split inside a character | Not reachable today, Low | Read |
| A-4 SQLSTATE read out of text (PostgreSQL) | Actual, Medium | Read |
| A-6 the calendar twice | Actual, Low | Read |
| D-6, D-9 the 4 GiB limit, Debezium's NULLs | Actual | D-9 review's |
| T-9 MySQL's generated and invisible columns | Actual, Low | Read |

### M21o — ownership and liveness

| Finding | Verdict | Checked |
|---|---|---|
| C-1 a former owner's checkpoint | Actual, High | Run: `000009:900` became `000002:200` |
| O-15 a dead cluster task, a live node | Actual, High | Read: `run.rs` waits for stops alone |
| O-1 no alert for an unowned pipeline | Actual, High | Read |
| C-4 a late upload | Actual, Medium | Read: `layout.rs` says so itself |
| C-14 zero timers | Actual, Medium | Run: `source.postgres.heartbeat` and `lease_renewal_interval` load at `0s` |
| C-2 a full command channel | Actual, Medium | Read |
| O-2 no alert when every target goes | Actual, Medium | Read |
| C-8, C-9, C-10 panics that leave no trace | Actual, Low | Read |
| C-15 a catalog outage halts a table | A change of the rule | Read |
| O-14 a controller that keeps panicking | Actual, Low | Read |
| A-8 poisoned mutexes, A-18 `modify` without a pause | Actual, Low | Read |

### M21p — console, API, chart, CI, docs

C-11, C-21, A-5, A-9, A-15, A-17, P-26, P-30, O-5 (run: `auth: none` raises nothing), O-6, O-7, O-8, O-9,
O-10, O-11, O-18, D-1, D-2, D-3, D-4, D-7, D-8, D-10, T-5. All actual, checked by reading. D-1's Google
half isn't verified. C-5 gets its sizing advice here (D-2), its bound in 1.6.0.

T-1's tests go with the fix each belongs to.

## 1.6.0

| Milestone | Findings |
|---|---|
| M22a, `deltalake` 2.0.0 | A-14: `proc-macro-error2` comes in through `deltalake-core` 1.1 → `validator` 0.19. 2.0.0 asks for `validator` 0.21 |
| M22b, memory | C-5, P-12, P-14, P-18 |
| M22c, throughput | P-13, P-15, P-16 (the Kafka sink stays serial: one transaction at a time), P-19, P-20, P-21, P-31 |
| M22d, the hot path | P-1, P-2, P-4 to P-9, P-11, P-22, P-23, P-25, P-27, P-28, P-29. MySQL and Kafka are profiled first |
| M22e, operations | O-3, O-4, O-16, O-17, A-10, A-11, A-12 |
| M22f, structure and tests | A-1, A-2, A-3, A-7, A-13, A-16, T-2, T-3, T-4, T-6, T-7, T-8, T-10 |

## The review's questions

1. **Memory for wide rows** is bounded by nothing else (C-5), MERGEs apart.
2. **A worker's panic** ends in `ERROR` until an operator acts: `Refused` is not retried. M21o decides
   whether one panic should be.
3. **`auth: none`** is the documented default; the missing warning is O-5's.
4. **Parallel commits** were never rejected: no spec or research doc weighs them.
5. **The guard's clock** is tokio's `Instant`, monotonic. A suspended VM isn't covered by it.
6. **The same epoch after a restart** is deliberate ("the same lease", three tests), for no reason C-4
   would break. M21o decides.
