---
updated: 2026-12-17
domain: Architecture
tags: [v1.2, implementation-plan, index, sources, console]
---

# v1.2 planning artifacts

This folder holds the plans for building 1.2.0. 1.2.0 is a minor release: it widens the sources it
supports and tests (newer PostgreSQL, MySQL and MariaDB lines, and MariaDB's InnoDB-based binlog),
adds the console's theme switch, and carries 1.1.1's follow-ups. The research behind its source
work is `doc/research/Source_Version_Support.md`. When a plan and a spec disagree, the spec wins:
stop and raise it.

The plans follow `doc/v1.0/README.md`. How they are written and run, the test gates, the release
checklist and the commit conventions all apply unchanged. 1.2.0 is one release built as several
milestones, each on its own branch with its own PR, and nothing is tagged until the last one
merges.

## Index

| File | What it is | Status |
|---|---|---|
| [`../research/Source_Version_Support.md`](../research/Source_Version_Support.md) | What PostgreSQL 19, MySQL 9.7 LTS and 26.x, and MariaDB 12.3 LTS and 13.x changed for a CDC client, and our sources measured on each; the InnoDB binlog in GTID mode, measured with a spike | Done 2026-12-12; Q-1.2-1…6 decided (Oleksii) |
| [`M18a-source-versions.md`](M18a-source-versions.md) | 1.2.0: PostgreSQL 15–19 (19 on every change; 14 starts, untested), MySQL 8.4 and 9.7 LTS, MariaDB 10.11–12.3 LTS; PostgreSQL 19 at `wal_level = replica` (DA-SRC-40); `oid8` as `decimal(20,0)` (DA-TYPE-8); the targets keyed by property, the workflows' matrices, P-8 and the docs | **Approved** 2026-12-12; **Done**: 4 tasks, whole-branch review and its fixes, spec patch S-M18a.1 and the System-Overview patch applied; deviations in the plan. **Merged (#55)** |
| [`M18b-innodb-binlog.md`](M18b-innodb-binlog.md) | 1.2.0: MariaDB 12.3's InnoDB-based binlog (DA-SRC-41): read in GTID mode, file/position mode refused at start (spec patch S-M18b.1); `_seq` a running offset per session; the purge left to the dump's refusal; a `mariadb-123-innodb` target (source tests every change, E2E weekly) | **Approved** 2026-12-12; **Done**: 3 tasks, whole-branch review and its fixes, spec patches S-M18b.1 and S-M18b.2 applied; deviations in the plan. **Merged (#57)** |
| [`M18c-console-theme.md`](M18c-console-theme.md) | 1.2.0: the console's theme — Auto, Light or Dark in the user menu, kept in the browser's local storage; `/ui/assets/theme.js` sets it before any page draws (the CSP unchanged); the charts and the sign-in pages follow | **Approved** 2026-12-12; **Done**: 3 tasks, whole-branch review and its fixes, tested by hand on k3s; deviations in the plan. **Merged (#59)** |
| [`M18d-follow-ups.md`](M18d-follow-ups.md) | 1.2.0: 1.1.1's follow-ups — the `e2e_thresholds` E2E drops its slot, and an E2E that ends without `cleanup()` fails; the harness reads a lease again after a brief network error; the first page measured again, part by part, and its 909 ms explained (the pipelines list is most of it); the manual setup's `up.sh --image` and `--replicas` | **Approved** 2026-12-13; **Done**: Tasks 1, 1b, 2, 3 and 4, whole-branch review and its fixes; deviations in the plan. **Merged (#61)** |
| [`v1.2.0-release.md`](v1.2.0-release.md) | The `1.2.0` release by `doc/v1.0/README.md`'s checklist: the refresh (14 crates, svelte 5.61; arrow 59, mysql_common 0.37, TypeScript 6 and DuckDB 2.0.0 still held), the verification (E2E 74/74 on PostgreSQL 19 and MySQL 9.7; bench and chaos on the new servers), the bump | Done 2026-12-13 (#63). **Released**: `v1.2.0` on `a0bfca5` |
| [`M18e-mirror-slice-guard.md`](M18e-mirror-slice-guard.md) | 1.2.1: a split slice is skipped only once its transaction has landed, by identity, not by frontiers a keep-alive moves (DA-SINK-20); PostgreSQL lands strictly past the commit LSN (probe K11, DA-SINK-21 on `main`); built on `release/1.2.x`, forward-ported to `main` | **Approved** 2026-12-16; Tasks 1–2 done (code, spec S-M18e.1, docs), whole-branch review and its fixes. **Merged (#75)** into `release/1.2.x`. Task 3 (the forward-port to `main`, spec S-M18e.2) done 2026-12-16; deviations in the plan |
| [`v1.2.1-release.md`](v1.2.1-release.md) | The `1.2.1` release by `doc/v1.0/README.md`'s checklist, on `release/1.2.x`: #76 and #77 first (the tag no longer re-runs `deps --check`), the refresh (28 crates, object_store 0.14.3; the holds unchanged), the verification (E2E 74/74 on PostgreSQL 19 and MySQL 9.7; bench and chaos on both), #68 and #69 (the docs, the licence), the bump | **Approved** 2026-12-16; done 2026-12-16 (#78). **Released**: `v1.2.1` on `ddbc6c7` (`release/1.2.x`) |
| [`M18f-walk-back-transient.md`](M18f-walk-back-transient.md) | 1.2.2: a storage error while the Delta sink walks back to its last commit is retried, not a halt of the table or a stop of the pipeline (DA-SINK-24); built on `release/1.2.x`, forward-ported to `main` | **Approved** 2026-12-17 (Q-M18f-1: `main` says 1.2.2 after the forward-port); Task 1 done 2026-12-17 (code, docs); whole-branch review and its fixes 2026-12-17. **Merged (#82)** into `release/1.2.x`. Task 2 (the forward-port to `main`) done 2026-12-17; deviations in the plan |
| [`v1.2.2-release.md`](v1.2.2-release.md) | The `1.2.2` release by `doc/v1.0/README.md`'s checklist, on `release/1.2.x`: the refresh (`toml_edit`, two test images; `mermaid` 13 held for `astro-mermaid`), the verification (E2E on PostgreSQL 19 and MySQL 9.7; bench and chaos not triggered), the docs, the bump | **Approved** 2026-12-17; done 2026-12-17 (#83). **Released**: `v1.2.2` on `c3db2cd` (`release/1.2.x`) |

## For 1.2.0

Built as four plans, each on its own branch with its own PR (Oleksii, 2026-12-12), then
`v1.2.0-release.md` (the refresh, the verification, the bump):

1. **M18a, the source versions** (Q-1.2-1, 2, 3, 4 and 6; DA-SRC-40, DA-TYPE-8).
   - **Tested lines:**
     - PostgreSQL 15–19, with 19 on every change and 15–18 weekly; 14, past its end on
       2026-11-12, is no longer tested, but the start check still accepts it;
     - MySQL 8.4 and 9.7 LTS, with 9.7 on every change, both in GTID and file/position mode;
     - MariaDB 10.11, 11.4, 11.8 and 12.3 LTS, with 12.3 on every change.
   - **Innovation and rolling releases** (MySQL 26.x, MariaDB 13.x) are neither tested nor
     refused.
   - **PostgreSQL 19 at `wal_level = replica`** is accepted, since the pipeline's own slot turns
     logical decoding on. This is a spec change: config §11.2's PostgreSQL rows and
     `Data-Flow.md`'s preflight.
   - **`oid8`** maps to `decimal(20,0)`, like `BIGINT UNSIGNED`.
   - **Also:** P-8 in the roadmap, the compose file, the CI matrices, the dependency holds, and
     the docs, including MySQL 9.6's cascaded foreign-key rows.
2. **M18b, MariaDB's InnoDB binlog** (Q-1.2-5; DA-SRC-41). After M18a, whose 12.3 target it
   builds on. What the spike measured (`Source_Version_Support.md` §6):
   - **GTID mode is supported:** `_seq` one running offset per dump session (the plan's
     D-M18b.2: under load the dump's rotates reset a per-file offset);
     the purge check left to the dump's own refusal (1236); a refusal that isn't the purge
     message halts instead of following `binlog_purge_action`; a two-phase XA streams as one
     transaction.
   - **File/position mode is refused at start**, naming `binlog_storage_engine` and
     `replication_type: gtid`. This is a spec change: a config §11.2 row.
   - **Testing:** a `mariadb-123-innodb` target with a small `max_binlog_size`.
3. **M18c, the console's theme** (Oleksii, 2026-12-12).
   - **The control:** Auto, Light or Dark in the user menu, kept in the browser's local storage
     (per browser and per address, no API).
   - **No flash at load:** a small `theme.js` from the console's own origin sets the theme before
     the page draws (the CSP stays `script-src 'self'`).
   - **What follows the theme:** the charts and the sign-in pages.
   - `Admin_Console.md`'s "Light and dark themes following the system setting" gains the choice.
4. **M18d, 1.1.1's follow-ups** (`v1.1.1-release.md` §3).
   - **The slot:** the `e2e_thresholds` E2E drops its PostgreSQL slot. It held 5.7 GB of WAL on
     the test machine. Done: the E2E drops it, and an E2E that ends without `cleanup()` fails on a
     `Drop` guard. `cleanup()` also drops the slots and publications of the test's other
     pipelines (the budget test left 49).
   - **The retry:** the harness's lease read (`lease_of`) retries a brief network error, which
     failed `cloud.yml`'s first attempt. Done: 4 reads, 1 s apart, on a transient error only.
   - **The first page:** its 909 ms against the 1 s budget, 481 ms the run before, is measured
     again and explained, or brought down. Done, explained: six local runs drew it in 201–392 ms,
     CI's in 222–569 ms. The `/v1/pipelines` read is 67–84 % of that. The 909 ms came an hour after
     the test machine's Docker disk had filled, with a slow store. The budget test now logs the
     parts, so the next slow run says where it went. No product change. That share is the test
     machine's: on the PR's CI run (560 ms) the app's own load took 325 ms and the list 163 ms, so
     a slow first page's breakdown shows which to look at first.
   - **The manual setup** (Oleksii, 2026-12-13): `up.sh --image` runs an image already built,
     without building one, and `--replicas` sets the count of data-avalanche pods.

Order: M18a first, then M18b; M18c and M18d go anywhere between them.

## For 1.2.1

A patch release from `v1.2.0` on `release/1.2.x` (Oleksii, 2026-12-15), since `main` carries 1.3.0
work:
1. **M18e, the mirror's slice guard** (DA-SINK-20; `M18e-mirror-slice-guard.md`). With
   `sink.max_transaction_batch_rows` set, a replay could skip a slice of a large transaction that
   never committed, after a keep-alive moved the table's marker, and lose its rows. 1.2.1 judges a
   slice by its transaction's identity. Also cherry-picks `3e80303` (a time-of-day bug in a test).
2. **`v1.2.1-release.md`**: the refresh, the verification, the bump; `v1.2.1` tagged on
   `release/1.2.x`. Done: released 2026-12-16.
3. **The forward-port to `main`**: the same rule, and PostgreSQL's strict "landed" for M19a's
   changelog guard (DA-SINK-21). Done: M18e's Task 3, with `main` set to 1.2.1 (Q-M18e-1).

## For 1.2.2

A patch release from `v1.2.1` on `release/1.2.x`, since `main` carries 1.3.0 work:
1. **M18f, the walk-back's storage errors** (DA-SINK-24; `M18f-walk-back-transient.md`). A failed
   read of a commit file, while the Delta sink looked up a table's last own commit, halted the
   table for good, or stopped the pipeline at its start. 1.2.2 retries it like any storage error.
2. **`v1.2.2-release.md`**: the refresh, the verification, the bump; `v1.2.2` tagged on
   `release/1.2.x`. Done: released 2026-12-17.
3. **The forward-port to `main`**: the same fix, which also sets `main` to 1.2.2. Done: M18f's
   Task 2, with `main` set to 1.2.2 (Q-M18f-1).

M18f merged into `release/1.2.x` (#82, `ca93372`), 2026-12-17.

## For the 1.2.1 release notes

- **A large transaction's rows could be lost on a replay** (M18e, DA-SINK-20). Only pipelines with
  `sink.max_transaction_batch_rows` set were affected: they write a transaction larger than that in
  slices before it commits. If the pipeline restarted, or its ownership moved, while such a
  transaction was open, and a keep-alive had moved the table's marker since, the replay could skip a
  slice whose transaction had never landed, and the Delta table missed its rows. 1.2.1 skips a slice
  only once its own transaction has landed. Pipelines without the setting never split and are
  unaffected.
- **Upgrade:** no state or config changes; roll the nodes as usual
  (`docs/src/content/docs/runbooks/upgrade.md`, "Rolling the nodes"). A table that may have lost
  rows under 1.2.0 can be copied again by a snapshot job
  (`docs/src/content/docs/runbooks/snapshot-jobs.md`).
- **Licence:** 1.2.1 is the first release licensed MIT OR Apache-2.0 (`LICENSE-MIT`,
  `LICENSE-APACHE`).
- **Dependencies:** object_store 0.14.3, and 27 other compatible updates.

## For the 1.2.2 release notes

- **A brief storage error halted a table** (M18f, DA-SINK-24). A network blip or a 503, while the
  Delta sink read a commit file to find a table's last commit, halted the table (`SINK_REJECTED`),
  or stopped the pipeline in ERROR at its start. 1.2.2 retries it like any storage error, with the
  pipeline DEGRADED meanwhile. An own commit whose recorded position doesn't parse still halts the table.
- **Upgrade:** no state or config changes; roll the nodes as usual
  (`docs/src/content/docs/runbooks/upgrade.md`, "Rolling the nodes"). A table that halted this way
  under 1.2.1 stays halted, as every halt does across restarts: copy it again by a snapshot job
  (`docs/src/content/docs/runbooks/halted-table.md`, "Copy the table again"). A pipeline 1.2.1
  stopped in ERROR this way waits for an operator: once its node runs 1.2.2, restart it
  (`POST /v1/pipelines/<id>/restart`, or a stop and a resume;
  `docs/src/content/docs/runbooks/halted-table.md`, "A pipeline in error").

## For the 1.2.0 release notes

Collected as the milestones land, for the release's notes. Known from the research:

- **PostgreSQL 14 is no longer tested** (M18a). It reached its end on 2026-11-12; 1.2.0 still
  starts on it.
- **MySQL 9.6 and later binlog a foreign key's cascaded rows** (M18a): a mirrored child table
  receives those changes, where 8.4 logs only the parent's.
- **Tested on MySQL 9.7 and MariaDB 12.3** (M18a): the every-change servers are PostgreSQL 19,
  MySQL 9.7 and MariaDB 12.3.
- **PostgreSQL 19 at `wal_level = replica` starts a pipeline** (M18a, DA-SRC-40): the pipeline's own
  logical slot turns logical decoding on (`effective_wal_level`). 18 and older still need
  `wal_level = logical`.
- **`oid8` maps to `decimal(20,0)`** (M18a, DA-TYPE-8), and `regdatabase` reads as a string, like the
  other reg-types. A PostgreSQL 19 table with an `oid8` column that 1.1.x already copied holds it as
  a string and halts at its first commit on 1.2.0: keep the old mapping with
  `tables.column_type_overrides: { <schema.table.column>: string }`, or drop the Delta table and copy
  it again (`docs/src/content/docs/runbooks/upgrade.md`, "Changes that can halt a table or a
  pipeline after an upgrade").
- **MariaDB's InnoDB-based binlog** (M18b, DA-SRC-41). 12.3's `binlog_storage_engine = innodb` is
  read in GTID mode. File/position mode on it is refused at start, naming the setting. `_seq`
  orders the changes of one connection.
- **The console's theme** (M18c). Auto, Light or Dark in the user menu, kept in the browser; the
  charts and the sign-in pages follow it.
