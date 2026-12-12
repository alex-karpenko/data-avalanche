---
updated: 2026-12-12
domain: Data Flow
tags: [postgres, mysql, mariadb, versions, support-matrix, wal-level, innodb-binlog, 1.2]
---

# Source version support for 1.2

## Scope

P-8 (`doc/v1.0/00-roadmap.md`) fixes the source versions 1.0–1.1.1 support and test:
PostgreSQL 14–18, MySQL 8.4 LTS, and MariaDB 10.11, 11.4 and 11.8 LTS. `dependency-exceptions.yaml`
holds the test images at those versions: "the source support matrix, not a build dependency;
widening it is a feature". This document is that feature's research, for 1.2. It covers what
each engine has released since, what changed that a CDC client reads, and how our sources behave
on the new servers, measured with our own integration tests. It ends with the decisions 1.2
needs.

Researched 2026-12-12. Each result below says whether it was measured here or read in upstream
documentation.

## 1. What upstream has released

| Engine | New since P-8 | Kind | Support ends | Source |
|---|---|---|---|---|
| PostgreSQL | **19.0**, 2026-11-19 | major (5 years) | 2031-11-19 | versioning page |
| PostgreSQL | 14 reached its final release on **2026-11-12** | — | ended | versioning page |
| MySQL | **9.7 LTS**, 9.7.0 on 2026-04-21, now 9.7.4 | LTS (5 + 3 years) | not published (Oracle's lifetime page refused the fetch) | downloads page, 9.7 release notes |
| MySQL | **26.7**, 2026-07-28; **26.10**, 2026-10-20 | Innovation, calendar versions | "until the next Innovation release" | 26.10 manual, downloads page |
| MySQL | 27.1.0, 2026-12-11 | Early Access | — | 26.10 release-notes index |
| MariaDB | **12.3 LTS**, GA 12.3.2 on 2026-05-28, now 12.3.4 | LTS (3 years) | June 2029 | 12.3 release notes |
| MariaDB | 12.0–12.2, 13.0, **13.1** (13.1.2 stable, 2026-11-24) | rolling | each about a quarter | MariaDB release model |
| MariaDB | 13.2 | release candidate; no Docker image yet | — | mariadb.org |

For comparison, the existing lines' ends: PostgreSQL 15 2027-11-11, 16 2028-11-09, 17 2029-11-08,
18 2030-11-14. MariaDB 10.11 2028-02-16, 11.4 2029-05-29, 11.8 2028-06-04 (as summarised from
mariadb.org/about; the page was cut off in the fetch, so check these against it).

MySQL's version numbers changed: "MySQL 9.7 was the final release line using the sequential
versioning model. As of 26.7, calendar versioning was introduced" (26.10 manual, MySQL releases).
A calendar version doesn't say whether a release is LTS. `VERSION()` keeps three parts
(`26.10.0`); a fourth, the update counter, is only in `VERSION_WITH_UPDATE()`. Our
`version_of` reads `26.10.0` as (26, 10), so the minimum check (8.4) passes (measured: §3).

## 2. What changed that a CDC client reads

### 2.1 PostgreSQL 19 (release notes E.1, read in full)

- **Logical decoding without `wal_level = logical`.** "When server variable wal_level is replica,
  allow automatic enablement of logical replication when needed." A new read-only setting,
  `effective_wal_level`, reports the level in force. **Measured:**
  - At `wal_level = replica`, `effective_wal_level` reads `replica`.
  - Creating a logical slot logs "logical decoding is enabled upon creating a new logical
    replication slot", and `effective_wal_level` reads `logical`. The slot decodes: four pgoutput
    messages for one insert.
  - Once the last logical slot is dropped, the server logs "logical decoding is disabled because
    there are no valid logical replication slots", and the level returns to `replica`.
- **Our start check refuses such a server** (`connector.rs`, `wal_level != "logical"`):
  "wal_level is replica; logical replication needs wal_level = logical". Measured: of our 66
  PostgreSQL integration tests on a `wal_level = replica` 19.0, 64 pass and 2 fail. Both failures
  are this refusal (`preflight_accepts_the_test_server` and
  `a_managed_slot_is_a_failover_slot_from_postgresql_17`); creating the slot itself works.
  M18a resolved it (DA-SRC-40): the check now accepts 19 at `replica`, and 18 and older still need
  `logical`.
- **No pgoutput or walsender change.** The release notes list no new pgoutput protocol version,
  message type or replication command.
- **Publications.** A new `EXCEPT` clause excludes tables, which is useful with `ALL TABLES`. A
  new `ALL SEQUENCES` clause publishes sequences, synchronised by subscription commands; the notes
  name no new pgoutput message for them.
- **Catalogs.** `pg_replication_slots` gains `slotsync_skip_count`, `slotsync_last_skip` and
  `slotsync_skip_reason`. We read it by named columns, so these are harmless (measured: §3). None
  of the catalogs we read loses or renames a column.
- **`standard_conforming_strings` is always on**, and `escape_string_warning` is removed. We
  already pin it on (`connect.rs`) and quote only by doubling quotes (`snapshot.rs`).
- **New types.** `oid8` (OID 6437, 64-bit unsigned, `typcategory` N, length 8), its array
  `_oid8`, and `regdatabase` (6490). Measured: `oid8` isn't in our built-in table, so it falls
  through to the last arm of `types.rs` `plan`: read as text, with the column named in
  `read_as_text`. That's safe. Its natural mapping is the one `BIGINT UNSIGNED` has,
  `decimal(20,0)`.
- **Elsewhere.** JIT is off by default, `max_locks_per_transaction` defaults to 128 (from 64),
  `REPACK` is new (`REPACK (CONCURRENTLY)` has its own slot budget, `max_repack_replication_slots`),
  RADIUS is removed, and MD5 authentication warns on success. None affects the source.

### 2.2 MySQL 9.0–9.7 and 26.7–26.10 (release notes and "What Is New")

- **`mysql_native_password` is removed from the server** (9.0). A replication user must
  authenticate another way. `caching_sha2_password`, the default since 8.0, is what our tests
  use (measured: §3).
- **`gtid_mode` defaults to `ON`** (9.5). Our start check reads the value; a server that keeps
  `OFF` still runs in file/position mode (measured: §3).
- **Foreign keys moved from InnoDB to the SQL layer** (9.6). The notes say this "allows for more
  comprehensive binary logs", so cascaded child-row changes now reach the binlog. 1.1 reads only
  the parent row's change on 8.4; on 9.6 and later a mirrored child table also gets the cascade's
  own row events. That's more correct, but it's a change in what reaches the lake. The old
  behaviour comes back with `innodb_native_foreign_keys`. Not measured here.
- **Removed, none of which we read:** `replica_parallel_type` (9.5), the `semisync_master` and
  `semisync_slave` plugins (9.5), `default_authentication_plugin` (9.0), and
  `group_replication_allow_local_lower_version_join`.
- **Defaults:** replication channels encrypt (`SOURCE_SSL = 1`, 9.5); this is replica-side, not
  our connection's.
- **Data types:** `VECTOR` (9.0) is already decoded (`Type_Mapping.md`, as bytes, like MariaDB's).
- **26.7 and 26.10** add no change to the binary log, its variables, `SHOW BINARY LOG STATUS`,
  `SHOW REPLICA STATUS`, the replication privileges or the event types. 26.7's Change Stream
  Applier is a replica-side applier.

### 2.3 MariaDB 12.0–12.3 and 13.0–13.1 (release notes)

- **The InnoDB-based binary log** (12.3, opt-in: `log_bin` with `binlog_storage_engine=innodb`).
  Its documented rules:
  - Positions are GTIDs only. "specifying a filename and file offset is not available", and
    "File offsets and file boundaries are no longer meaningful".
  - `BINLOG_GTID_POS()` is "not available with the new binlog".
  - There are no rotate events and no format description per file. The binlog "appears as a
    single unbroken stream of events to clients", and "The format of individual replication
    events is the same."
  - Files are `binlog-000000.ibb`, preallocated at `max_binlog_size`.

  **Measured on 12.3.4:**
  - `@@binlog_storage_engine` reads `innodb`.
  - `SHOW BINLOG STATUS` still returns a file (`binlog-000000.ibb`) and a position (`17440`),
    plus a new `Gtid_Binlog_Pos` column.
  - `SELECT BINLOG_GTID_POS(…)` fails with error 4247.
  - Two 1 GiB files exist after start.
  - Our MySQL source fails on it. In GTID mode, 21 of 56 integration tests fail. Every failure is
    one of two causes:
    1. Our file-name parser expects `<base>.<NNNNNN>` and refuses `binlog-000000.ibb`, both in
       the server's position and in the stream ("invalid binlog position").
    2. The start's purge check and the resume check call `BINLOG_GTID_POS` (`position.rs`
       `Retention::MariadbOldest`, `start.rs` `BOUNDARY_QUERY`).
  - In file/position mode, 26 of 56 fail. Those are the same two causes plus positions that
    can't exist on this binlog.
- **`utf8` means `utf8mb4` by default** (13.1, MDEV-30041). Our MariaDB tests pass on 13.1 (§3).
- **`DENY`**, negative grants (13.1). A denial wins over a grant. Our privilege checks read
  grants, so a denied `REPLICATION SLAVE` shows as granted until the dump fails. The dump's own
  refusal is the fallback. Not measured.
- **`binlog_row_event_max_size` defaults to 64 KiB** (13.0), and row events larger than
  `max_packet_size` are fragmented (12.3, MDEV-32570). Our tests pass on 12.3 and 13.1; a row
  event fragmented past `max_packet_size` wasn't exercised.
- **Others:** a `caching_sha2_password` plugin for MySQL compatibility (12.3), an `XML` type
  (12.3; not measured, nothing says how it is logged), and three variables removed in 12.0
  (`big_tables`, `large_page_size`, `storage_engine`), none of which we read.
- **MDEV-39788:** a replica upgraded to 12.3.2 lost its `master_use_gtid`. It's fixed in 12.3.3
  and concerns replicas, not our dump.

## 3. Measured: our sources on the new servers

Our own source integration tests ran against each new server, on 2026-12-12 at `50a6430`. The
TLS module was skipped, because it runs against the fixed TLS containers. Each server took the
port of the test-infra target it stood in for; the compose file and logs are in the session's
scratchpad. Each server's traffic was checked: on MySQL 9.7.4, 428 connections and 126 tables
created; on 26.10.0 file/position mode, 333 and 124.

| Server | As target | Result |
|---|---|---|
| PostgreSQL 19.0, `wal_level = logical` | `DATA_AVALANCHE_PG_PORT` | **66/66**; with the slot-invalidation and synchronous-commit files, 68/68 |
| PostgreSQL 19.0, `wal_level = replica` | `DATA_AVALANCHE_PG_PORT` | 64/66: the start check's refusal (§2.1) |
| MySQL 9.7.4, GTID | `mysql-84` | **56/56** |
| MySQL 9.7.4, file/position | `mysql-84-nogtid` | **56/56** |
| MySQL 26.10.0, GTID | `mysql-84` | **56/56** |
| MySQL 26.10.0, file/position | `mysql-84-nogtid` | **56/56** |
| MariaDB 12.3.4, GTID | `mariadb-118` | **56/56** |
| MariaDB 12.3.4, file/position | `mariadb-118-binlog` | **56/56** |
| MariaDB 13.1.2, GTID | `mariadb-118` | **56/56** |
| MariaDB 13.1.2, file/position | `mariadb-118-binlog` | **56/56** |
| MariaDB 12.3.4, InnoDB binlog, GTID | `mariadb-118` | 35/56: two causes (§2.3) |
| MariaDB 12.3.4, InnoDB binlog, file/position | `mariadb-118-binlog` | 30/56 |

**Not measured here:**
- The E2E suite, bench, chaos and k3s on any new server.
- TLS against the new servers.
- The PostgreSQL failover E2Es (primary and standby) on 19.
- MySQL 9.6's cascaded foreign-key rows.
- MariaDB's `DENY` and its fragmented row events.

A plan's verification would run these.

## 4. Decisions 1.2 needs (Oleksii)

Q-1.2-1, 2, 3, 4 and 6 were accepted as recommended (Oleksii, 2026-12-12). Q-1.2-5: the InnoDB
binlog is supported in 1.2, in GTID mode, and file/position mode on it is refused (Oleksii,
2026-12-12); §6 has what that takes.

- **Q-1.2-1, PostgreSQL's range.** 14 ended on 2026-11-12. **Recommended:** test 15–19 (19 on
  every change, 15–18 weekly), and say in the docs that 14 is past its end. The start check's
  minimum stays 14 in 1.2, so an upgrade refuses no running pipeline. Raising it is a later
  release's call.
- **Q-1.2-2, MySQL's range.** **Recommended:** support and test the LTS lines, 8.4 and 9.7 (9.7
  on every change, 8.4 weekly, both in GTID and file/position mode), as P-8 does today with 8.4
  alone. Innovation releases (26.x) aren't tested and aren't refused, which is how a 9.x
  Innovation server was treated before; 26.10 measured clean (§3). Document 9.6's cascaded
  foreign-key rows.
- **Q-1.2-3, MariaDB's range.** **Recommended:** add 12.3 LTS and test 10.11, 11.4, 11.8 and 12.3
  (12.3 on every change). Rolling releases (13.x) are treated like MySQL's Innovation releases;
  13.1 measured clean (§3).
- **Q-1.2-4, PostgreSQL 19 at `wal_level = replica`** (DA-SRC-40). **Recommended:** on
  19 and later, accept `wal_level = replica`, since the pipeline's own slot turns logical
  decoding on. Keep refusing `minimal`, and keep refusing `replica` before 19. This is a spec
  change: config §11.2's PostgreSQL rows and `Data-Flow.md`'s preflight name `wal_level =
  logical`. The docs (`configuration/sources.md`, `runbooks/source-privileges.mdx`) would say
  so, including that the server turns logical decoding off again once the last logical slot is
  gone.
- **Q-1.2-5, MariaDB's InnoDB binlog** (DA-SRC-41). Today it fails with "invalid binlog
  position", which names neither the binlog nor what to do. Two options:
  - refuse it at start, by `@@binlog_storage_engine`;
  - support it in GTID mode and refuse only file/position mode on it.

  §6 measures the second.
- **Q-1.2-6, `oid8`** (DA-TYPE-8). **Recommended:** map it like `BIGINT UNSIGNED`, to
  `decimal(20,0)` (`Type_Mapping.md`, Hop 3b), with its array. `regdatabase` reads as text, like
  the other reg-types.

## 5. What 1.2 would touch (for the plan)

- **`test-infra/compose.yaml` and `dependency-exceptions.yaml`:** new images and holds.
  `postgres-19` becomes the every-change server and `postgres-14` leaves. `mysql-97` and
  `mysql-97-nogtid` join, as does `mariadb-123`. The holds' reasons name the new ranges. An
  InnoDB-binlog MariaDB for Q-1.2-5's refusal would preallocate two 1 GiB files, so it would set
  a small `max_binlog_size`.
- **`.github/workflows/ci.yml`:** the every-change and weekly matrices, and the reserved ports.
- **The sources:** the PostgreSQL start check (Q-1.2-4), the MySQL source's refusal (Q-1.2-5),
  and the PostgreSQL type table (Q-1.2-6). P-8 in the roadmap gets updated.
- **The docs:** `configuration/sources.md`'s "Tested on" lines, the privilege runbook, and the
  upgrade notes. The 1.2 release notes would cover 14's end, MySQL 9.6's cascades and
  MariaDB's InnoDB binlog.

## 6. The InnoDB binlog in GTID mode: what it takes (measured 2026-12-12)

A throwaway spike, not committed, made two changes on `50a6430`:
- `parse_binlog_index` accepts `binlog-NNNNNN.ibb`;
- the purge pre-check takes `BINLOG_GTID_POS`'s error 4247 as "nothing known purged".

With these, 51 of the 56 MySQL-source integration tests pass on 12.3.4's InnoDB binlog in GTID
mode, against 35 without. The five that still fail:
- **Four file/position tests**: `a_file_position_checkpoint_resumes_after_itself`,
  `a_file_position_stream_opens_only_on_its_server`,
  `a_mariadb_position_off_an_event_boundary_is_another_server_s` and
  `a_server_change_found_at_the_dump_s_open_follows_the_purge_action`. They exercise the mode
  this binlog can't serve, and go with its refusal.
- **`a_two_phase_xa_of_tracked_rows_halts_the_stream`**. Measured: the InnoDB binlog logs a
  two-phase XA at its commit, as one ordinary transaction with one GTID and no `XA PREPARE`
  group. The stream has nothing to halt on and reads the transaction as any other. The test's
  expectation changes for this binlog; the code doesn't.

What the server does, measured with `--max-binlog-size=65536`:
- **Events.** Every event's `end_log_pos` is 0. The dump opens with a rotate to the file the
  GTID is in, at position 0, then a `Gtid_list`. No rotate follows at a file's end. A format
  description appears after each server restart, also at position 0, and we already skip those.
  *Note 2026-12-12: "no rotate follows at a file's end" held for this unloaded spike only. Under
  load the dump sends rotates at position 0 between transactions, some re-naming the current
  file, and dumps that start with no rotate; see `doc/v1.2/M18b-innodb-binlog.md` D-M18b.2.*
- **Purge.** A dump from a GTID state older than the oldest file is refused with "Could not find
  GTID state requested by slave in any binlog files. Probably the slave state is too old and
  required binlog files have been purged". This is the purge error (1236) the stream already
  follows through `binlog_purge_action`. After a purge at transaction boundaries, a dump from a
  kept GTID streams normally (`0-1-500` read the 102 transactions after it).
- **A defect in the server.** A `PURGE BINARY LOGS TO` that cuts through a transaction spanning
  several files left the server unable to serve **any** dump. Every one failed with "File
  './binlog-000009.ibb' not found", including from GTIDs well after the cut. MariaDB's tracker has
  no matching issue: MDEV-34504 and MDEV-31404 show the automatic purge keeping such a file, not
  cutting it. We can't fix it, but we can avoid misreading it: it isn't a purge of our position,
  and a re-snapshot wouldn't help, because the next dump fails the same way.

What 1.2 would build:

1. **Detection and refusal.** `@@binlog_storage_engine` (12.3 and later; earlier servers lack
   the variable) is read at start.
   - `replication_type: binlog` on it is refused, naming the setting and `replication_type: gtid`.
   - A config §11.2 row is a spec change.
2. **The per-change order.** `_seq` (`SourceSeq::Binlog`) needs a file number and an offset.
   - The file number comes from the opening rotate's `binlog-NNNNNN.ibb`.
   - The offset is the running sum `Offsets` already keeps when `log_pos` is 0.
   - That is strictly increasing within one dump. Since a reconnect starts a new session from
     the checkpoint, and the unflushed buffer goes with the old one, the collapse needs no more.
   - The `_seq` lineage text then orders changes within a session, not across sessions. The docs
     say so for this binlog.
3. **The purge check.** On this binlog the start skips `BINLOG_GTID_POS` and relies on the dump's
   1236. A 1236 that isn't the purge message (the defect above) halts the pipeline with the
   server's text, instead of following `binlog_purge_action`, so `re_snapshot` can't loop.
4. **Tests and CI.**
   - A `mariadb-123-innodb` service with a small `max_binlog_size`. The default preallocates
     1 GiB per file.
   - A test target that skips the file/position tests and expects the XA to stream.
   - New tests for the refusal, the order across a restart, a purge, and the cut purge's halt.
   - The target joins the MySQL E2E matrix. It runs weekly, or on every change if Oleksii wants.
5. **Docs.** The MariaDB section of `configuration/sources.md`, the position-lost runbook, and
   the release notes.

Size: four or five plan tasks, one spec patch and one CI target. That is about M17e's size,
against one task for the refusal alone. Risk:
- the feature is new upstream (12.3 is its first release);
- the purge defect above;
- semi-sync and `--convert-engine-binlog` come only with 13.2, neither of which we use.

## Sources

- PostgreSQL 19 release notes: https://www.postgresql.org/docs/19/release-19.html
- PostgreSQL versioning policy: https://www.postgresql.org/support/versioning/
- MySQL releases (26.10 manual): https://dev.mysql.com/doc/refman/26.10/en/mysql-releases.html
- What Is New in MySQL 26.10: https://dev.mysql.com/doc/refman/26.10/en/mysql-nutshell.html
- What Is New in MySQL 9.7: https://dev.mysql.com/doc/refman/9.7/en/mysql-nutshell.html
- MySQL 9.x release notes: https://dev.mysql.com/doc/relnotes/mysql/9.7/en/
- MySQL 26.10.0 release notes: https://dev.mysql.com/doc/relnotes/mysql/26.10/en/news-26-10-0.html
- MySQL downloads (LTS and Innovation labels): https://dev.mysql.com/downloads/mysql/
- MariaDB InnoDB-based binary log: https://mariadb.com/docs/server/server-management/server-monitoring-logs/binary-log/innodb-based-binary-log
- MariaDB 12.3 changes: https://mariadb.com/docs/release-notes/community-server/12.3/mariadb-12.3-changes-and-improvements
- MariaDB 13.0 changes: https://mariadb.com/docs/release-notes/community-server/13.0/mariadb-13.0-changes-and-improvements
- MariaDB 13.1 changes: https://mariadb.com/docs/release-notes/community-server/13.1/mariadb-13.1-changes-and-improvements
- MariaDB release model: https://mariadb.com/docs/release-notes/community-server/about/release-model
- MDEV-34504 (purge keeps files in use): https://www.mail-archive.com/commits@lists.mariadb.org/msg00035.html
- MDEV-31404 (binlog-in-engine review, a large transaction kept from purge): https://www.mail-archive.com/developers@lists.mariadb.org/msg00269.html
- MDEV-34705 (binlog-in-engine status): https://www.mail-archive.com/developers@lists.mariadb.org/msg00696.html
- MariaDB 13.1 stable, 13.2 RC: https://mariadb.org/mariadb-server-13-1-is-now-stable-and-13-2-reaches-release-candidate/
