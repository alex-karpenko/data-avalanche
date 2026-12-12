---
updated: 2026-12-12
domain: Data Flow
tags: [v1.2, implementation-plan, m18b, mariadb, binlog, innodb-binlog, gtid, purge, ci]
resolves: [DA-SRC-41]
---

# M18b — MariaDB's InnoDB Binlog Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** the MySQL source reads MariaDB 12.3's InnoDB-based binlog (`binlog_storage_engine =
innodb`) in GTID mode, and refuses file/position mode on it at start (Q-1.2-5, DA-SRC-41).

**Architecture:**
- **Detection.** The start check reads `binlog_storage_engine` on MariaDB, from
  `information_schema.GLOBAL_VARIABLES`: a row only on 12.3 and later, so older servers need no
  version gate. `replication_type: binlog` on `innodb` is refused, naming the setting and
  `replication_type: gtid`.
- **The changes' order.** On this binlog the stream's `_seq` is one running offset for the whole
  dump session (`SourceSeq::Binlog { file_index: 0, end_log_pos }`). Rotates name a file but move
  no order. This is not what the research measured; it is what holds under load (D-M18b.2).
- **The purge check.** The server has no `BINLOG_GTID_POS` (error 4247), so `prepare` checks
  nothing before the dump. The dump's own refusal (error 1236, "Could not find GTID state…") is
  already a purge, so it follows `binlog_purge_action`. A purge that cut a transaction spanning
  files breaks the server (a MariaDB defect). Its message isn't a purge message, so it halts the
  pipeline with the server's text, as today; a unit test pins that.
- **Tests and CI.** A `mariadb-123-innodb` service with 64 KiB binlog files and a test target.
  Five file/position tests skip on it, and two tests change their expectations for it. The
  source tests run on it on every change, the E2E weekly.

**Tech Stack:** Rust 1.100.1 (edition 2024); `mysql_async =0.37.1` as today; the `mariadb:12.3`
image (12.3.4, measured 2026-12-12). Nothing is added to the workspace.

**Spec:**
- **`Configuration_Specification.md` §11.2 and `Schema_Change_Detection_and_Evolution.md` §9**
  list the MySQL source's start preconditions. Neither says a binlog must have file positions.
  Spec patch **S-M18b.1** adds one MySQL row to each: `replication_type: binlog` needs a
  file-based binlog. Approved with the plan (Oleksii, 2026-12-12) and applied before Task 1.
- **Research:** `doc/research/Source_Version_Support.md` §2.3 (the InnoDB binlog's documented
  rules and what 12.3.4 does) and §6 (the spike, and what 1.2 would build).
- **Gap:** DA-SRC-41 (tracker §83.1).

## Global Constraints

- **The refusal's text**, exact: `binlog_storage_engine is innodb, which has no file positions;
  replication_type: binlog needs a file-based binlog (or use replication_type: gtid)`. It is a
  `SourceError::Permanent` from `preflight`, like the other settings refusals.
- **Detection:** `innodb` compared without case. An empty value (12.3's file binlog) and no row
  (before 12.3) are the file binlog. MySQL has no such setting: nothing is read there.
- **`_seq` on the InnoDB binlog:** `SourceSeq::Binlog { file_index: 0, end_log_pos: <running
  offset> }`, strictly increasing within one dump session. Every other binlog keeps today's
  `_seq`, unchanged.
- **The test service:** `mariadb-123-innodb`, `mariadb:12.3`, port **53324**, the `x-mariadb`
  settings plus `--log-bin --binlog-storage-engine=innodb --max-binlog-size=65536`, in the
  default profile. The default file size preallocates 1 GiB a file.
- **No `.ibb` file-name parsing.** In GTID mode nothing parses a binlog file name once `_seq`
  doesn't (D-M18b.2). `parse_binlog_index` stays as it is.
- Workspace lints as ever (`unsafe_code = "forbid"`, no `set_var` in tests), the quality gates
  before every commit, and one commit per task.

## Review Focus

1. **`replication_type: binlog` on the InnoDB binlog.** It must be refused at start with the text
   above, before any dump. Task 1's unit and integration tests pin it.
2. **MySQL, MariaDB before 12.3, and 12.3 with the file binlog.** The engine read must neither
   fail nor refuse. `@@binlog_storage_engine` itself fails with error 1193 before 12.3, which is
   why the read goes through `information_schema`. Task 1 adds an assert to
   `the_test_server_passes_preflight`, which CI runs on every MySQL and MariaDB target.
3. **A reconnect mid-stream on the InnoDB binlog.** `_seq` starts again from the new dump's
   start. Each session builds a fresh accumulator from the checkpoint (`Session::open`), and the
   Delta MERGE never compares `_seq`, so no collapse spans two sessions. The docs say `_seq`
   orders the changes of one connection on this binlog (Task 3).
4. **A checkpoint purged while the pipeline was stopped, on the InnoDB binlog.** `prepare`
   resumes, and the dump's refusal then follows `binlog_purge_action`: `re_snapshot`
   re-snapshots (the worker's path), `error` halts. Task 2's purge test runs it on the target, and
   Task 3's E2E purge scenarios run the whole pipeline through it.
5. **The cut purge (a server defect).** Every dump fails with "File './binlog-NNNNNN.ibb' not
   found", and the server doesn't even restart (measured 12.3.4: "Can't init tc log"). The
   pipeline must halt with the server's text, never re-snapshot in a loop. Task 2's unit test pins
   that the message isn't a purge.

## Decisions and rulings

- **D-M18b.1 — Detection by `binlog_storage_engine`, read from `information_schema`.**
  - Measured 2026-12-12: `innodb` on the InnoDB binlog; an empty string on 12.3 with the file
    binlog; no row on 10.11, where `@@binlog_storage_engine` fails with error 1193.
  - The read is the subquery `MARIADB_BINLOG_ENGINE` (`server.rs`). The preflight's settings row
    carries it as a seventh column; `MySqlConnector::innodb_binlog` reads it alone, for
    `retention` and the stream's open.
- **D-M18b.2 — `_seq` is a running offset for the session, not file plus offset.** The research
  (§6) planned the file number from the opening rotate and the running offset after it. Measured
  2026-12-12 under the suite's own parallel load, on 12.3.4 with 64 KiB files:
  - the dump sends rotates between transactions (367 in one run), every one at position 0, some
    naming the current file again: each reset the offset, so two changes got one `_seq`;
  - some dumps start with no rotate at all (4 in one run; their first events were `Gtid_list`,
    GTID and a query), so a change came with no file name ("invalid binlog position \"\"").

  With the research's approach (`.ibb` parsing only), the full suite failed in each of 3 loaded
  runs; with this design it passed 3 of 3. On the InnoDB binlog the stream sets no file from a
  rotate's position (it keeps the running offset and only takes the name, for messages), and
  `seq` returns `file_index: 0`. The same reset can't be provoked by a test alone (a forced
  `FLUSH`, interleaved reads and a concurrent writer of multi-file transactions all streamed in
  order), so the evidence is this measurement and the suite on the target.
- **D-M18b.3 — The purge check on the InnoDB binlog is the dump's.**
  - `Retention::MariadbUnreported`: `purged` returns `None` for a MariaDB GTID checkpoint.
  - The dump's 1236 "Could not find GTID state requested by slave in any binlog files…" is
    already in `error.rs`'s purge messages (measured: the purge test's dump on the target).
  - The cut purge's message (Review Focus 5) matches none of them, so the pipeline halts with
    it. Measured 2026-12-12 with the server's own `mariadb-binlog` as the dump: "File
    './binlog-000001.ibb' not found (Errcode: 2 \"No such file or directory\")". The client
    doesn't print the error code, so the unit test pins 1236 and 29 (`EE_FILENOTFOUND`, which
    `SHOW BINLOG EVENTS` returns for a missing file); both halt.
- **D-M18b.4 — File/position mode is refused at start** (S-M18b.1). The settings check, beside
  `gtid_mode`'s, with the text in Global Constraints.
- **D-M18b.5 — The target runs the source tests on every change, the E2E weekly.**
  - `ci.yml`'s "MySQL source, other targets" loop gains `mariadb-123-innodb`, about a minute.
  - `weekly.yml`'s `e2e-mysql` gains `{ target: mariadb-123-innodb, service:
    mariadb-123-innodb }`.
  - **Q-M18b-1, decided (Oleksii, 2026-12-12): the E2E runs weekly.** On every change it would
    be one more `e2e-mysql` matrix entry, about 12 minutes of runner time. The feature is opt-in
    on the server, and the source tests cover the stream on every change.
- **D-M18b.6 — Tests on the target.**
  - The five tests that force `replication_type: binlog` skip there through
    `no_file_positions()`. That's one more than the spike's four:
    `a_file_the_server_could_not_have_purged_is_another_server_s`, which passed in the spike only
    because the spike parsed `.ibb` names (it reads a file/position mode's server position).
  - The two-phase XA test expects the XA to stream. Measured: this binlog logs it at its commit,
    as one transaction.
  - The purge test expects `prepare` to resume and the dump to refuse.
  - `binlog_file()` reads the file being written from the status statement. `SHOW BINARY LOGS`
    lists the next file, preallocated in the background, after it, and right after a `FLUSH`
    sometimes doesn't list it yet (measured: purging up to "the newest but one" alternated pass
    and fail).

## File map

| File | Task | Change |
|---|---|---|
| `test-infra/compose.yaml`, `test-infra/README.md` | 1, 3 | the `mariadb-123-innodb` service (1); the README's table row (1) and CI paragraph (3) |
| `crates/data-avalanche-source-mysql/src/server.rs` | 1 | `Settings::binlog_storage_engine`, `MARIADB_BINLOG_ENGINE`, `innodb_binlog`, the refusal |
| `crates/data-avalanche-source-mysql/src/connector.rs` | 1 | the preflight reads the engine; `MySqlConnector::innodb_binlog` |
| `crates/data-avalanche-source-mysql/src/connect.rs` | 1 | `live_source`'s port for `mariadb-123-innodb` |
| `crates/data-avalanche-source-mysql/tests/mysql/common.rs` | 1, 2 | `Target::innodb_binlog`, the target, `no_file_positions` (1); `binlog_file` (2) |
| `crates/data-avalanche-source-mysql/tests/mysql/preflight.rs`, `start.rs` | 1 | the refusal's test, the engine assert, five skips |
| `crates/data-avalanche-source-mysql/src/stream.rs` | 2 | `MySqlStream::innodb`, the rotate, `seq` |
| `crates/data-avalanche-source-mysql/src/position.rs`, `src/error.rs` | 2 | `Retention::MariadbUnreported`; the cut purge's unit test |
| `crates/data-avalanche-source-mysql/tests/mysql/stream.rs`, `tests/binlog_purge.rs`, `tests/mariadb_compress.rs` | 2 | the order test, the XA's branch, the purge's branch, `binlog_file` |
| `crates/data-avalanche/tests/e2e/source.rs`, `e2e/mysql.rs` | 3 | the E2E target, `Target::innodb_binlog`; the harness's `purge`, and the re-snapshot scenario's warning |
| `.github/workflows/ci.yml`, `weekly.yml` | 3 | the source loop; the weekly E2E entry |
| `docs/src/content/docs/configuration/sources.md`, `configuration/sink.md`, `runbooks/position-lost.mdx`, `runbooks/source-privileges.mdx` | 3 | the InnoDB binlog |
| `doc/v1.2/README.md` | 3 | the release notes |

## Verification (where the code came from)

Every code block below was replayed on `d1d67ef` in a scratch worktree, against MariaDB 12.3.4
containers, on 2026-12-12:
- **Unit tests:** source-mysql's lib 107 (with the new ones), fmt and clippy `-D warnings` clean.
- **`mariadb-123-innodb`, the whole source suite** (`--tests`, TLS skipped as on the fixed
  containers), 3 runs: the lib 107, `binlog_purge` 1, `binlog_rotate` 1 (it skips: GTID mode),
  `mariadb_compress` 1, `mysql` 58 (5 skip there), `row_metadata` 1. All passed.
- **The order test, RED on `d1d67ef`:** "invalid binlog position \"binlog-004175.ibb\"".
- **The purge test** passed 6 runs in a row on the target, and on `mariadb-123` and `mysql-97`.
- **The cut purge:** measured on a throwaway server (D-M18b.3), with the server's own client.
- **The other every-change targets, with the final code:** `mariadb-123`, `mariadb-123-binlog`,
  `mysql-97` and `mysql-97-nogtid` each passed the same 170 tests as the target.
- **The E2E on the target** (`mariadb-123-innodb`, with `mysql-97` and RustFS up): 68 of 70 on
  the first run. The two failures were the harness's `purge`, which met the preallocated file as
  the source tests had (error 1378). With Task 3's harness changes, those two scenarios passed on
  the target, `mariadb-123` and `mysql-97`.
- **Workspace,** at the end of the replay: clippy `-D warnings` clean, and the hermetic
  `cargo test --workspace` 1921 passed.

## Tasks

### Task 1: The InnoDB binlog is detected; file/position mode on it is refused (D-M18b.1, D-M18b.4)

**Files:**
- Modify: `test-infra/compose.yaml`, `test-infra/README.md`
- Modify: `crates/data-avalanche-source-mysql/src/server.rs`, `src/connector.rs`, `src/connect.rs`
- Test: `crates/data-avalanche-source-mysql/tests/mysql/common.rs`, `tests/mysql/preflight.rs`, `tests/mysql/start.rs`

**Interfaces:**
- Produces:
  - `Settings::binlog_storage_engine: Option<String>`;
  - `pub(crate) const MARIADB_BINLOG_ENGINE: &str` and `pub(crate) fn innodb_binlog(binlog_storage_engine: Option<&str>) -> bool` in `server.rs`;
  - `pub async fn MySqlConnector::innodb_binlog(&self) -> Result<bool, SourceError>`;
  - the test target `mariadb-123-innodb` (port 53324), `Target::innodb_binlog: bool`, and `pub fn no_file_positions() -> bool` in `tests/mysql/common.rs`.

- [ ] **Step 1: The service.** In `test-infra/compose.yaml`, after `mariadb-123`:

```yaml
  # MariaDB 12.3's InnoDB-based binlog (DA-SRC-41): GTID positions only. Its files are
  # preallocated at max_binlog_size (1 GiB by default); 64 KiB ones cross often in a test run.
  mariadb-123-innodb:
    <<: *mariadb
    image: "mariadb:12.3"
    command: ["--server-id=1", "--log-bin", "--binlog-storage-engine=innodb", "--max-binlog-size=65536",
              "--binlog-format=ROW", "--binlog-row-image=FULL", "--binlog-row-metadata=FULL",
              "--gtid-strict-mode=1"]
    ports: ["53324:3306"]
```

  `test-infra/README.md`'s service table gains its row after `mariadb-123`'s: `mariadb:12.3`
  (InnoDB binlog, 64 KiB files, `gtid_strict_mode=1`), 53324, root / avalanche, default. Start
  it: `docker compose -f test-infra/compose.yaml up -d --wait mariadb-123-innodb`.

- [ ] **Step 2: The test target.** In `tests/mysql/common.rs`:
  - `Target` gains `innodb_binlog: bool`, documented "The server writes MariaDB's InnoDB-based
    binlog (`binlog_storage_engine = innodb`): GTID positions only". It is `false` on every
    existing target.
  - A new target after `mariadb-123-binlog`: `name: "mariadb-123-innodb"`, port 53324, MariaDB,
    `replication: "gtid"`, `gtid_off: false`, `tls: true` (measured: `have_ssl` is YES),
    `innodb_binlog: true`. `TARGETS` becomes `[Target; 11]`.
  - `no_file_positions()` returns `target().innodb_binlog`, and on true prints
    `skipped: {name} has no file positions (MariaDB's InnoDB binlog)`.
  - `src/connect.rs`'s `live_source` gains `"mariadb-123-innodb" => 53324`.

- [ ] **Step 3: The failing tests.**
  - **`server.rs`:** the `settings()` fixture sets `binlog_storage_engine: None`. A new test:

```rust
/// MariaDB's InnoDB binlog has GTID positions only: file/position mode on it is refused at
/// start, naming the setting and the mode that works; GTID mode starts. The file binlog of
/// 12.3 (an empty engine) and older servers (no variable) take both modes.
#[test]
fn an_innodb_binlog_refuses_file_positions() {
    let (maria, gtid, binlog) = (Flavour::Mariadb, ReplicationType::Gtid, ReplicationType::Binlog);
    let mut s = settings("12.3.4-MariaDB-ubu2404-log");
    s.binlog_storage_engine = Some("innodb".into());
    assert_eq!(
        check_settings(maria, binlog, &s),
        Err("binlog_storage_engine is innodb, which has no file positions; \
             replication_type: binlog needs a file-based binlog (or use \
             replication_type: gtid)"
            .into())
    );
    assert_eq!(check_settings(maria, gtid, &s), Ok(vec![]));
    for engine in [Some(""), None] {
        s.binlog_storage_engine = engine.map(Into::into);
        assert_eq!(check_settings(maria, binlog, &s), Ok(vec![]), "{engine:?}");
    }
    assert!(innodb_binlog(Some("InnoDB")));
    assert!(!innodb_binlog(Some("")));
    assert!(!innodb_binlog(None));
}
```

  - **`tests/mysql/preflight.rs`:**
    - `the_test_server_passes_preflight` gains
      `assert_eq!(c.innodb_binlog().await.unwrap(), target().innodb_binlog);`.
    - A new test, `an_innodb_binlog_refuses_file_positions`. It skips unless
      `target().innodb_binlog`, printing `skipped: needs MariaDB's InnoDB binlog
      (mariadb-123-innodb)`. On `fresh("preflight_innodb", "")`, a connector of
      `pipeline(&n, &["t"], "", ", replication_type: binlog")` gets from `preflight()` a
      `SourceError::Permanent(m)` with `m.starts_with("binlog_storage_engine is innodb")` and
      `m.contains("or use replication_type: gtid")`.
  - **`tests/mysql/start.rs`:** after `require_it!();`, each of these returns when
    `no_file_positions()`:
    - `a_mariadb_position_off_an_event_boundary_is_another_server_s`
    - `a_file_the_server_could_not_have_purged_is_another_server_s`
    - `a_file_position_checkpoint_resumes_after_itself`
    - `a_file_position_stream_opens_only_on_its_server`
    - `a_server_change_found_at_the_dump_s_open_follows_the_purge_action`

- [ ] **Step 4: Run them, and see them fail.**
  `cargo test -p data-avalanche-source-mysql --lib`: it fails to compile, because `Settings`
  has no field `binlog_storage_engine`.

- [ ] **Step 5: Implement.**
  - **`server.rs`:**
    - `Settings::binlog_storage_engine`, documented "MariaDB's `binlog_storage_engine` (12.3+):
      `innodb` for the InnoDB-based binlog, empty for the file binlog; `None` on MySQL and on
      MariaDB before 12.3".
    - `MARIADB_BINLOG_ENGINE = "(SELECT VARIABLE_VALUE FROM information_schema.GLOBAL_VARIABLES
      WHERE VARIABLE_NAME = 'BINLOG_STORAGE_ENGINE')"`.
    - `innodb_binlog(e)` = `e.is_some_and(|e| e.eq_ignore_ascii_case("innodb"))`.
    - In `check_settings`, after the `gtid_mode` check:
      `replication == ReplicationType::Binlog && innodb_binlog(...)` → `Err(<the text>)`.
  - **`connector.rs`:**
    - The preflight's `SELECT` gains a seventh column: `NULL` on MySQL, `MARIADB_BINLOG_ENGINE`
      on MariaDB, chosen beside `gtid_mode`'s, read into `binlog_storage_engine`.
    - `innodb_binlog()` returns `Ok(false)` on MySQL without a query. On MariaDB it reads
      `SELECT {MARIADB_BINLOG_ENGINE}` (as `Option<String>`, flattened) through
      `self.conn.command("read the binlog engine", …)` and applies `server::innodb_binlog`.
      Doc: read at each use, since the setting changes only with a restart, which the stream sees
      as a reconnect.

- [ ] **Step 6: Run them, and see them pass.**
  - `cargo test -p data-avalanche-source-mysql --lib`: all pass.
  - `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_MYSQL=<t> cargo test -p data-avalanche-source-mysql
    --test mysql preflight::`, for `t` in `mariadb-123-innodb`, `mariadb-123`,
    `mariadb-123-binlog`, `mysql-97` and `mysql-97-nogtid`: all pass. The refusal's test runs on
    `mariadb-123-innodb` only.
  - The stream and start tests on `mariadb-123-innodb` wait for Task 2.

- [ ] **Step 7: Commit.**

```bash
git add test-infra crates/data-avalanche-source-mysql
git commit -m "feat(source-mysql): MariaDB's InnoDB binlog is detected; file/position mode on it is refused at start (DA-SRC-41)"
```

### Task 2: The stream and the purge check on the InnoDB binlog (D-M18b.2, D-M18b.3, D-M18b.6)

**Files:**
- Modify: `crates/data-avalanche-source-mysql/src/stream.rs`, `src/position.rs`
- Test: `src/error.rs` (unit), `src/position.rs` (unit), `tests/mysql/common.rs`, `tests/mysql/stream.rs`, `tests/binlog_purge.rs`, `tests/mariadb_compress.rs`

**Interfaces:**
- Consumes: Task 1's `MySqlConnector::innodb_binlog`, `Target::innodb_binlog`, the target.
- Produces:
  - `Retention::MariadbUnreported`;
  - `MySqlStream`'s private `innodb: bool`;
  - `pub async fn binlog_file(a: &mut Conn) -> String` in `tests/mysql/common.rs`.

- [ ] **Step 1: The failing tests.**
  - **`tests/mysql/common.rs`**, the helper the tests share:

```rust
/// The binlog file the server writes now, from its status statement (`SHOW BINARY LOGS` isn't
/// it: MariaDB's InnoDB binlog lists the next file, preallocated in the background, after it).
pub async fn binlog_file(a: &mut Conn) -> String {
    let status: mysql_async::Row = a
        .query_first(target().flavour.status_statement())
        .await
        .unwrap()
        .expect("the binlog status");
    status.get(0).expect("the binlog file")
}
```

  - **`tests/mysql/stream.rs`**, a new test. It runs on every target and imports `SourceSeq` and
    `binlog_file`:

```rust
/// A stream's changes keep their source order (`_seq`) across binlog files. On MariaDB's InnoDB
/// binlog (64 KiB files in test-infra) the events carry no file offsets, and a rotate may name
/// the current file again: one running offset for the session orders them.
#[tokio::test]
async fn changes_keep_their_order_across_binlog_files() {
    require_it!();
    let (n, mut a) = fresh("stream_order", "CREATE TABLE t (id INT PRIMARY KEY, doc TEXT);").await;
    let c = connector(&pipeline(&n, &["t"], "", ""));
    let tables = c.resolve_tables().await.unwrap().tables;
    let first = binlog_file(&mut a).await;
    let mut s = open(&c, &tables).await;
    for id in 0..100 {
        a.exec_drop("INSERT INTO t VALUES (?, REPEAT('x', 1024))", (id,)).await.unwrap();
        if id % 10 == 9 {
            a.query_drop("FLUSH BINARY LOGS").await.unwrap();
        }
    }
    let seqs: Vec<SourceSeq> = items(&mut s, 100)
        .await
        .iter()
        .filter_map(|i| match i {
            StreamItem::Change(e) => Some(e.change_seq),
            _ => None,
        })
        .collect();
    assert_eq!(seqs.len(), 100);
    let late: Vec<_> = seqs.windows(2).filter(|w| w[0] >= w[1]).collect();
    assert!(late.is_empty(), "out of order: {late:?}");
    if target().innodb_binlog {
        assert_ne!(binlog_file(&mut a).await, first, "the rows crossed a file boundary");
    }
    shut(s).await;
    cleanup(&n).await;
}
```

  - **`a_two_phase_xa_of_tracked_rows_halts_the_stream`:** after `XA COMMIT 'two'`, on
    `target().innodb_binlog`:

```rust
        // MariaDB's InnoDB binlog logs a two-phase XA at its commit, as one transaction with no
        // XA PREPARE group (measured on 12.3.4): nothing can roll back after it is read.
        assert_eq!(
            changes(&items(&mut s, 1).await),
            [(Op::Insert, Some(ColumnValue::Int32(2)))]
        );
        shut(s).await;
```

    The `XA PREPARE` error assert stays as it is for every other target.
  - **`tests/binlog_purge.rs`:**
    - The module doc gains "MariaDB's InnoDB binlog reports no purge before the dump (no
      `BINLOG_GTID_POS`): there `prepare` resumes and the dump's refusal decides".
    - `let innodb = target().innodb_binlog;`.
    - The purge's target becomes `let current = binlog_file(&mut a).await;`, replacing "the
      newest of `binary_logs()`".
    - The loop tolerates a failed `PURGE` only when `innodb`, with
      `assert!(innodb, "{e}")`. The InnoDB binlog refuses it with error 1378 while its
      checkpoint holds the file.
    - The loop ends when `left[0].name == current`, and is asserted so after it.
    - On `innodb`, both connectors' `prepare` is `StartPlan::Resume`. Otherwise the existing
      `prepare` checks stay. The dump checks follow on every target, as now.
  - **`tests/mariadb_compress.rs`:** the `SHOW BINLOG EVENTS IN` file is
    `binlog_file(&mut w).await`. The last listed file is the preallocated one, and the statement
    fails with "Could not find target log".
  - **`position.rs`**, a unit test:

```rust
/// On MariaDB's InnoDB binlog the server reports no purge before the dump: the check passes
/// and the dump's refusal (error 1236) decides. Only a MariaDB GTID position meets it.
#[test]
fn an_innodb_binlog_leaves_the_purge_to_the_dump() {
    assert_eq!(purged(&pos("mariadb-gtid:0-1-42"), &Retention::MariadbUnreported), None);
    assert!(purged(&pos("binlog:b.000001:4"), &Retention::MariadbUnreported).is_some());
}
```

  - **`error.rs`**, a unit test. It pins today's behaviour, so it passes from the start:

```rust
/// After a purge that cut a transaction spanning files, MariaDB 12.3's InnoDB binlog refuses
/// every dump with the file it lost (a server defect, `Source_Version_Support.md` §6). That is
/// no purge of the position: `binlog_purge_action` doesn't apply, and the pipeline halts with the
/// server's text instead of re-snapshotting into the same refusal.
#[test]
fn a_lost_innodb_binlog_file_is_no_purge() {
    let m = "File './binlog-000001.ibb' not found (Errcode: 2 \"No such file or directory\")";
    for code in [1236, 29] {
        assert!(
            matches!(server(code, m, Some("mariadb-gtid:0-1-5")),
                SourceError::Permanent(t) if t == format!("{m} (error {code})")),
            "{code}"
        );
    }
}
```

- [ ] **Step 2: Run them, and see them fail.**
  - `--lib` fails to compile: there is no `Retention::MariadbUnreported`.
  - `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_MYSQL=mariadb-123-innodb cargo test -p
    data-avalanche-source-mysql --test mysql stream::changes_keep_their_order` fails with
    `invalid binlog position "binlog-NNNNNN.ibb"`.
  - The same target's `--test binlog_purge` fails at `prepare`, with error 4247 from
    `BINLOG_GTID_POS`.

- [ ] **Step 3: Implement.**
  - **`position.rs`:**
    - `Retention::MariadbUnreported`, documented "MariaDB's InnoDB-based binlog: no
      `BINLOG_GTID_POS` (error 4247), so nothing is known before the dump, whose own refusal
      (error 1236) reports a purge".
    - `purged` gives `None` for `(MariaDbGtid, MariadbUnreported)`.
    - `retention`'s MariaDB GTID branch returns `MariadbUnreported` first when
      `self.innodb_binlog().await?`.
  - **`stream.rs`:**
    - `MySqlStream` gains `innodb: bool`, documented "MariaDB's InnoDB-based binlog
      (DA-SRC-41): its events carry no file offsets, and its rotates (at times the current file
      again, at position 0) move no order. The changes' order is the running offset from the
      dump's start, one series for the session".
    - `open_stream` sets it: `mode == Mode::MariadbGtid && self.innodb_binlog().await?`.
    - The `ROTATE` arm passes `self.offsets.end()` as the position on `innodb`, else
      `r.position()`. Comment: "On the InnoDB binlog the offset runs on: the rotate only names
      the file".
    - `seq()` returns `SourceSeq::Binlog { file_index: 0, end_log_pos: end }` on `innodb`.
    - The module doc's **Order.** bullet gains "on MariaDB's InnoDB binlog, the running offset
      from the dump's start (D-M18b.2)".

- [ ] **Step 4: Run them, and see them pass.**
  - fmt, clippy `-D warnings`, `cargo test -p data-avalanche-source-mysql --lib`.
  - `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_MYSQL=<t> cargo test -p data-avalanche-source-mysql
    --tests -- --skip tls::`:
    - three times for `t = mariadb-123-innodb`, which must pass each time;
    - once each for `mariadb-123`, `mariadb-123-binlog`, `mysql-97` and `mysql-97-nogtid`.
  - Then plain `cargo test --workspace`.

- [ ] **Step 5: Commit.**

```bash
git add crates/data-avalanche-source-mysql
git commit -m "feat(source-mysql): MariaDB's InnoDB binlog in GTID mode — the changes' order and the purge check (DA-SRC-41)"
```

### Task 3: The InnoDB binlog in CI and in the docs (D-M18b.5)

**Files:**
- Modify: `crates/data-avalanche/tests/e2e/source.rs`, `crates/data-avalanche/tests/e2e/mysql.rs`
- Modify: `.github/workflows/ci.yml`, `.github/workflows/weekly.yml`, `test-infra/README.md`
- Modify: `docs/src/content/docs/configuration/sources.md`, `configuration/sink.md`, `runbooks/position-lost.mdx`, `runbooks/source-privileges.mdx`
- Modify: `doc/v1.2/README.md`

- [ ] **Step 1: The E2E target and harness.**
  - **`e2e/source.rs`:**
    - `Target` gains `innodb_binlog: bool`, documented "The server writes MariaDB's InnoDB-based
      binlog (`binlog_storage_engine = innodb`): GTID positions only, and no purge check before
      the dump". It is `false` on every existing target.
    - A new target after `mariadb-123`: `name: "mariadb-123-innodb"`, port 53324,
      `mariadb: true`, `replication: "gtid"`, `service: "mariadb-123-innodb"`,
      `gtid_off: false`, `tls: true`, `twin: None`, `innodb_binlog: true`. `TARGETS` becomes
      `[Target; 11]`.
  - **`e2e/mysql.rs`:**
    - A private `fn mysql() -> crate::source::Target`, from `Source::from_env()`; it panics
      outside a MySQL run.
    - `purge` purges up to the file the server writes. That file comes from the status statement
      (`SHOW BINLOG STATUS` on MariaDB, `SHOW BINARY LOG STATUS` on MySQL), not from the last
      listed file. A failed `PURGE` is tolerated only on `innodb_binlog`, where error 1378 comes
      while the server's checkpoint holds the file. The loop ends when `SHOW BINARY LOGS`' first
      file is the current one.
    - `a_purged_checkpoint_re_snapshots_at_the_start` expects, on `innodb_binlog`, the worker's
      warning "the stream restarts at a new position and the tables are snapshotted again". The
      dump reports the purge there, not `prepare`. Elsewhere it keeps
      "binlog_purge_action is re_snapshot, so the pipeline re-snapshots".
    - `a_purged_checkpoint_halts_under_error` is unchanged: the dump's refusal under `error`
      carries the same "binlog_purge_action is error, so the pipeline halts".

- [ ] **Step 2: The workflows.**
  - **`ci.yml`:** "MySQL source, other targets" loops over `mysql-97-nogtid mariadb-123
    mariadb-123-binlog mariadb-123-innodb`, and its comment names MariaDB 12.3's InnoDB binlog.
    `up.sh` starts the service (default profile); the reserved range `53311-53398` holds 53324.
  - **`weekly.yml`:** `e2e-mysql`'s `include` gains
    `{ target: mariadb-123-innodb, service: mariadb-123-innodb }`, and the header comment names
    it.
  - **`test-infra/README.md`:** the CI paragraph names the target in both.

- [ ] **Step 3: The docs.**
  - **`configuration/sources.md`, Positions:** the `binlog` bullet gains "MariaDB's InnoDB-based
    binlog has no file offsets, so it takes `gtid` only (see [MariaDB](#mariadb))".
  - **`configuration/sources.md`, MariaDB**, a bullet:
    - **The InnoDB-based binlog** (12.3, `binlog_storage_engine = innodb`) is read with
      `replication_type: gtid`. `binlog` is refused at start.
    - Its files have no offsets, so a change's `_seq` orders the changes read over one
      connection to the server and starts again after a reconnect. A flush never spans a
      reconnect, so the last change per key still wins.
    - The server tells of a purged position only when the stream opens, and
      `binlog_purge_action` applies then.
  - **`configuration/sink.md`, the `_seq` row:** "…as text that sorts the same way (on
    MariaDB's InnoDB binlog, within one connection to the server: see [MariaDB](…/sources/#mariadb))".
  - **`runbooks/position-lost.mdx`, "The binlog was purged"**, two paragraphs:
    - On MariaDB's InnoDB binlog the server can't tell before the stream opens. The stream's
      refusal reports the purge, and `binlog_purge_action` applies as above.
    - A `PURGE BINARY LOGS` that cut through a transaction spanning files leaves the server
      unable to stream at all ("File './binlog-NNNNNN.ibb' not found", a MariaDB 12.3 defect). The
      pipeline halts with that message, since a re-snapshot would meet the same refusal. Measured
      on 12.3.4: the server doesn't start again either. It needs its administrator, and a
      pipeline can follow only once it streams again. Purge only up to the file the server writes
      (`SHOW BINLOG STATUS`).
  - **`runbooks/source-privileges.mdx`, the MariaDB settings block:** a comment line
    `# binlog_storage_engine = innodb (12.3): replication_type: gtid only`.

- [ ] **Step 4: The release notes.** `doc/v1.2/README.md`, "For the 1.2.0 release notes":
  **MariaDB's InnoDB-based binlog** (M18b, DA-SRC-41). 12.3's `binlog_storage_engine = innodb`
  is read in GTID mode. File/position mode on it is refused at start, naming the setting. `_seq`
  orders the changes of one connection.

- [ ] **Step 5: Verify.**
  - `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 DATA_AVALANCHE_E2E_SOURCE=mysql
    DATA_AVALANCHE_MYSQL=mariadb-123-innodb cargo test -p data-avalanche --features e2e-hooks
    --test e2e -- --test-threads=1`, with `mysql-97` and RustFS up: 70 of 70.
  - The two purge scenarios (`mysql::a_purged_checkpoint`) on `mariadb-123` and `mysql-97`: they
    still pass.
  - Dry-run `ci.yml`'s loop once.
  - `cargo xtask docs --check`, and the site builds.
  - Record the counts in "Deviations".

- [ ] **Step 6: Commit.**

```bash
git add crates/data-avalanche/tests .github test-infra docs doc/v1.2/README.md doc/v1.2/M18b-innodb-binlog.md
git commit -m "test(infra): MariaDB 12.3's InnoDB binlog in CI; the docs (DA-SRC-41)"
```

## After the last task

The whole-branch review, then the PR. After the merge:
- the tracker's DA-SRC-41 becomes ✅, and the open count goes to 0;
- `doc/v1.2/README.md`'s index row reads "Merged";
- research §6's "No rotate follows at a file's end" gets a note pointing to D-M18b.2.

## Deviations during execution

- **S-M18b.1** approved with the plan (Oleksii, 2026-12-12) and applied in `779369d`; Q-M18b-1
  decided the same day: the target's E2E runs weekly (`f015d16`).
- **Task 1** (`2bb0652`): as planned. RED was the compile failure (no `binlog_storage_engine`);
  `preflight::` 7 of 7 on `mariadb-123-innodb`, `mariadb-123`, `mariadb-123-binlog`, `mysql-97`
  and `mysql-97-nogtid`; the source lib 106.
- **Task 2** (`f6dd30a`): as planned. RED as briefed (no `Retention::MariadbUnreported`; the
  order test's "invalid binlog position" on a `.ibb` file; error 4247 at `prepare`). The full
  source suite (`--tests -- --skip tls::`) passed three times on `mariadb-123-innodb` and once on
  each of the other four targets, the lib 108; the controller re-ran it once on the target.

- **Task 3.** The E2E harness change (`e2e/source.rs`, `e2e/mysql.rs`) is the replayed one.
  Measured here: the two purge scenarios (`mysql::a_purged_checkpoint`, `--test-threads=1`, with
  `DATA_AVALANCHE_E2E_SOURCE=mysql`) pass 2 of 2 on `mariadb-123-innodb`, on `mariadb-123` and on
  `mysql-97`. `ci.yml`'s loop body, run for `mariadb-123-innodb`
  (`cargo test --locked -p data-avalanche-source-mysql --tests`), passes; the loop's four targets
  are listed. `cargo xtask docs --check` passes; plain `cargo test --workspace`: 1921 passed.
  The site was not built (no `docs/node_modules` in the worktree, and nothing is installed here).
  The full slice-1 E2E on `mariadb-123-innodb` (`--test-threads=1`, `mysql-97` and RustFS up),
  run by the controller at `974b2cf`: 70 passed, 0 failed, in 826 s. The weekly header comment
  was re-wrapped after the task review (comment only).

- **Whole-branch review.** No Critical. Applied: S-M18b.2 (Data-Flow Phase 2b and Data Lineage:
  `_seq` on the InnoDB binlog orders one connection; `d4de67f`, approved). Fixes: the runbook no
  longer advises "purge only up to the file the server writes" (purging to the current file can
  still cut a transaction that started in an earlier one, and a measured cut broke every dump;
  nothing measured shows a manual purge safe; it now says to leave purging to the
  server's expiry), the research §6 note that D-M18b.2 superseded "no rotate follows", the index
  row, a note in `sources.md` that a halt message's `<file>:<offset>` is the connection's running
  offset on this binlog, and a unit test pinning that a rotate keeps the running offset (the
  rotate's offset choice and the InnoDB `_seq` are two small pure functions in `stream.rs`,
  `rotate_at` and `binlog_seq`, with the stream calling them). The purge loops in
  `binlog_purge.rs` and the E2E `purge` guard their first-row reads with messages.
