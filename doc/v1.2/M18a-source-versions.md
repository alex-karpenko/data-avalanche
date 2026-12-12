---
updated: 2026-12-12
domain: Data Flow
tags: [v1.2, implementation-plan, m18a, postgres, mysql, mariadb, versions, support-matrix, wal-level, oid8, ci]
resolves: [DA-SRC-40, DA-TYPE-8]
---

# M18a — The Source Versions Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 1.2.0 supports and tests the source lines Oleksii chose on 2026-12-12 (Q-1.2-1, 2, 3, 4
and 6, `doc/research/Source_Version_Support.md` §4):
- **PostgreSQL** 15–19, with 19 on every change and 15–18 weekly. 14 is past its end; it is no
  longer tested, but it still starts.
- **MySQL** 8.4 and 9.7 LTS, with 9.7 on every change, both in GTID and file/position mode.
- **MariaDB** 10.11, 11.4, 11.8 and 12.3 LTS, with 12.3 on every change.

PostgreSQL 19 at `wal_level = replica` starts a pipeline (DA-SRC-40), and PostgreSQL 19's `oid8`
reads as `decimal(20,0)` (DA-TYPE-8).

**Architecture:**
- **Two code changes, both in the PostgreSQL source.**
  - The preflight's `wal_level` check becomes a pure function beside `standby`. It also accepts
    `replica` on 19 and later, where the pipeline's own slot turns logical decoding on (measured,
    research §2.1).
  - The built-in type table gains `oid8` (OID 6437), as `UInt64` with a new `Decode::UInt64`, and
    `regdatabase` (6490) as text. `oid8[]` follows through the catalog's array path.
- **The rest moves the test matrix.**
  - New compose services, and the every-change ones renamed to the new lines.
  - The test targets keyed by property rather than by name, and the workflows' matrices.
  - The docs' "Tested on" lines and P-8.

**Tech Stack:** Rust 1.100.1 (edition 2024); `tokio-postgres` and `mysql_async` as today; Docker
images `postgres:19`, `mysql:9.7` and `mariadb:12.3` (pulled and measured 2026-12-12); GitHub
Actions. Nothing is added to the workspace.

**Spec:**
- **The `wal_level` requirement is in no spec.** `Configuration_Specification.md` §11.2,
  `Schema_Change_Detection_and_Evolution.md` §9 and `Data-Flow.md` don't state it; only the code
  (`connector.rs`) and the docs (`getting-started.md`, `configuration/sources.md`,
  `runbooks/source-privileges.mdx`) do. So Task 1 changes no spec.
  - **Spec patch S-M18a.1 is optional** (D-M18a.2). It adds the PostgreSQL row to §9 and to
    §11.2, beside MySQL's binlog settings, and is drafted for Oleksii's approval with this plan.
- **P-8** (`doc/v1.0/00-roadmap.md` §1, decisions) names the supported lines; Tasks 3 and 4
  update it, as Q-1.2-1…3 decided.
- **Type mapping:** `doc/research/Type_Mapping.md` (PostgreSQL rows; Hop 3b `UInt64` →
  `decimal(20,0)`, as MySQL's `BIGINT UNSIGNED`).
- **Research:** `doc/research/Source_Version_Support.md` §2–§4.

## Global Constraints

- **Every-change servers** (Q-1.2-1…3): `postgres-19`, `mysql-97` (GTID) and `mysql-97-nogtid`
  (file/position, TLS off), and `mariadb-123` (GTID, and file/position as `mariadb-123-binlog`).
- **Weekly servers:** `postgres-15` … `postgres-18`; `mysql-84` and `mysql-84-nogtid`;
  `mariadb-118` (and `mariadb-118-binlog`), `mariadb-114`, `mariadb-1011`.
- **No `postgres-14` service.** The start check's minimum stays 14 (`MIN_SERVER_VERSION =
  140_000`): an upgrade refuses no running pipeline.
- **Innovation and rolling releases** (MySQL 26.x, MariaDB 13.x) are neither tested nor refused.
  The minimum checks only (`Flavour::minimum`: MySQL 8.4, MariaDB 10.11).
- **Ports** (D-M18a.4):
  - PostgreSQL 19: `postgres-19` on 55419, `postgres-tls` moved from 55419 to 55424, and
    `postgres-19-wal-replica` on 55425.
  - MySQL 9.7: `mysql-97` on 53397 and `mysql-97-nogtid` on 53398.
  - MariaDB: `mariadb-123` on 53323.
  - Every other port is unchanged.
- **TLS servers** run the every-change line: `postgres-tls` on `postgres:19`, `mysql-tls` on
  `mysql:9.7`. So do the failover pairs (`postgres-primary`, `-replica`, `-sync-primary`,
  `-sync-replica`) and the manual setup's images.
- **Accepted `wal_level` values:** `logical` on every version; `replica` on 19 and later
  (`server_version_num >= 190_000`). Refused otherwise, with the exact messages in Task 1.
- **`oid8`** reads as `ColumnValue::UInt64`, `decimal(20,0)` in Delta. `regdatabase` reads as
  text without a warning, like the other reg-types.
- Workspace lints as ever (`unsafe_code = "forbid"`, no `set_var` in tests), the quality gates
  before every commit, and one commit per task.

## Review Focus

1. **A PostgreSQL 19 server at `wal_level = minimal`** (`max_wal_senders = 0`, so no slot can
   exist). It must be refused with a message naming both accepted values; Task 1's unit test
   pins it.
2. **A PostgreSQL 18 or older server at `replica`.** It must keep the old refusal word for word:
   an operator's runbook may quote it. Task 1's unit test pins the exact text.
3. **An `oid8` above `i64::MAX`** (`18446744073709551615`). It must round-trip exactly through
   both the stream and a snapshot, and as an array element. A signed parse would fail or wrap.
   Task 2's integration cases carry `u64::MAX`.
4. **A test that keyed on a server's name** and now runs on another line. The file/position-only
   and TLS-off tests must run on both `mysql-97-nogtid` and `mysql-84-nogtid`; the failover E2E
   must fail over to the same line's GTID server. Task 4 keys them on `Target` fields, and its
   verification runs both lines.
5. **A weekly job that starts a server another job no longer provides.** The MySQL failover E2E
   needs its twin up, and the source tests' TLS module runs only on the default target. Task 4's
   workflow steps start each target with its twin, and the verification step dry-runs the
   weekly matrix's commands locally on one entry of each kind.

## Decisions and rulings

- **D-M18a.1 — `replica` is accepted on 19 and later, without a warning.**
  - Measured on 19.0: the first logical slot raises `effective_wal_level` to `logical`, and the
    pipeline's slot decodes. Once the last logical slot is gone, the level returns to `replica`.
    A pipeline always holds its own slot while it runs.
  - A warning would fire on every start of a correctly set-up server, so the docs say it instead.
  - `minimal` stays refused: logical slots can't exist there.
- **D-M18a.2 — Spec patch S-M18a.1 is optional** (Oleksii decides). The specs never carried the
  `wal_level` rule, so the change needs no spec edit. The patch adds the PostgreSQL row to Schema
  §9 and config §11.2, as MySQL's binlog settings are there. If approved, Task 1 applies it; if
  not, nothing in the code changes.
- **D-M18a.3 — Targets are chosen by property, not by name.**
  - `Target` (`crates/data-avalanche-source-mysql/tests/mysql/common.rs` and
    `crates/data-avalanche/tests/e2e/source.rs`) gains:
    - `gtid_off: bool`: the server runs with `gtid_mode = OFF`;
    - `tls: bool`: the server offers TLS;
    - `twin: Option<&'static str>`: the same line's GTID server, which the file/position failover
      E2E fails over to.
  - A test that needed `mysql-84-nogtid` now needs `gtid_off && !tls`. The TLS module keys on
    `DEFAULT_TARGET`.
- **D-M18a.4 — PostgreSQL 19 takes 55419, the `554NN` scheme.** `postgres-tls` moves to 55424.
  The `wal_level = replica` server is 55425, its own service in the default profile, so CI's
  integration job runs its test.
- **D-M18a.5 — The `wal_level = replica` test is its own binary**
  (`crates/data-avalanche-source-pg/tests/wal_replica.rs`), as `slot_invalidation.rs` is.
  `weekly.yml` names its PostgreSQL test binaries, so it never runs this one against a server
  that lacks the service.
- **D-M18a.6 — The dependency holds keep `held: "*"`.** Their reasons name P-8's rule:
  "the source support matrix (P-8: …), not a build dependency; widening it is a feature". With
  the reason that names the LTS lines for MySQL and MariaDB, `deps` reports `mysql 9.7 → 26.10`
  and `mariadb 12.3 → 13.1` as held.

## File map

| File | Task | What changes |
|---|---|---|
| `crates/data-avalanche-source-pg/src/connector.rs` | 1 | `wal_level()`, `REPLICA_DECODING_VERSION`; the preflight calls it; unit tests |
| `crates/data-avalanche-source-pg/tests/pg/common.rs` | 1 | `admin_on(port)`, `pipeline_on(port, …)`; `admin()` and `pipeline()` call them |
| `crates/data-avalanche-source-pg/tests/wal_replica.rs` | 1 | new: the `wal_level = replica` stream test |
| `test-infra/compose.yaml`, `test-infra/README.md` | 1, 3, 4 | `postgres-19-wal-replica` (1); the PostgreSQL services (3); the MySQL and MariaDB services (4) |
| `.github/workflows/ci.yml` | 1, 3, 4 | the reserved ports (1, 3, 4); the services each job starts (3, 4) |
| `docs/src/content/docs/getting-started.md`, `configuration/sources.md`, `runbooks/source-privileges.mdx` | 1, 3, 4 | `wal_level` (1); "Tested on" lines (3, 4); MySQL 9.6's cascaded rows (4) |
| `doc/specs/Schema_Change_Detection_and_Evolution.md` §9, `Configuration_Specification.md` §11.2 | 1 | S-M18a.1, only if approved |
| `crates/data-avalanche-source-pg/src/types.rs`, `src/value.rs` | 2 | `oid8` → `UInt64`, `Decode::UInt64`; `regdatabase` text; unit tests |
| `crates/data-avalanche-source-pg/tests/pg/types.rs` | 2 | the `oid8`, `oid8[]` and `regdatabase` cases on 19 and later |
| `doc/research/Type_Mapping.md`, `docs/src/content/docs/configuration/sink.md` | 2 | the `oid8` rows |
| `crates/data-avalanche-testkit/src/lib.rs`, `tests/smoke.rs` | 3, 4 | `POSTGRES_19`, `MYSQL_97`, `MARIADB_123` |
| PostgreSQL default ports: `crates/data-avalanche-source-pg/tests/pg/common.rs`, `src/test_support.rs`, `tests/pg/tls.rs`; `crates/data-avalanche-pipeline/tests/pg/common.rs`, `src/test_support.rs`; `crates/data-avalanche-cluster/src/test_support.rs`; `crates/data-avalanche/tests/e2e/source.rs`, `e2e/k3s.rs` | 3 | 55418 → 55419, `postgres-18` → `postgres-19`, the TLS port 55424; the comments naming the lines |
| `.github/workflows/weekly.yml`, `cloud.yml` | 3, 4 | the matrices and the services started |
| `test-infra/manual/up.sh`, `test-infra/manual/README.md` | 3, 4 | the images the manual setup loads |
| MySQL targets: `crates/data-avalanche-source-mysql/tests/mysql/common.rs`, `tests/mysql/main.rs`, `tests/mysql/tls.rs`, `tests/mysql/preflight.rs`, `src/connect.rs` (`live_source`); `crates/data-avalanche/tests/e2e/source.rs`, `e2e/mysql.rs` | 4 | the new targets, `DEFAULT_TARGET = "mysql-97"`, the `Target` fields, the name checks to properties |
| `dependency-exceptions.yaml` | 3, 4 | the image holds' reasons |
| `doc/v1.0/00-roadmap.md` (P-8) | 3, 4 | the supported lines |
| `doc/v1.2/README.md` | 4 | the release-notes lines |

## Verification (where the code came from)

- **Research §3**, measured 2026-12-12 on `50a6430`:
  - the PostgreSQL source's 66 integration tests on 19.0 (66/66), and on 19.0 at
    `wal_level = replica` (64/66, both failures the refusal Task 1 removes);
  - the MySQL source's 56 on MySQL 9.7.4 and 26.10.0 in both modes, and on MariaDB 12.3.4 and
    13.1.2 in both modes (56/56 each);
  - `effective_wal_level` before and after a logical slot;
  - `oid8`'s `pg_type` row (6437, category N, length 8), `_oid8` (6442, element 6437) and
    `regdatabase` (6490).
- **The E2E suite on PostgreSQL 19.0 and MySQL 9.7.4**, measured while this plan was written
  (2026-12-12, at `50a6430`, `postgres:19` and `mysql:9.7` probes standing in on 55419 and
  53384):
  - **PostgreSQL 19:** 69 of 70 in 835 s.
  - **MySQL 9.7 in GTID mode** (as `mysql-84`): 69 of 70 in 767 s.
  - **The one failure in each run** is `guards::a_source_that_stops_answering_is_reconnected_to`.
    It `docker pause`s the container named after the target (`data-avalanche-test-postgres-19-1`,
    `data-avalanche-test-mysql-84-1`), which the probes weren't. Tasks 3 and 4 give the services
    those names.
  - **Not run:** the failover E2Es on 19 (Task 3's verification runs them), and MySQL 9.7's
    file/position mode (Task 4's).
- **Tasks 1 and 2's code was replayed in a scratch workspace** on `f9dcf5d`, as written here,
  against `postgres:19` probes on 55419 (`wal_level = logical`) and 55425 (`replica`):
  - **Unit tests:** `the_wal_level_is_logical_or_replica_from_19`,
    `oid8_is_unsigned_and_regdatabase_is_text` and `an_oid8_decodes_to_its_full_range` pass; the
    crate's 107 unit tests pass.
  - **`a_replica_wal_level_streams_on_19`** passes. With the original `connector.rs` it fails at
    the preflight with "wal_level is replica; logical replication needs wal_level = logical".
  - **The `pg` suite on 19 with the helper change and the new cases:** 66/66.
  - **The cases test the change.** With the original `types.rs`, the round-trip fails on
    `("o8", Text("18446744073709551615")) vs ("o8", UInt64(18446744073709551615))`.
  - **On PostgreSQL 18** the guard skips the cases and the test passes.
  - `cargo fmt --check` and `cargo clippy -p data-avalanche-source-pg --all-targets -D warnings`
    are clean. The code blocks here are as the replay ran them; `cargo fmt` reflows a few long
    lines.
  - **Two corrections the replay made to this plan before it was presented:**
    - `wal_replica.rs` imports `ChangeStream`, whose `close` it calls;
    - the unit test's one-row catalog is collected by OID, `.map(|t| (t.oid, t))`.

## Tasks

### Task 1: PostgreSQL 19 at `wal_level = replica` (DA-SRC-40)

**Files:**
- Modify: `crates/data-avalanche-source-pg/src/connector.rs` (preflight, near `standby`; tests module)
- Modify: `crates/data-avalanche-source-pg/tests/pg/common.rs` (`admin`, `pipeline`)
- Create: `crates/data-avalanche-source-pg/tests/wal_replica.rs`
- Modify: `test-infra/compose.yaml`, `test-infra/README.md`, `.github/workflows/ci.yml` (reserved ports)
- Modify: `docs/src/content/docs/getting-started.md`, `configuration/sources.md`, `runbooks/source-privileges.mdx`
- Modify (only if S-M18a.1 is approved): `doc/specs/Schema_Change_Detection_and_Evolution.md` §9, `doc/specs/Configuration_Specification.md` §11.2

**Interfaces:**
- Produces: `pub(crate) const REPLICA_DECODING_VERSION: i32 = 190_000;` and
  `fn wal_level(server_version_num: i32, wal_level: &str) -> Result<(), String>` in
  `connector.rs`. Also `pub async fn admin_on(port: u16) -> Client` and
  `pub fn pipeline_on(port: u16, n: &Names, include: &[&str], tables: &str, postgres: &str) -> Pipeline`
  in `tests/pg/common.rs`, which `admin()` and `pipeline()` call with `port()`.

- [ ] **Step 1: Write the failing unit test** in `connector.rs`'s tests module:

```rust
/// `logical` everywhere; `replica` from PostgreSQL 19, whose first logical slot turns logical
/// decoding on (DA-SRC-40); `minimal` never. Older servers keep the old message word for word.
#[test]
fn the_wal_level_is_logical_or_replica_from_19() {
    assert_eq!(wal_level(180_000, "logical"), Ok(()));
    assert_eq!(wal_level(190_000, "logical"), Ok(()));
    assert_eq!(wal_level(190_000, "replica"), Ok(()));
    assert_eq!(wal_level(200_000, "replica"), Ok(()));
    assert_eq!(
        wal_level(180_000, "replica"),
        Err("wal_level is replica; logical replication needs wal_level = logical".into())
    );
    assert_eq!(
        wal_level(140_000, "minimal"),
        Err("wal_level is minimal; logical replication needs wal_level = logical".into())
    );
    assert_eq!(
        wal_level(190_000, "minimal"),
        Err("wal_level is minimal; logical replication needs wal_level = logical, \
             or replica on PostgreSQL 19 and later"
            .into())
    );
}
```

- [ ] **Step 2: Run it and see it fail.**
  Run: `cargo test -p data-avalanche-source-pg --lib the_wal_level_is_logical_or_replica_from_19`.
  Expected: a compile error, `cannot find function wal_level`.

- [ ] **Step 3: Implement `wal_level` and call it from `preflight`.** Replace the inline
  `if wal_level != "logical"` block with
  `if let Err(m) = wal_level(num, &wal_level_setting) { return refuse(m); }`, renaming the
  tuple's binding so it doesn't shadow the function. Add a doc comment citing DA-SRC-40 and the
  measurement in `Source_Version_Support.md` §2.1. The preflight's own doc comment reads
  "`wal_level = logical` (or `replica` on 19 and later)".

- [ ] **Step 4: Run it and see it pass.** The same command; then `cargo test -p data-avalanche-source-pg --lib`.

- [ ] **Step 5: The server and the failing integration test.**
  - **The service.** Add to `test-infra/compose.yaml`, after `postgres-18`, in the default
    profile:

```yaml
  # PostgreSQL 19 at wal_level = replica (DA-SRC-40): the pipeline's own slot turns logical
  # decoding on (effective_wal_level), so the source starts on it.
  postgres-19-wal-replica:
    <<: *pg
    image: "postgres:19"
    command: ["postgres", "-c", "wal_level=replica", "-c", "max_replication_slots=16",
              "-c", "max_wal_senders=16", "-c", "logical_decoding_work_mem=64kB"]
    ports: ["55425:5432"]
```

  - **The helpers.** In `tests/pg/common.rs`, `admin()` becomes `admin_on(port())` and
    `pipeline()` becomes `pipeline_on(port(), …)`, with the port as a parameter.
  - **The test.** Create `tests/wal_replica.rs`, its own binary (D-M18a.5):

```rust
//! PostgreSQL 19 at `wal_level = replica` (DA-SRC-40), on test-infra's
//! `postgres-19-wal-replica`. Its own binary: `weekly.yml` runs the `pg` tests against older
//! servers, which have no such service.

#[allow(dead_code)] // the helpers this test doesn't use
#[path = "pg/common.rs"]
mod common;

use data_avalanche_core::{ChangeStream, Op, StreamItem};
use data_avalanche_testkit::require_it;

use crate::common::{admin_on, cleanup, collect, connector, first_stream, fresh, pipeline_on};

const PORT: u16 = 55425;

async fn setting(a: &tokio_postgres::Client, name: &str) -> String {
    a.query_one("SELECT current_setting($1)", &[&name]).await.unwrap().get(0)
}

/// The start check accepts the server, and the pipeline's slot turns logical decoding on, so the
/// stream reads an insert.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_wal_level_streams_on_19() {
    require_it!();
    let a = admin_on(PORT).await;
    assert_eq!(setting(&a, "wal_level").await, "replica");
    let n = fresh(&a, "wal_replica", "CREATE TABLE t (id bigint PRIMARY KEY, v text);").await;
    let c = connector(&pipeline_on(PORT, &n, &["*"], "", ""));
    let p = c.preflight().await.expect("wal_level = replica on 19 is accepted");
    assert!(p.warnings.is_empty(), "{:?}", p.warnings);
    let (mut s, _, _) = first_stream(&c).await;
    assert_eq!(setting(&a, "effective_wal_level").await, "logical");
    a.execute(&format!("INSERT INTO {}.t VALUES (1, 'one')", n.schema), &[])
        .await
        .unwrap();
    let items = collect(&mut s, 1, 20).await;
    assert!(
        items
            .iter()
            .any(|i| matches!(i, StreamItem::Change(e) if e.op == Op::Insert && e.table == n.table("t"))),
        "{items:?}"
    );
    s.close().await.unwrap();
    cleanup(&a, &n).await;
}
```

- [ ] **Step 6: Run it against the new service.**
  Run: `docker compose -f test-infra/compose.yaml up -d --wait postgres-19-wal-replica && DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-source-pg --test wal_replica`.
  Expected: PASS. With Step 3 reverted it fails at `preflight` with "wal_level is replica; …".
  Then run `cargo test -p data-avalanche-source-pg --test pg` as before, to check the helper
  change.

- [ ] **Step 7: CI, README, docs and the optional spec patch.**
  - **CI.** `.github/workflows/ci.yml`'s hard-coded reservation
    (`55414-55423`) becomes `55414-55425`. `test-infra/reserve-ports.sh` reads the compose file
    itself and needs nothing.
  - **README.** `test-infra/README.md`'s service table gains the row:
    `| postgres-19-wal-replica | postgres:19, wal_level = replica (DA-SRC-40) | 55425 | same | default |`.
  - **Docs.**
    - `getting-started.md` line 17 reads `-- postgresql.conf: wal_level = logical (replica is
      enough on PostgreSQL 19 and later; a server restart applies it)`.
    - `configuration/sources.md`'s requirement line reads: "`wal_level = logical`. On
      PostgreSQL 19 and later `replica` is enough: the server turns logical decoding on while a
      logical slot exists, the pipeline's own included, and off once the last is gone
      (`effective_wal_level` shows which)."
    - `runbooks/source-privileges.mdx`'s settings block gains the same sentence under
      `wal_level = logical`.
  - **Spec.** Apply S-M18a.1 only if Oleksii approved it.

- [ ] **Step 8: Commit.**

```bash
git add crates/data-avalanche-source-pg test-infra/compose.yaml test-infra/README.md .github/workflows/ci.yml docs/src/content/docs
git commit -m "feat(source-pg): PostgreSQL 19 at wal_level = replica starts a pipeline (DA-SRC-40)"
```

### Task 2: PostgreSQL 19's `oid8` as `decimal(20,0)` (DA-TYPE-8)

**Files:**
- Modify: `crates/data-avalanche-source-pg/src/value.rs` (`Decode`, `decode`)
- Modify: `crates/data-avalanche-source-pg/src/types.rs` (`builtin`, `TEXT_OIDS`; tests)
- Modify: `crates/data-avalanche-source-pg/tests/pg/types.rs` (the cases)
- Modify: `doc/research/Type_Mapping.md`, `docs/src/content/docs/configuration/sink.md`

**Interfaces:**
- Consumes: `ColumnValue::UInt64(u64)` and `ValueType::UInt64` (core). Delta's `UInt64` →
  `decimal(20,0)` is unchanged.
- Produces: `Decode::UInt64`; `builtin(6437, …)` → `Plan::of(V::UInt64, Decode::UInt64)`.

- [ ] **Step 1: Write the failing unit tests** in `types.rs`'s tests (the module's `info`
  helper builds catalog rows):

```rust
/// PostgreSQL 19's `oid8` reads as `UInt64` (DA-TYPE-8), its array as an array of them;
/// `regdatabase` reads as text without a warning, like the other reg-types.
#[test]
fn oid8_is_unsigned_and_regdatabase_is_text() {
    let action = NumericOverflowAction::Error;
    let p = plan(6437, -1, &TypeCatalog::new(), action).unwrap();
    assert_eq!((p.value_type, p.decode, p.read_as_text), (V::UInt64, Decode::UInt64, None));
    let types: TypeCatalog = [info(6442, "_oid8", b'b', b'A', 6437, 0, -1)]
        .into_iter()
        .map(|t| (t.oid, t))
        .collect();
    let a = plan(6442, -1, &types, action).unwrap();
    assert_eq!(a.value_type, V::Array(Box::new(V::UInt64)));
    let r = plan(6490, -1, &TypeCatalog::new(), action).unwrap();
    assert_eq!((r.value_type, r.read_as_text), (V::Text, None));
}
```

  In `value.rs`'s tests, the decode test:

```rust
#[test]
fn an_oid8_decodes_to_its_full_range() {
    assert_eq!(decode(&Decode::UInt64, "0").unwrap(), ColumnValue::UInt64(0));
    assert_eq!(
        decode(&Decode::UInt64, "18446744073709551615").unwrap(),
        ColumnValue::UInt64(u64::MAX)
    );
    assert!(decode(&Decode::UInt64, "-1").is_err());
}
```

  If the existing helpers differ in name or signature (`info`'s argument order, `decode`'s), use
  theirs; the assertions stay.

- [ ] **Step 2: Run them and see them fail.**
  Run: `cargo test -p data-avalanche-source-pg --lib oid8`.
  Expected: a compile error, no variant `Decode::UInt64`.

- [ ] **Step 3: Implement.**
  - **`Decode`.** Add `UInt64` after `Int64`, with a doc comment ("`oid8`, PostgreSQL 19").
  - **The decode arm:**
    `Decode::UInt64 => V::UInt64(text.parse().map_err(|_| bad("not an oid8:", text))?)`.
  - **`builtin`:** `6437 => p(V::UInt64, Decode::UInt64),` beside `26`.
  - **`TEXT_OIDS`:** add `6490` to the "reg* types" line.
  - **Match arms.** Any `match` over `Decode` that the compiler flags gets its arm. No other
    behaviour changes.

- [ ] **Step 4: Run them and see them pass.** The same command, then `cargo test -p data-avalanche-source-pg --lib`.

- [ ] **Step 5: The integration cases.** In `tests/pg/types.rs`'s case list, after the 15+
  block:

```rust
    // oid8 and its array, and regdatabase: PostgreSQL 19 and later (DA-TYPE-8).
    if server_version >= 190_000 {
        c.push(case("o8", "oid8", vec![("'18446744073709551615'", V::UInt64(u64::MAX)), ("'7'", V::UInt64(7))]));
        c.push(case("o8a", "oid8[]", vec![("'{1,18446744073709551615}'", array(T::UInt64, vec![V::UInt64(1), V::UInt64(u64::MAX)]))]));
        c.push(case("rd", "regdatabase", vec![("'avalanche'", text("avalanche"))]));
    }
```

  Run: `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_PG_PORT=55419 cargo test -p data-avalanche-source-pg --test pg types::every_mapped_type_round_trips_through_stream_and_snapshot`
  against `postgres-19`. Until Task 3 lands, a `postgres:19` container on 55419 stands in:
  `docker run -d --rm --name pg19 -e POSTGRES_USER=avalanche -e POSTGRES_PASSWORD=avalanche -e POSTGRES_DB=avalanche -p 55419:5432 postgres:19 postgres -c wal_level=logical`.
  Then stop the container. Expected: PASS. On 18 (default port), the cases are skipped by the
  guard and the test passes as before.

- [ ] **Step 6: Docs.**
  - **`Type_Mapping.md`:** after the `oid` row, add
    `| \`oid8\` (19+) | 6437 | \`UInt64(u64)\` | \`Decimal128(20, 0)\` | \`decimal(20, 0)\` | 64-bit unsigned (DA-TYPE-8); as MySQL \`BIGINT UNSIGNED\` |`,
    and add `regdatabase` (6490) to the reg-types the document keeps as text.
  - **`configuration/sink.md`'s type table:** the row becomes
    `| MySQL \`BIGINT UNSIGNED\`, PostgreSQL \`oid8\` (19 and later) | \`decimal(20,0)\` |`.

- [ ] **Step 7: Commit.**

```bash
git add crates/data-avalanche-source-pg doc/research/Type_Mapping.md docs/src/content/docs/configuration/sink.md
git commit -m "feat(source-pg): PostgreSQL 19's oid8 reads as decimal(20,0) (DA-TYPE-8)"
```

### Task 3: PostgreSQL 15–19, 19 on every change

**Files:**
- Modify: `test-infra/compose.yaml`, `test-infra/README.md`, `test-infra/manual/up.sh`, `test-infra/manual/README.md`
- Modify: the PostgreSQL default ports and names (file map row), `crates/data-avalanche-testkit/src/lib.rs`, `tests/smoke.rs`
- Modify: `.github/workflows/ci.yml`, `weekly.yml`, `cloud.yml`
- Modify: `dependency-exceptions.yaml`, `doc/v1.0/00-roadmap.md` (P-8), `docs/src/content/docs/configuration/sources.md`

**Interfaces:**
- Produces: `data_avalanche_testkit::endpoints::POSTGRES_19` (port 55419), replacing
  `POSTGRES_18`. The default `DATA_AVALANCHE_PG_PORT` is 55419 everywhere it is read:
  source-pg tests, pipeline tests, the E2E harness' `pg_port()` and the `test_support`
  pipelines.

- [ ] **Step 1: The services.** In `test-infra/compose.yaml`:
  - add `postgres-19: { <<: *pg, image: "postgres:19", ports: ["55419:5432"] }` in the default
    profile;
  - move `postgres-18` to `profiles: [matrix]`;
  - delete `postgres-14`;
  - `postgres-tls` runs `postgres:19` on `55424:5432`;
  - the four failover services run `postgres:19`.
  - Update the header comment's "newest of each engine".

- [ ] **Step 2: The defaults.**
  - **Ports and names:** every `55418` default and `postgres-18` name in the file map's row
    becomes `55419` and `postgres-19`. That covers the `k3s.rs` host aliases and its
    `port: 55418` rewrite, and `tls.rs`'s `PORT` becomes 55424.
  - **The testkit constant:** `POSTGRES_18` → `POSTGRES_19`, and `smoke.rs` follows.
  - **The comments** that name the lines ("`postgres-18` on every change, PostgreSQL 14–17
    weekly") read "`postgres-19` on every change, PostgreSQL 15–18 weekly".
  - **What stays:** comments about a version's own behaviour ("PostgreSQL 14 sends them",
    "measured on PostgreSQL 18") are true and stay.
  - Check with `rg -n "55418|postgres-18|POSTGRES_18" crates test-infra .github`: nothing left
    but the `postgres-18` service and the weekly matrix.

- [ ] **Step 3: The workflows.**
  - **`weekly.yml`:** the `postgres` job's matrix is `[15, 16, 17, 18]`; its header comment names
    PostgreSQL 15–18 and `postgres-19`.
  - **`ci.yml`:**
    - the `e2e-gcs` start step reads `'postgres-19'`;
    - the `k3s` job starts `postgres-19 rustfs`, and its step name and comments say 19;
    - the integration job's comments say PostgreSQL 19;
    - its reserved-port string stays `55414-55425`, from Task 1.
  - **`cloud.yml`:** the start step reads `'postgres-19'`, and the header says PostgreSQL 19.

- [ ] **Step 4: The manual setup.** In `test-infra/manual/up.sh`, `image_of postgres-19`, and
  the comment's example image `docker.io/library/postgres:19`. `manual/README.md`'s
  PostgreSQL row names `postgres-19`.

- [ ] **Step 5: The holds, P-8 and the docs.**
  - **The hold.** `dependency-exceptions.yaml`'s postgres reason reads `"the source support
    matrix (P-8: PostgreSQL 15–19), not a build dependency; widening it is a feature"`.
  - **P-8's PostgreSQL clause** reads "PostgreSQL 15–19 (14, past its end on 2026-11-12, starts
    but isn't tested)". Task 4 writes the MySQL and MariaDB clauses.
  - **`configuration/sources.md`:** "Tested on PostgreSQL 14 to 18." becomes "Tested on
    PostgreSQL 15 to 19. PostgreSQL 14 reached its end on 2026-11-12: the source still starts on
    it, but it is no longer tested."
  - **`test-infra/README.md`:** its service table and the paragraphs that name `postgres-18`,
    `postgres-14…17` and the weekly versions.

- [ ] **Step 6: Verify on the new servers.** Run `test-infra/up.sh`, then
  `cargo test --workspace -- --test-threads=1` with `DATA_AVALANCHE_IT=1` and
  `DATA_AVALANCHE_SKIP_GCS=1` (or the GCS variables). Then:
  - start the replica profile and run the slice-1 E2E with `DATA_AVALANCHE_PG_REPLICA=55420:55421`
    and `DATA_AVALANCHE_PG_SYNC_REPLICA=55422:55423`, as `ci.yml`'s integration job does; the
    failover E2Es run on 19 for the first time;
  - run `weekly.yml`'s PostgreSQL commands on `postgres-15` (`--profile matrix`,
    `DATA_AVALANCHE_PG_PORT=55415`) and on `postgres-18`.
  - Expected: all green. `cargo xtask deps` lists postgres 19 as current and 15–18 as held.
  - Record the counts in "Deviations".

- [ ] **Step 7: Commit.**

```bash
git add -A test-infra crates .github dependency-exceptions.yaml doc/v1.0/00-roadmap.md docs/src/content/docs/configuration/sources.md
git commit -m "test(infra): PostgreSQL 15–19, 19 on every change; 14 leaves the matrix"
```

### Task 4: MySQL 8.4 and 9.7, MariaDB 10.11–12.3; 9.7 and 12.3 on every change

**Files:**
- Modify: `test-infra/compose.yaml`, `test-infra/README.md`, `test-infra/manual/up.sh`, `test-infra/manual/README.md`
- Modify: the MySQL targets (file map row), `crates/data-avalanche-testkit/src/lib.rs`, `tests/smoke.rs`
- Modify: `.github/workflows/ci.yml`, `weekly.yml`, `cloud.yml`
- Modify: `dependency-exceptions.yaml`, `doc/v1.0/00-roadmap.md` (P-8), `docs/src/content/docs/configuration/sources.md`, `doc/v1.2/README.md`

**Interfaces:**
- Produces: in both `Target` structs,
  `gtid_off: bool`, `tls: bool` and `twin: Option<&'static str>`, the last in the E2E's
  `Target` only. `pub const DEFAULT_TARGET: &str = "mysql-97";` in each target module.
  `endpoints::MYSQL_97` (53397), `MYSQL_97_NOGTID` (53398) and `MARIADB_123` (53323), replacing
  `MYSQL_84`, `MYSQL_84_NOGTID` and `MARIADB_118`. Weekly tests reach the older servers through
  `DATA_AVALANCHE_MYSQL`, as today.

- [ ] **Step 1: The services.** In `test-infra/compose.yaml`:
  - **New, in the default profile:**
    - `mysql-97`: `mysql-84`'s definition on `mysql:9.7` and `53397:3306`;
    - `mysql-97-nogtid`: `mysql-84-nogtid`'s on `mysql:9.7` and `53398:3306`;
    - `mariadb-123: { <<: *mariadb, image: "mariadb:12.3", ports: ["53323:3306"] }`.
  - **Moved to the `matrix` profile:** `mysql-84`, `mysql-84-nogtid` and `mariadb-118`.
  - **TLS:** `mysql-tls` runs `mysql:9.7`.
  - **`gtid_mode`:** 9.5 changed its default to `ON` (research §2.2). The nogtid services already
    pass `--gtid-mode=OFF`, so nothing else changes.

- [ ] **Step 2: The targets** (D-M18a.3).
  - **Both target tables** (`tests/mysql/common.rs`, `e2e/source.rs`) gain `mysql-97`,
    `mysql-97-nogtid`, `mariadb-123` and `mariadb-123-binlog`, each with `gtid_off`, `tls` and,
    in the E2E table, `twin`:

    | Target | `gtid_off` | `tls` | `twin` |
    |---|---|---|---|
    | `mysql-97-nogtid`, `mysql-84-nogtid` | `true` | `false` | `Some("mysql-97")`, `Some("mysql-84")` |
    | every other target | `false` | `true` | `None` |

  - **The default:** `DEFAULT_TARGET = "mysql-97"` replaces each `"mysql-84"` fallback,
    including `src/connect.rs`'s `live_source`, which gains the new targets' ports.
  - **The name checks become property checks:**
    - `preflight.rs`'s two checks: `if !(target().gtid_off && !target().tls)`, skipping with
      "skipped: needs a MySQL target with GTIDs and TLS off (a `-nogtid` server)";
    - `tls.rs`'s `default_target`: `target().name == DEFAULT_TARGET`, skipping with "the TLS
      tests run with the {DEFAULT_TARGET} target";
    - `e2e/mysql.rs`'s failover: `let Some(twin) = t.twin else { skip }`, then `target(twin)` in
      both places.
  - **Testkit:** the new endpoint constants; `smoke.rs` follows.
  - **The comments** naming the lines (`tests/mysql/main.rs`, `common.rs`, `e2e/source.rs`).

- [ ] **Step 3: Run them and see them pass on both lines.**
  - **The every-change targets:** with `test-infra/up.sh` up, run
    `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_MYSQL=<t> cargo test -p data-avalanche-source-mysql --tests`
    for `mysql-97`, `mysql-97-nogtid`, `mariadb-123` and `mariadb-123-binlog`.
  - **The weekly targets:** the same for `mysql-84-nogtid` and `mariadb-118-binlog`, with
    `--profile matrix`.
  - **Expected:** the two preflight tests run, not skip, on both `-nogtid` targets, and the TLS
    module runs on `mysql-97` only.
  - **The E2E:** run `DATA_AVALANCHE_E2E_SOURCE=mysql` on `mysql-97-nogtid` (its twin `mysql-97`
    up) and on `mariadb-123`.

- [ ] **Step 4: The workflows.**
  - **`ci.yml`:**
    - "MySQL source, other targets" loops over `mysql-97-nogtid mariadb-123 mariadb-123-binlog`;
    - `e2e-mysql`'s matrix is `[mysql-97, mysql-97-nogtid, mariadb-123]`, starting each target
      with `mysql-97`;
    - `e2e-gcs` starts `'mysql-97'`;
    - the comments follow.
  - **`weekly.yml`:**
    - the `mariadb` job becomes `mysql`, over `[mysql-84, mysql-84-nogtid, mariadb-118,
      mariadb-118-binlog, mariadb-114, mariadb-1011]`, starting `matrix.service`;
    - `e2e-mysql` includes `{target: mysql-84, service: mysql-84}`,
      `{target: mysql-84-nogtid, service: mysql-84-nogtid}`,
      `{target: mariadb-118, service: mariadb-118}`,
      `{target: mariadb-123-binlog, service: mariadb-123}`, and the 11.4 and 10.11 entries;
    - each step starts `matrix.service` and `mysql-84`, so the failover twin is up;
    - each job's `matrix.service` comes from `include`, so the source job uses `include` too.
  - **`cloud.yml`:** `'mysql-97'`, and the header says MySQL 9.7.

- [ ] **Step 5: The manual setup, holds, P-8 and docs.**
  - **The manual setup.** `test-infra/manual/up.sh` uses `image_of mysql-97` and
    `image_of mariadb-123`; `manual/README.md` follows.
  - **The holds** (D-M18a.6):
    - mysql: `"the source support matrix (P-8: MySQL's LTS lines, 8.4 and 9.7), not a build dependency; widening it is a feature"`;
    - mariadb: `"the source support matrix (P-8: MariaDB's LTS lines, 10.11, 11.4, 11.8 and 12.3), not a build dependency; widening it is a feature"`.
  - **P-8** reads "PostgreSQL 15–19 (…), MySQL 8.4 / 9.7 LTS, MariaDB 10.11 / 11.4 / 11.8 / 12.3
    LTS; Innovation and rolling releases are neither tested nor refused. CI runs the newest of
    each on every change and the full matrix weekly".
  - **`configuration/sources.md`, MySQL:** "Tested on MySQL 8.4 and 9.7, the LTS lines.
    Innovation releases (26.x) aren't tested and aren't refused." Then a paragraph: "From MySQL
    9.6, a foreign key's cascaded changes (`ON DELETE CASCADE`, `ON UPDATE CASCADE`) are written
    to the binlog as row changes of their own. A mirrored child table receives them, where 8.4
    logs only the parent's change. `innodb_native_foreign_keys` restores 8.4's behaviour."
  - **`configuration/sources.md`, MariaDB:** "tested on MariaDB 10.11, 11.4, 11.8 and 12.3, the
    LTS lines; rolling releases (13.x) aren't tested and aren't refused."
  - **`test-infra/README.md`:** its tables and paragraphs.
  - **`doc/v1.2/README.md`'s release notes:** keep the two lines, and add "**Tested on MySQL
    9.7 and MariaDB 12.3** (M18a): the every-change servers are PostgreSQL 19, MySQL 9.7 and
    MariaDB 12.3".

- [ ] **Step 6: Verify the workflows' commands.** For each changed job, dry-run its commands
  locally once on one entry of each kind:
  - `weekly.yml`'s `mysql` job on `mysql-84-nogtid`;
  - its `e2e-mysql` on `mysql-84-nogtid` (with `mysql-84` up);
  - `ci.yml`'s loop.

  Then `cargo xtask deps`: mysql 9.7 and mariadb 12.3 are current, the rest held. Record the
  counts in "Deviations".

- [ ] **Step 7: Commit.**

```bash
git add -A test-infra crates .github dependency-exceptions.yaml doc/v1.0/00-roadmap.md doc/v1.2/README.md docs/src/content/docs/configuration/sources.md
git commit -m "test(infra): MySQL 8.4 and 9.7, MariaDB 10.11–12.3; 9.7 and 12.3 on every change"
```

## After the last task

The whole-branch review, then the PR. After the merge:
- the tracker's DA-SRC-40 and DA-TYPE-8 become ✅;
- the open count goes to 1 (DA-SRC-41, M18b);
- `doc/v1.2/README.md`'s index row for this plan reads "Merged".

## Deviations during execution

### S-M18a.1 and the Spec section

The Spec section and D-M18a.2 call S-M18a.1 optional and say Task 1 changes no spec. Oleksii approved the patch
and it was applied in `c7927ae` (config §11.2, Schema §9), after Task 1.

### Task 1: PostgreSQL 19 at `wal_level = replica` (`fccb95c`)

Measured: source-pg unit tests 105 passed; the new `wal_replica` test (`a_replica_wal_level_streams_on_19`) 1 passed
on `postgres-19-wal-replica` (55425); `tests/pg` on `postgres-18` 66 passed, 5 filtered (the TLS module). The patch
S-M18a.1 was not yet applied then, so the task touched no spec.

### Task 2: `oid8` as `decimal(20,0)` (`8fa0c29`)

Measured: source-pg unit tests 107 passed; the guarded integration cases (`o8`, `o8a`, `rd`) round-trip on 19, and
`tests/pg` on 18 passes 66 with them skipped. `Type_Mapping.md` had no list of reg-types, so the `oid8` row follows
`oid` and one sentence below the table names the reg-types, `regdatabase` included.

### Task 3: PostgreSQL 15-19, 19 on every change

Measured on 2026-12-12 against the new servers:

- Default suite (`DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test --workspace -- --test-threads=1`, `postgres-19`
  and `postgres-tls` on 55424): 1915 passed, 0 failed (source-pg `tests/pg` 71, pipeline `tests/pg` 11, `wal_replica` 1).
- Slice-1 E2E with the replica pairs on 19 (`DATA_AVALANCHE_PG_REPLICA=55420:55421`,
  `DATA_AVALANCHE_PG_SYNC_REPLICA=55422:55423`): 70 passed, 0 failed, including both failover scenarios.
- `weekly.yml`'s PostgreSQL commands on `postgres-15` and on `postgres-18`: source-pg 66 + 1, pipeline 11 + 1 + 1,
  E2E 70 passed each, 0 failed.
- `cargo xtask deps`: postgres 19 current, 15-18 held with the P-8 reason; `--check` passes.
- A local `postgres-tls` container made before this task kept PostgreSQL 18's data directory in an anonymous volume, and
  `postgres:19` refused to start on it. Removing the container (`docker rm`, volume left) and starting it again fixed it.
  CI starts clean, so only a developer's long-lived containers need this.

### Task 4: MySQL 8.4 and 9.7, MariaDB 10.11-12.3

Measured on 2026-12-12 against the new servers (`DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-source-mysql --tests`,
unit tests 105 and the five integration binaries per target):

- `mysql-97`: `tests/mysql` 60 passed (the TLS module runs here, on `mysql-tls` at 9.7); binlog_purge, binlog_rotate,
  mariadb_compress, row_metadata 1 each; 0 failed.
- `mysql-97-nogtid`, `mariadb-123`, `mariadb-123-binlog`, `mysql-84-nogtid`: the same counts, 0 failed. The two preflight
  tests run, not skip, on both `-nogtid` targets; the TLS module runs on `mysql-97` only.
- `mariadb-118-binlog`: everything passes except `binlog_purge`, which fails on the long-lived local `mariadb-118`
  container (created 2026-10-03): its `PURGE BINARY LOGS` is a no-op ("is not purged because it is the current active
  binlog" on the oldest file of a 33-file index), also after a restart. The test and the server's line are unchanged by
  this task and `mariadb-123-binlog` passes it; a developer's stale volume, not a result of the new targets.
- Slice-1 E2E (`DATA_AVALANCHE_E2E_SOURCE=mysql`, `--test-threads=1`): 70 passed, 0 failed on each of `mysql-97-nogtid`
  (twin `mysql-97`, failover scenario ran), `mariadb-123` and, as `weekly.yml`'s `e2e-mysql` entry, `mysql-84-nogtid`
  (twin `mysql-84`). A first run on `mysql-97-nogtid` failed 3 crash-point scenarios ("still running after 60 s") while
  clippy and the workspace tests ran beside it; alone, they pass.
- Workflow commands: `ci.yml`'s loop (`mysql-97-nogtid mariadb-123 mariadb-123-binlog`) and `weekly.yml`'s `mysql` job
  (`mysql-84-nogtid`, `mariadb-118-binlog` above) ran as the steps run them; all four workflow files parse.
- `cargo xtask deps`: mysql 9.7 and mariadb 12.3 current in the pins; `mysql 9.7 -> 26.10`, `mysql 8.4 -> 26.10`,
  `mariadb 12.3/11.8/11.4/10.11 -> 13.1` held with the P-8 reasons (D-M18a.6).
- **`mysql-97-nogtid` needs `--enforce-gtid-consistency=OFF`.** The brief assumed `--gtid-mode=OFF` was enough, but 9.x
  defaults `enforce_gtid_consistency` to ON even with `gtid_mode = OFF` (8.4: OFF), and the rollback scenario's
  MyISAM-plus-InnoDB transaction is then refused (error 1785). The service passes the flag, with a comment.
- A local `mysql-tls` container kept MySQL 8.4's data directory in its anonymous volume; `mysql:9.7` upgraded it in place
  (data dictionary 80300 to 90200), so a plain `docker compose up -d` is enough.
- The testkit's `endpoints::MYSQL_84*` and `MARIADB_118` are replaced, as the brief says; the older targets stay in both
  target tables for the weekly runs, and `live_source` knows all of them.

### Final review

- The System-Overview spec patch ("MySQL (8.4 and 9.7 LTS)"), approved, applied in `274c97c`.
- The fix wave: the upgrade runbook's `oid8` bullet (a PostgreSQL 19 table 1.1.x copied holds `oid8` as a string; the
  first commit after the upgrade finds `decimal(20,0)` against `string` and refuses it, so the table halts; the
  `string` override or a fresh copy fixes it) and the release-notes bullets for both behaviour changes; a unit test of
  an array of `UInt64` into `List<Decimal128(20, 0)>`; `mariadb-1011` is `tls: false` in both target tables (measured:
  `have_ssl = DISABLED` on 10.11.19, `YES` on 11.4.13 and 11.8.9); the E2E header names `postgres-19` (55419); the
  preflight doc-comment fits 100 columns; the index row and these entries.
