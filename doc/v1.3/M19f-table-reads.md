---
updated: 2026-12-22
domain: Sink
tags: [v1.3, implementation-plan, m19f, api, table-page, timeouts, delta, object-store]
resolves: [DA-API-22]
---

# M19f — The Table Page's Sink Reads End Soon After the Page Stops Waiting — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** fix DA-API-22 in 1.3.0 (Oleksii, 2026-12-22). The table page reads a table's facts and
columns through the sink alone, never the worker's parts, and every request that read makes is
bounded by a read profile of timeouts. A store that hangs then ends the read within 30 s,
not the minutes it takes today.

**Architecture:**
- **The defect (DA-API-22; M19e's final review, minor 7; tracker §96.1).**
  - **Today's read:** an uncached read (`api/src/tables.rs` `read_sink`) calls
    `WorkerFactory::build`, which builds the pipeline's source and its sink. Building does no I/O
    (the constructors are synchronous), so it isn't the cost.
  - **The cost:** the timeouts the read runs on. The object-store sink opens its bucket with
    `Timeouts::DATA` (60 s a request, 10 retries within 3 minutes). Delta's tables open on
    `object_store`'s defaults (30 s a request, retries within 3 minutes).
  - **What a hung store does:** the page answers after 10 s (`FACTS_WITHIN`). The read runs on in
    the background and holds its key, so every request for that table joins it and waits its own
    10 s, until the client's timeouts end it, minutes later.
- **The fix (Oleksii, 2026-12-22: the short-timeouts design):**
  - **The read profile:** `Timeouts::READ` in the storage crate.
  - **For Delta:** `DeltaLocation::with_timeouts` sets the profile as delta-rs storage options.
  - **The reader:** a new `WorkerFactory::reader` builds the sink alone, on that profile. The API
    reads through it.
- **What stays (D-M13d.7):** no sink is kept across requests, and only the facts are, for 30 s
  (`FACTS_FOR`). So a node never holds Delta table state for tables it was merely asked about.
  Kept the same: the page's 10 s wait, the one read in flight per table and generation, and the
  worker's sinks and their timeouts.

**Tech Stack:** Rust 1.100.1. `data-avalanche-storage`, `-sink-delta`, `-cluster`, `-api`, the
binary. deltalake 1.1.2 / deltalake-core 1.1.5 (`object_store` 0.13.2 under it), `object_store`
0.14.2. Nothing is added, and no state, config, wire or table format changes.

**Spec:**
- `doc/specs/Data-Flow.md` §Sink contract ("On request, a sink also reads a table's facts …"):
  unchanged. It says nothing of how, so **no spec patch**.
- Design records: `doc/v1.1/M13d-console-pipelines.md` D-M13d.7 and its Global Constraint ("No sink
  is kept across requests"). This plan keeps both.
- Evidence: tracker §96.1 (DA-API-22); the verification below.

## Global Constraints

- **`Timeouts::READ`** (`crates/data-avalanche-storage/src/backend.rs`, beside `COORDINATION` and
  `DATA`): `request` 15 s, `connect` 2 s, `max_retries` 2, `retry_timeout` 10 s. Its doc: a hung or
  failing store surfaces within about `retry_timeout + request` = 25 s, so a read the page stopped
  waiting for (10 s) ends soon after. Q-M19f-1.
- **`FACTS_READ_BOUND`** (`crates/data-avalanche-api/src/tables.rs`, beside `FACTS_FOR` and
  `FACTS_WITHIN`): 30 s, how long a read may run in all. A `Lake` field (`ends_within`), applied
  in the spawned read task around `read_sink`; past it the read fails and leaves the flight.
- **`DeltaLocation::with_timeouts(self, timeouts: &Timeouts) -> Self`** (`#[must_use]`,
  `sink-delta/src/config.rs`). A `Bucket` appends these four options after its own, so they win in
  `storage_options` (the last value of a key wins):
  - `("timeout", "<request in ms>ms")` and `("connect_timeout", "<connect in ms>ms")`: object_store's
    client keys, which delta-rs passes to each cloud's builder;
  - `("max_retries", "<n>")` and `("retry_timeout", "<ms>ms")`: delta-rs's retry keys
    (`RetryConfig::try_update_key`, deltalake-core 1.1.5).

  A `Local` location is returned unchanged. The values are written as `format!("{}ms",
  d.as_millis())`, the storage crate's own form (`backend.rs` `ms`).
- **`WorkerFactory::reader(&self, pipeline: &Pipeline) -> Result<Arc<dyn Sink>, String>`**
  (`cluster/src/controller.rs`). A provided method whose default is `self.build(pipeline).map(|p|
  p.sink)`, so every test factory keeps working unchanged (D-M19f.2).
- **The binary's `Factory::reader`** (`data-avalanche/src/wiring.rs`) builds no source and no
  MERGE gate:
  - Delta: `DeltaSink::new(delta_reader_config(&self.backend, p)?)`;
  - object store: the bucket opened with `Timeouts::READ`;
  - Iceberg: the same refusal as `build`, from one constant `ICEBERG_IN_V2`.
- **`pub fn delta_reader_config(backend: &Backend, p: &Pipeline) -> Result<DeltaSinkConfig,
  String>`** (wiring.rs): `delta_config` with `location.with_timeouts(&Timeouts::READ)`.
- **The API** (`api/src/tables.rs` `read_sink`): `factory.reader(p)?`, replacing
  `factory.build(p)?.sink`. Unchanged: `FACTS_FOR`, `FACTS_WITHIN`, the read in flight.
- **Unchanged:** the worker's sinks (`Factory::build`, `delta_sink`, `object_sink` on
  `Timeouts::DATA`), `delta_config`, the page's JSON, `openapi.json`.
- **Tests are hermetic:** the hung store is a local `std::net::TcpListener` that accepts
  connections, holds them, and never answers. No emulator, no `DATA_AVALANCHE_IT`.
- **Gates** (before each commit): `cargo fmt --all --check`; `cargo clippy --workspace
  --all-targets -- -D warnings`; `cargo clippy -p data-avalanche --features e2e-hooks
  --all-targets -- -D warnings`; `cargo test --workspace`. Task 2 touches `docs/`: `npm run build`
  there. One commit per task, plus the doc commits.

## Review Focus

1. **A slow but working store with a large Delta checkpoint.** A single GET longer than 15 s now
   fails the read (`delta_error`), where today it finished in the background and was kept. The
   page waits only 10 s anyway, and 15 s covers about 100 MB at a slow 7 MB/s link. Recorded as
   the profile's cost, not tested (Q-M19f-1).
2. **The options must reach each cloud's client.** delta-rs drops keys it doesn't know for a
   backend without an error. Pinned on S3, Azure and GCS by
   `a_read_from_a_hung_store_ends_within_the_timeouts`, with each error naming the silent
   endpoint. Its control, `without_the_timeouts_a_read_from_a_hung_store_waits`, shows the keys
   are what ends it.
3. **A location's own option of the same key** (none today: `delta_config` sets no options) must
   lose to the profile for reads. Pinned by `the_read_timeouts_win_over_the_locations_own`.
4. **A pipeline whose source can't be built** is still read: the page's facts don't need the
   source. Pinned by `the_reader_builds_no_source` and, in the API, by
   `the_page_reads_through_the_reader`, whose factory refuses `build`.
5. **The worker's sinks must not change:** a write on the read profile would fail big Parquet
   uploads. Pinned by `the_delta_reader_is_bounded_by_the_read_timeouts`: the reader's config,
   with the four options removed, equals the worker's `delta_config`.

## Decisions and rulings

- **D-M19f.1 — Short timeouts, not a kept reader (Oleksii, 2026-12-22).**
  - Considered: a read-only sink kept per pipeline and generation, so Delta refreshes a table
    incrementally instead of loading its log on every uncached read.
  - Rejected: it revises D-M13d.7, and every node asked would hold that table state in memory.
  - The log loads at most once per 30 s per table, as today.
- **D-M19f.2 — `reader` is a provided method.**
  - Its default is the worker's sink, so the nine test factories stay unchanged. The binary
    overrides it.
  - Considered: a separate trait in the API crate. Rejected: the node already carries one
    factory, and a second object would need wiring in `run.rs` for one method.
- **D-M19f.3 — The profile lives in the storage crate.** `Timeouts` is there, and the
  object-store sink uses it directly. delta-rs takes it as storage options, so the mapping to keys
  belongs to `sink-delta`, which knows delta-rs's names.
- **Q-M19f-1 — The read profile's values. Ruled (Oleksii, 2026-12-22): as recommended.** Request 15 s, connect 2 s, 2 retries
  within 10 s. That makes about 25 s for a hung store, against today's minutes, and leaves a
  single request 15 s to read a checkpoint or a listing page (Review Focus 1).
  - `COORDINATION` (3 s a request) would cut a working read of a large checkpoint.
  - A longer request bound would let a hung read hold its key longer.

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-storage/src/backend.rs`, `src/lib.rs` | 1 | `Timeouts::READ`; the crate doc names it |
| `crates/data-avalanche-sink-delta/src/config.rs` | 1 | `DeltaLocation::with_timeouts`; test `the_read_timeouts_win_over_the_locations_own` |
| `crates/data-avalanche-sink-delta/tests/sink/hung.rs` (new), `tests/sink/main.rs` | 1 | the hung-store tests |
| `crates/data-avalanche-cluster/src/controller.rs` | 2 | `WorkerFactory::reader` |
| `crates/data-avalanche/src/wiring.rs` | 2 | `delta_reader_config`, `ICEBERG_IN_V2`, `object_sink_with`, `Factory::reader`; tests |
| `crates/data-avalanche-api/src/tables.rs` | 2 | `read_sink` through `reader`; test `the_page_reads_through_the_reader` |
| `docs/src/content/docs/runbooks/pipeline-figures.md` | 2, fix wave | a read ends within 30 s in all (`FACTS_READ_BOUND`) |
| `doc/v1.3/M19f-table-reads.md`, `doc/v1.3/README.md` | plan | this plan; the index row and "For 1.3.0" |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md` | merge | DA-API-22 ✅, a dated section (its own gap PR) |

## Verification (where the code came from)

Replayed 2026-12-22 in a scratch worktree detached at `origin/main` (`44d6e1f`), with nothing
committed:
- **Task 1:** both hung-store tests pass. With the timeouts, each backend's read ended
  `Transient` in about 1.0–1.3 s. Each error named the silent endpoint and delta-rs's retry
  settings, for example: S3 "Error performing list request … in 705ms, after 1 retries,
  max_retries: 1, retry_timeout: 500ms". Without them, all three were still waiting at 3 s.
- **A finding on Azure:** `use_emulator: true` sends requests to `127.0.0.1:10000` whatever the
  endpoint, so the test's Azure location sets `use_emulator: false`, an `endpoint` and a dummy
  `account_key`. The first attempt ran against the local Azurite and passed for the wrong reason.
- **Task 2:** `the_page_reads_through_the_reader` fails on today's `read_sink`, with
  `delta_error: "no worker parts"`, and passes with `reader`. The wiring tests pass, 8 of 8.
- **The unit test** `the_read_timeouts_win_over_the_locations_own` passes.
- **Workspace gates** (both tasks applied): fmt and both clippy runs are clean. `cargo test
  --workspace` gives 2,076 passed and 0 failed: M19e's 2,070 plus the six new tests.
- **Not replayed:** the storage crate's doc bullet, and the runbook line with its `npm run build`
  (Task 2's gate).

## Tasks

### Task 1: The read timeouts, for every request a Delta read makes

**Files:**
- Modify: `crates/data-avalanche-storage/src/backend.rs` (after `Timeouts::DATA`),
  `crates/data-avalanche-storage/src/lib.rs` (the crate doc's bullet on opening a bucket)
- Modify: `crates/data-avalanche-sink-delta/src/config.rs` (`impl DeltaLocation`, the import of
  `Timeouts`, the tests module)
- Create: `crates/data-avalanche-sink-delta/tests/sink/hung.rs`; Modify: `tests/sink/main.rs`
  (`mod hung;`)

**Interfaces:**
- Produces: `Timeouts::READ`, `DeltaLocation::with_timeouts` (Global Constraints). Task 2 uses
  both.

- [ ] **Step 1: Write the failing tests.**

  In `tests/sink/hung.rs`, the module doc says what it proves and that it is hermetic. It holds:
  - `const FAST: Timeouts`: request 300 ms, connect 300 ms, `max_retries` 1, `retry_timeout`
    500 ms.
  - `fn silent_endpoint() -> String`: a `std::net::TcpListener` on `127.0.0.1:0`; a thread
    accepts and pushes each stream into a `Vec` it keeps; returns `http://<addr>`.
  - `fn locations(url: &str) -> Vec<DeltaLocation>`: bucket `lake`, prefix `p`, for:
    - S3: `endpoint`, `allow_http: true`, `region: us-east-1`, `access_key_id: k`,
      `secret_access_key: s`;
    - Azure: `account: Some("devstoreaccount1")`, `use_emulator: false`, `endpoint`,
      `account_key: a2V5`, `allow_http: true`;
    - GCS: `google_base_url`, `google_skip_signature: true`, `allow_http: true`.

  The two tests use `common::sink(location, TableDefaults::default())` and `common::items()`:

  ```rust
  #[tokio::test]
  async fn a_read_from_a_hung_store_ends_within_the_timeouts() {
      let url = silent_endpoint();
      for location in locations(&url) {
          let what = format!("{location:?}");
          let s = sink(location.with_timeouts(&FAST), TableDefaults::default());
          let start = Instant::now();
          let e = s.facts(&items()).await.unwrap_err();
          let took = start.elapsed();
          assert!(matches!(e, SinkError::Transient { .. }), "{what}: {e:?}");
          let host = url.trim_start_matches("http://");
          assert!(e.to_string().contains(host), "{what}: not the silent endpoint: {e}");
          assert!(took < Duration::from_secs(5), "{what}: took {took:?}");
      }
  }

  /// The control: without the timeouts, the same read is still waiting after 3 s.
  #[tokio::test]
  async fn without_the_timeouts_a_read_from_a_hung_store_waits() {
      let url = silent_endpoint();
      for location in locations(&url) {
          let what = format!("{location:?}");
          let s = sink(location, TableDefaults::default());
          let r = tokio::time::timeout(Duration::from_secs(3), s.facts(&items())).await;
          assert!(r.is_err(), "{what}: ended {r:?}");
      }
  }
  ```

  The unit test in `config.rs`, `the_read_timeouts_win_over_the_locations_own`:
  - A bucket with `("timeout", "1ms")` and `("endpoint", "http://x")`, `.with_timeouts(&t)` where
    `t` is request 15 s, connect 2 s, 2 retries, 10 s.
  - `storage_options(vec![])` has `timeout` = `"15000ms"`, `connect_timeout` = `"2000ms"`,
    `max_retries` = `"2"`, `retry_timeout` = `"10000ms"`, and `endpoint` still `"http://x"`.
  - `DeltaLocation::Local { root }.with_timeouts(&t)` equals the location it was given.

- [ ] **Step 2: Run them to see them fail.**
  `cargo test -p data-avalanche-sink-delta --test sink hung` and `cargo test -p
  data-avalanche-sink-delta --lib the_read_timeouts`. Expected: compile errors, since
  `with_timeouts` doesn't exist.

- [ ] **Step 3: Implement** `Timeouts::READ` and `DeltaLocation::with_timeouts` as the Global
  Constraints say. The storage crate's doc bullet names `Timeouts::READ` beside `COORDINATION`
  ("reads the API answers from: a hung store fails within about 25 s").

- [ ] **Step 4: Run them to see them pass.**
  - The same two commands. Expected: three passed; the hung test well under 5 s a backend.
  - Then the gates.

- [ ] **Step 5: Commit.**
  `feat(sink-delta): the read timeouts, for every request a Delta read makes (DA-API-22)`.

### Task 2: The table page reads through a sink alone, on the read timeouts

**Files:**
- Modify: `crates/data-avalanche-cluster/src/controller.rs` (`trait WorkerFactory`)
- Modify: `crates/data-avalanche/src/wiring.rs` (`delta_reader_config` after `delta_config`,
  `ICEBERG_IN_V2`, `Factory::object_sink_with`, `impl WorkerFactory for Factory`, tests)
- Modify: `crates/data-avalanche-api/src/tables.rs` (`read_sink`, the comment in `reading` on what
  ends a read, the tests)
- Modify: `docs/src/content/docs/runbooks/pipeline-figures.md` (§A table's page, the `delta`
  bullet)

**Interfaces:**
- Consumes: `Timeouts::READ`, `DeltaLocation::with_timeouts` (Task 1).
- Produces: `WorkerFactory::reader`, `delta_reader_config` (Global Constraints).

- [ ] **Step 1: Write the failing tests.**
  - **The API (`tables.rs` tests):** `the_page_reads_through_the_reader`.
    - A factory `ReaderOnly(MemorySink)`: its `build` returns `Err("no worker parts")`, and its
      `reader` returns the memory sink, which holds `orders` (`ensure_table`).
    - The node is `served_with("http://127.0.0.1:1", open(), …)`, and the table's schema is saved
      through the node's docs, as `a_lake_read_that_panics_leaves_the_table_to_the_next` does.
    - `page(addr, "public.orders")` is `200`, with `delta_error` null and `delta.version` 0.
  - **wiring.rs tests:**
    - `the_delta_reader_is_bounded_by_the_read_timeouts`: on `config()`'s `orders`,
      `delta_reader_config`'s location options are exactly `[("timeout", "15000ms"),
      ("connect_timeout", "2000ms"), ("max_retries", "2"), ("retry_timeout", "10000ms")]`. With the
      options cleared, the config equals `delta_config`'s.
    - `the_reader_builds_no_source`: `orders` with `source.postgres = None`. `build` is `Err`, and
      `reader`'s sink is `SinkKind::Delta`.
    - `an_iceberg_pipeline_gets_no_parts` also asserts that `reader` refuses, with "v2" in the
      text. Use `let Err(e) = … else { panic!(…) }`: `Arc<dyn Sink>` isn't `Debug`, so
      `unwrap_err` doesn't compile.
    - `an_object_store_pipeline_gets_its_sink` also asserts that `reader`'s kind is
      `SinkKind::ObjectStore`.

- [ ] **Step 2: Run them to see them fail.**
  `cargo test -p data-avalanche-api the_page_reads_through_the_reader` and `cargo test -p
  data-avalanche --lib wiring`. Expected: compile errors, since `reader` and
  `delta_reader_config` don't exist. Once the trait method exists, the API test still fails,
  `delta_error: "no worker parts"`, until `read_sink` uses it.

- [ ] **Step 3: Implement.**
  - The trait method (its doc names D-M13d.7 and DA-API-22) and `delta_reader_config`, as the
    Global Constraints say.
  - `object_sink(p)` becomes `self.object_sink_with(p, Timeouts::DATA)`, and the private
    `object_sink_with(&self, p, timeouts: Timeouts)` holds today's body.
  - `Factory::reader` matches `p.sink.kind`, and `build`'s Iceberg arm uses `ICEBERG_IN_V2`.
  - `read_sink` calls `factory.reader(p)?`. The comment on a read that never ends says the
    reader's store timeouts end it (DA-API-22).
  - **The runbook:** after "a reload shortly after has it;" add: "a store that doesn't answer
    ends the read within about 25 s, and the next request reads again;".

- [ ] **Step 4: Run them to see them pass.**
  - The same commands. Expected: the API test passes, and the wiring tests pass 8 of 8.
  - Then the gates, and `npm run build` in `docs/`.

- [ ] **Step 5: Commit.**
  `fix(api): the table page reads through a sink alone, on the read timeouts (DA-API-22)`.

## After the last task

- **Pause** for the whole-branch review (CLAUDE.md).
- **After its fixes:** push, open the PR (`1.3.0 M19f: the table page's sink reads end soon after
  the page stops waiting`), and don't merge.
- **At the merge:** the tracker's section marks DA-API-22 ✅. Open (v1) goes back to 0.

## Deviations during execution

- **The page's read on a hung store took about 30 s (up to about 50 s), not the 25 s planned.** The
  whole-branch review measured it: `facts` and `table_state` run one after the other through the
  Delta sink's per-table lock, and each waits out the timeouts. The fix wave bounds the whole read
  at `FACTS_READ_BOUND` (30 s; Oleksii, 2026-12-22), with the test
  `a_read_that_never_ends_is_ended_at_its_bound`. Also: `WorkerFactory::reader`'s doc, and the
  runbook's wrap.
