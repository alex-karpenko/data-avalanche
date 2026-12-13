---
updated: 2026-12-13
domain: Architecture
tags: [v1.2, implementation-plan, m18d, e2e, harness, replication-slot, lease, admin-console, budget]
---

# M18d — 1.1.1's Follow-ups Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** close the three follow-ups 1.1.1's verification left (`v1.1.1-release.md` §3;
`doc/v1.2/README.md`, "For 1.2.0" item 4):
- the `e2e_thresholds` E2E drops its PostgreSQL slot;
- the harness's lease read (`lease_of`) reads again after a brief network error;
- the console's first page time is measured again and explained;
- and two options for the manual-test setup's `up.sh` (Oleksii, 2026-12-13): `--image` to run an
  image already built instead of building one, and `--replicas` for another count of
  data-avalanche pods than 3.

**Architecture:**
- **The slot.** `observability::the_thresholds_are_exported_and_a_reload_moves_them` never
  stopped its node or called `E2e::cleanup`. Its slot stayed until the test's next run, which
  `E2e::new` cleans up; between releases that was weeks of WAL. The test now ends like every
  other. `E2e` also gains a `Drop` that fails a test that ends without `cleanup()`, so the next
  one is caught where it is written (D-M18d.1). And `cleanup()` drops the test's other pipelines'
  slots and publications too, those its config named with `@SOURCE(<suffix>)@`: the budget test
  left 49 (D-M18d.5, found after Task 1).
- **The lease read.** `E2e::lease_of` reads through a new `read_again`: after a
  `StoreError::Transient`, it reads again 1 s later, 4 reads at most. Any other failure fails at
  once, as today (D-M18d.2).
- **The first page.** `budget.spec.ts` logs where the time went, part by part, and puts that line
  in its failure message. The 909 ms is explained from the parts; nothing in the product changes
  (D-M18d.3).
- **The manual setup.** `test-infra/manual/up.sh` parses its options first. `--image REPO:TAG`
  imports that image into k3s (Docker pulls it when it hasn't it) and skips `k3s.sh`'s build;
  `--replicas N` reaches the chart as `replicaCount`. `k3s.sh`, which CI's smoke deploy runs, is
  unchanged (D-M18d.4).

**Tech Stack:** Rust 1.100.1, tokio, the E2E suite (`crates/data-avalanche/tests/e2e`, feature
`e2e-hooks`); Playwright 1.66.0 (`ui/e2e`); bash, k3s and Helm (`test-infra/manual`). Nothing is
added.

**Spec:**
- **No spec covers the test harness.** These are test and harness changes; no spec patch, and no
  gap (tracker §83: "no gap is opened for them").
- **The page budgets:** `doc/research/Admin_Console.md` §8 (the first page under 1 s with 50
  pipelines, a move under 300 ms). Unchanged.
- **Scope:** `doc/v1.2/README.md`, "For 1.2.0" item 4; `doc/v1.1/v1.1.1-release.md` §3; the
  manual setup's two options (Oleksii, 2026-12-13).

## Global Constraints

- **The guard's message:** ``"{test}: the test ended without `cleanup()`, leaving its slot or
  database"``. It panics only when the test isn't already panicking.
- **The retry's values:** `READS = 4`, `READ_AGAIN_AFTER = 1 s`. Only
  `StateError::Store(StoreError::Transient { .. })` is read again. The failure message is
  `"{what} doesn't read, tried {reads} of {READS}: {error}"`, with `what` = `"{id}'s lease"`.
- **The breakdown line:** `drawn in <ms> ms (the document <t>, the app ready <t>, /ui/session
  <start>–<end>, /v1/pipelines <start>–<end> ms)`, all times from the navigation's start, in the
  page's own clock.
- **The budgets are unchanged:** `FIRST_PAGE_MS = 1_000`, `MOVE_MS = 300`.
- **`up.sh`'s options:** `--no-build`, `--image REPO:TAG` (also `--image=…`), `--replicas N` (also
  `--replicas=…`), `-h`/`--help`. A wrong one prints `up.sh: <why>` and
  `usage: <path> [--no-build | --image REPO:TAG] [--replicas N]` to stderr and exits 2, before
  anything starts; `-h`/`--help` prints the usage to stdout and exits 0. `N` is 1 or more (default 3). An image with a digest (`@`) is refused; one
  without a tag gets `:latest`. Without `--image`, the image is `data-avalanche:k3s`, as today.
- **Gates:** `cargo fmt --all --check`; `cargo clippy --workspace --all-targets -- -D warnings`
  and `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings`; the
  hermetic `cargo test --workspace`; in `ui/`, `npm run check` (it type-checks `e2e/` too). One
  commit per task.

## Review Focus

1. **A test that leaves early on purpose** (a skip on the other source, a missing replica, no
   browser) after it made its `E2e` would trip the guard. Every skip in the suite
   (`postgres_only!`, `mysql_only!`, `require_browser!`, the replica and twin checks) returns
   before the `E2e` exists. Task 1's full PostgreSQL run, with the browser flows, and CI's
   MySQL/MariaDB runs pin it.
2. **A test that already failed** must report its own failure, not the guard's. The guard is
   silent while the thread panics (`std::thread::panicking()`); `E2e::new`'s cleanup of the
   leftovers stays as it is.
3. **The scenarios outside `tests/e2e`.** `tests/load` (bench, chaos, soak) shares `harness.rs`
   through `#[path]`; all five of its scenarios clean up (`cleanup()` or `Cluster::stop`). Task 1's
   compile of `--test load` and CI's unit-test step pin that it builds.
4. **A lease read that waited** in `cluster::a_killed_nodes_pipelines_are_taken_over` could come
   after the takeover: the victim's last renewal would then be the new holder's, and the test's
   "waited ≥ LEASE" would fail for the wrong reason. Task 2 asserts the read lease still names the
   victim, so such a run says so.
5. **A failure that isn't a network error** (a corrupt or unreadable lease) must not be retried
   into a 4 s delay that hides it. Task 2's `any_other_failure_isnt_read_again` pins it.
6. **`up.sh` run again with other options** (another image, fewer pods, back to the built one).
   The pods must roll onto the image asked for and scale to the count asked for; the image's
   annotation is the image's Docker id, so a re-tagged image rolls them too. Task 4's two runs, the
   second over the first, pin it.

## Decisions and rulings

- **D-M18d.1 — A `Drop` guard on `E2e`, not a source scan.**
  - `E2e` gets `cleaned: bool`, set at the end of `cleanup()`. `Drop` panics when it's unset and
    the thread isn't panicking.
  - The guard fails the test that forgot its cleanup, naming it, on its first run.
  - Considered: a hermetic test that scans the E2E sources for `cleanup()`. Rejected: tests reach
    `cleanup()` through helpers (`Cluster::stop`, `nodes.rs`), so a scan would need to know each
    helper.
  - Considered: a sweep that drops every inactive `e2e_%` slot at the suite's start. Rejected: it
    hides the forgotten cleanup instead of failing it, and would reach slots of a concurrent run.
- **D-M18d.2 — The harness reads again; the product's timeouts stay.**
  - 1.1.1's `cloud.yml` failure (run 48859064906, first attempt): the harness's own read of a lease
    on S3, through `Timeouts::COORDINATION` (2 retries within 5 s), met "error sending request"
    three times in 3 s. The product's nodes and the job's other tests passed.
  - `COORDINATION` is sized for a lease holder that must decide within half a lease. The harness
    isn't a holder. It keeps the same store and reads again on its own: 4 reads 1 s apart cover a
    brief outage of several seconds. A lasting one still fails: in about 15 s when each read
    fails in 3 s as on S3, and at most about 35 s when each runs to `COORDINATION`'s 8 s.
  - Only `Transient` is read again: a `Corrupt`, `UnsupportedVersion` or `Permanent` failure is a
    finding, not a network error.
  - `lease()` goes through `lease_of`, so both read again. The harness's other store reads are
    left as they are: none has failed.
- **D-M18d.3 — The first page: explained, not brought down.**
  - **Measured again** (2026-12-13, the plan's replay on `2f5aba2`; the same x86_64 Mac and
    containers as 1.1.1's, RustFS; PostgreSQL 19, 50 pipelines on 3 nodes): six runs drew the
    Overview in 201, 310, 293, 215, 209 and 392 ms. CI's last 19 `integration` runs on
    `ubuntu-latest` drew it in 222–569 ms.
  - **Where the time goes:** the document by 2–20 ms; the app ready by 17–50 ms; the session read
    takes 1–2 ms; then `GET /v1/pipelines` takes 139–331 ms; the page draws within 19 ms of its
    answer. The list is 67–84 % of the time.
  - **Why the list:** it reads three documents for each pipeline from the store (desired state,
    lease, status), 16 pipelines at a time (`READ_AT_ONCE`): 150 reads in 4 rounds. Its time is
    the store's latency, four times over.
  - **The 909 ms** (1.1.1's second pass, 2026-12-11 19:18 UTC) was a single run, logged with no
    parts. It came an hour after the test machine's Docker disk had filled: PostgreSQL 18 had
    crashed and restarted, and about 40 GB had just been deleted from RustFS. A store answering a
    round in about 210 ms instead of 35–83 ms makes 909 ms. The run can't be taken apart after the
    fact; the breakdown makes the next one say where its time went.
  - **Not brought down:** the budget holds with 2.5× margin locally and 1.75× in CI's slowest run,
    and the time is the store's. Reading more pipelines at once (`READ_AT_ONCE`) would trade the
    console's first page for load on every node's store at each page open; nothing measured asks
    for it.

- **D-M18d.4 — `up.sh`'s options are its own; `k3s.sh` stays as CI runs it.**
  - `up.sh` used to pass its arguments to `k3s.sh` (`--no-build`). It now parses them itself and
    calls `k3s.sh` (or `k3s.sh --no-build`) only without `--image`.
  - With `--image`, `up.sh` imports the image with its own `import` (the servers' images go the
    same way), and the chart gets `image.repository` and `image.tag` from it. `pullPolicy: Never`
    (`values.yaml`) stays: the image is in k3s's containerd, so a later run works offline.
  - The chart names an image as `repository:tag` (`statefulset.yaml`), so a digest is refused.
    The split takes the tag after the last `:` of the last path segment, so a registry port
    (`localhost:5000/da:dev`) isn't taken for a tag.
  - `--image` with `--no-build` is accepted: neither builds.

- **D-M18d.5 — `cleanup()` drops every source the test's config made** (found after Task 1;
  Oleksii, 2026-12-13).
  - After Task 1's full run, postgres-19 held 49 inactive slots, `e2e_console_app_budget_p01`–`p49`:
    `console_app::the_pages_are_drawn_within_their_budgets` runs 49 more pipelines, each with
    `@SOURCE(_pNN)@`, and drops their slots at its start, never at its end. `cleanup()` drops only
    the test's own slot, and `Cluster::stop` the spares' (`SPARES`). They were `lost` (the
    server's WAL limit had invalidated them), so they held nothing; on a server without one, each
    would hold WAL until the next run.
  - `E2e` records the suffixes of `Options::pipelines`' `@SOURCE(<suffix>)@` (`sources`), and
    `cleanup()` calls `drop_source` for each, before its own slot. Every multi-pipeline test is
    covered, with no code of its own. `Cluster::stop`'s drop of `SPARES` stays: `d` can come from
    a config written later, and a slot already dropped drops again as a no-op.
  - The guard can't see this: the test did call `cleanup()`.

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche/tests/e2e/harness.rs` | 1 | `E2e.cleaned`, `cleanup(mut self)`, `impl Drop for E2e` |
| `crates/data-avalanche/tests/e2e/observability.rs` | 1 | the thresholds test stops its node and cleans up |
| `crates/data-avalanche/tests/e2e/harness.rs` | 1b | `E2e.sources`, `source_suffixes`; `cleanup()` drops them; `mod tests` |
| `crates/data-avalanche/tests/e2e/harness.rs` | 2 | `READS`, `READ_AGAIN_AFTER`, `read_again`; `lease_of` through it; `mod tests` |
| `crates/data-avalanche/tests/e2e/cluster.rs` | 2 | the kill test's lease read names the victim |
| `ui/e2e/budget.spec.ts` | 3 | the breakdown, logged and in the failure message |
| `doc/v1.2/README.md` | 3 | item 4's result; the index row |
| `test-infra/manual/up.sh` | 4 | the options; the image and the count it deploys |
| `test-infra/manual/README.md`, `test-infra/manual/values.yaml` | 4 | the options, documented |

## Verification (where the code came from)

Every block below was replayed on `2f5aba2` in a scratch worktree on 2026-12-13, against
`test-infra/up.sh`'s containers (PostgreSQL 19, RustFS):
- **Task 1 RED:** with the guard and without the test's cleanup,
  `observability::the_thresholds_are_exported_and_a_reload_moves_them` failed in 10.6 s with
  ``thresholds: the test ended without `cleanup()`, leaving its slot or database``. **GREEN:** with
  the cleanup, it passed (10.9 s), and `pg_replication_slots` held no `e2e_thresholds` after it.
  Before the replay, postgres-19 held that slot, inactive, from an earlier run.
- **Task 1, the whole suite** on PostgreSQL 19 with the browser flows (`DATA_AVALANCHE_UI=required`,
  `DATA_AVALANCHE_BROWSER=1`), Tasks 1–3 applied: 73 passed (70 E2E and Task 2's 3), 0 failed, in
  17.5 min. No test tripped the guard; the kill test passed with Task 2's assertion; the first page
  drew in 270 ms (the document 69, the app ready 89, `/ui/session` 89–91, `/v1/pipelines`
  107–256 ms). `--test load --no-run` builds.
- **Task 1b** (2026-12-13, on Task 1's `6360738`): RED is Task 1's own full run, which left the
  49 `e2e_console_app_budget_p*` slots. With the change, `harness::tests::the_other_pipelines_sources_are_found`
  passed, and the budget test passed (drawn in 232 ms) leaving 0 slots and 0 publications on
  postgres-19.
- **Task 2:** `harness::tests` 3 passed in the E2E target, with no containers. Without
  `read_again` they fail to compile: 4 × ``error[E0425]: cannot find function `read_again` in this
  scope``.
- **Task 3:** the six runs above, each printing its breakdown line.
- **Task 4** (on the test machine's k3s, 2026-12-13):
  - `bash -n` passes. `--replicas 0`, `--replicas x`, `--replicas=-1`, `--replicas` with no
    count, `--image` with no image, `--image foo@sha256:abc` and `--bogus` each print their
    reason and the usage line, and exit 2 before k3s starts.
  - `up.sh --image ghcr.io/alex-karpenko/data-avalanche:1.1.1 --replicas 2` (the released image;
    the manual config and chart are unchanged since `v1.1.1`): up in 2 min 30 s, with no build
    (`data-avalanche:k3s` kept its 2026-12-12 date). The StatefulSet: 2 replicas of that image,
    both pods Ready, one ring; their leases held 4 and 5 of the 9 pipelines, no `ERROR` logged.
  - Then `up.sh --no-build` over it: 3 replicas of `data-avalanche:k3s`, Ready in 2 min 41 s.
  - `down.sh` after.
- **Gates:** `cargo fmt --all --check` clean; `cargo clippy --workspace --all-targets -- -D warnings`
  and `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings` clean; in
  `ui/`, `npm run check`: 0 errors, 0 warnings in 435 files. Nothing the hermetic
  `cargo test --workspace` builds changes (the E2E target needs `e2e-hooks`).

## Tasks

### Task 1: The slot: the thresholds E2E cleans up, and an E2E that doesn't fails (D-M18d.1)

**Files:**
- Modify: `crates/data-avalanche/tests/e2e/harness.rs` (`struct E2e`, `E2e::on`, `E2e::cleanup`;
  a new `impl Drop for E2e` after `impl E2e`)
- Modify: `crates/data-avalanche/tests/e2e/observability.rs`
  (`the_thresholds_are_exported_and_a_reload_moves_them`'s end)

**Interfaces:**
- Produces: `E2e::cleanup(mut self)` (signature otherwise unchanged; callers don't change).

- [ ] **Step 1: Add the guard (the failing test is the thresholds E2E as it is)**

In `struct E2e`, after `client`:

```rust
    /// Set by [`Self::cleanup`]; a test that ends without it fails ([`Drop`]).
    cleaned: bool,
```

`E2e::on` builds it with `cleaned: false`. `cleanup` takes `mut self` and sets
`self.cleaned = true;` as its last statement, after `delete_prefix`. After `impl E2e`:

```rust
/// A test that ends without [`E2e::cleanup`] fails: what it made in the source would stay until
/// its next run, and on PostgreSQL its slot holds the server's WAL all that time. A test that
/// failed already leaves it to its next run ([`E2e::new`] drops it).
impl Drop for E2e {
    fn drop(&mut self) {
        if !self.cleaned && !std::thread::panicking() {
            panic!(
                "{}: the test ended without `cleanup()`, leaving its slot or database",
                self.test
            );
        }
    }
}
```

- [ ] **Step 2: Run the thresholds E2E and see it fail**

Run (containers up, `test-infra/up.sh`):
`DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1 observability::the_thresholds`
Expected: FAIL, panicking at `harness.rs` with
``thresholds: the test ended without `cleanup()`, leaving its slot or database``.

- [ ] **Step 3: End the thresholds E2E like the others**

After its last assertion (`"a threshold restarts nothing"`):

```rust
    assert!(p.terminate().await.success());
    e.cleanup().await;
```

- [ ] **Step 4: Run it again, and check the slot is gone**

Run: the command of Step 2. Expected: `1 passed`. Then
`docker exec data-avalanche-test-postgres-19-1 sh -c 'psql -U "$POSTGRES_USER" -d "${POSTGRES_DB:-$POSTGRES_USER}" -Atc "SELECT count(*) FROM pg_replication_slots WHERE slot_name = '"'"'e2e_thresholds'"'"'"'`
Expected: `0`.

- [ ] **Step 5: Run the whole E2E suite on PostgreSQL, with the browser flows**

Run: `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 DATA_AVALANCHE_UI=required DATA_AVALANCHE_BROWSER=1 cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1`
(the app built in `ui/` first: `npm ci && npm run build`).
Expected: every test passes; no ``ended without `cleanup()` `` in the output. Then
`cargo test -p data-avalanche --features e2e-hooks --test load --no-run` builds (the load
scenarios share `harness.rs`).

- [ ] **Step 6: Gates and commit**

```bash
git add crates/data-avalanche/tests/e2e/harness.rs crates/data-avalanche/tests/e2e/observability.rs
git commit -m "test(e2e): the thresholds E2E drops its slot; an E2E that ends without cleanup fails (M18d)"
```

### Task 1b: The test's other pipelines' sources are dropped too (D-M18d.5)

**Files:**
- Modify: `crates/data-avalanche/tests/e2e/harness.rs` (`struct E2e`, `E2e::on`,
  `E2e::cleanup`; a new `source_suffixes` before `drop_slot`; a new `#[cfg(test)] mod tests` at
  the end of the file)

**Interfaces:**
- Consumes: `E2e::drop_source(&self, suffix: &str)` (exists: drops slot and publication
  `<schema><suffix>` on PostgreSQL; nothing on MySQL).
- Produces: `fn source_suffixes(pipelines: &str) -> Vec<String>` (private); `mod tests` in
  `harness.rs`, which Task 2 adds to.

- [ ] **Step 1: The failing run is Task 1's**

After Task 1's full run, `SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE
'e2e\_console\_app\_budget\_p%'` on postgres-19 (the query of Task 1's Step 4) reads `49`.

- [ ] **Step 2: Write the hermetic test**

At the end of `harness.rs`:

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_other_pipelines_sources_are_found() {
        let pipelines = "  b:\n    id: b\n@SOURCE(_b)@\n  p07:\n    id: p07\n@SOURCE(_p07)@\n";
        assert_eq!(source_suffixes(pipelines), ["_b", "_p07"]);
        assert!(source_suffixes("").is_empty());
    }
}
```

Run: `cargo test -p data-avalanche --features e2e-hooks --test e2e harness::tests`
Expected: FAIL to compile, ``cannot find function `source_suffixes` ``.

- [ ] **Step 3: Record the sources, drop them at cleanup**

Before `drop_slot`:

```rust
/// The suffixes of `pipelines`' `@SOURCE(<suffix>)@` lines, in order: each names a source of its
/// own, whose slot and publication are `<schema><suffix>` ([`E2e::drop_source`]).
fn source_suffixes(pipelines: &str) -> Vec<String> {
    pipelines
        .split("@SOURCE(")
        .skip(1)
        .map(|s| s.split_once(")@").expect("@SOURCE(<suffix>)@").0.to_owned())
        .collect()
}
```

In `struct E2e`, after `cleaned`:

```rust
    /// The suffixes of [`Options::pipelines`]' `@SOURCE(<suffix>)@`: the test's other sources,
    /// which [`Self::cleanup`] drops too.
    sources: Vec<String>,
```

`E2e::on` builds it with `sources: source_suffixes(o.pipelines)`. In `cleanup`'s PostgreSQL arm,
first: `for suffix in &self.sources { self.drop_source(suffix).await; }`, then the test's own slot
as before.

- [ ] **Step 4: Run it, and the budget test**

Run: the command of Step 2. Expected: `1 passed`.
Run (the app built, `ui/node_modules` reachable):
`DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 DATA_AVALANCHE_UI=required DATA_AVALANCHE_BROWSER=1 cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1 console_app::the_pages_are_drawn`
Expected: `1 passed`; then `SELECT count(*) FROM pg_replication_slots` and
`SELECT count(*) FROM pg_publication` on postgres-19 read `0` and `0`.

- [ ] **Step 5: The cluster scenarios, and gates**

Run: `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1 cluster::`
Expected: every test passes (`Cluster::stop` drops `b` and `c`, then `cleanup()` drops them
again as a no-op). Then the slots' count reads `0`. Gates as Task 1's;
`--test load --no-run` builds.

- [ ] **Step 6: Commit**

```bash
git add crates/data-avalanche/tests/e2e/harness.rs
git commit -m "test(e2e): cleanup drops the slots of the test's other pipelines too (M18d)"
```

### Task 2: The lease read reads again after a network error (D-M18d.2)

**Files:**
- Modify: `crates/data-avalanche/tests/e2e/harness.rs` (imports; `E2e::lease_of`; `READS`,
  `READ_AGAIN_AFTER` and `read_again` before `drop_slot`; three tests in the `mod tests` Task 1b
  made)
- Modify: `crates/data-avalanche/tests/e2e/cluster.rs` (`a_killed_nodes_pipelines_are_taken_over`)

**Interfaces:**
- Consumes: `data_avalanche_state::StateError`, `data_avalanche_storage::StoreError` (crate-root
  re-exports).
- Produces: `async fn read_again<T>(what: &str, pause: Duration, read: impl AsyncFnMut() -> Result<T, StateError>) -> T`
  (private to `harness.rs`); `E2e::lease_of` unchanged in signature.

- [ ] **Step 1: Write the failing tests**

In `harness.rs`'s `mod tests` (Task 1b's), with `use std::sync::atomic::{AtomicUsize, Ordering};`
added to its imports:

```rust
    fn transient() -> StateError {
        StateError::Store(StoreError::Transient {
            key: "leases/p".into(),
            reason: "error sending request".into(),
        })
    }

    #[tokio::test]
    async fn a_transient_failure_is_read_again() {
        let reads = AtomicUsize::new(0);
        let v = read_again("the lease", Duration::ZERO, async || {
            match reads.fetch_add(1, Ordering::SeqCst) {
                0 | 1 => Err(transient()),
                _ => Ok(7),
            }
        })
        .await;
        assert_eq!((v, reads.load(Ordering::SeqCst)), (7, 3));
    }

    #[tokio::test]
    async fn a_failure_that_lasts_fails_after_the_last_read() {
        use futures_util::FutureExt;
        let reads = AtomicUsize::new(0);
        let read = read_again("the lease", Duration::ZERO, async || {
            reads.fetch_add(1, Ordering::SeqCst);
            Err::<(), _>(transient())
        });
        let why = std::panic::AssertUnwindSafe(read)
            .catch_unwind()
            .await
            .expect_err("it fails");
        let why = why.downcast_ref::<String>().expect("a message");
        assert!(
            why.starts_with("the lease doesn't read, tried 4 of 4: transient storage failure"),
            "{why}"
        );
        assert_eq!(reads.load(Ordering::SeqCst), READS);
    }

    #[tokio::test]
    #[should_panic(expected = "the lease doesn't read, tried 1 of 4: leases/p: not a valid lease")]
    async fn any_other_failure_isnt_read_again() {
        read_again("the lease", Duration::ZERO, async || {
            Err::<(), _>(StateError::Corrupt {
                key: "leases/p".into(),
                kind: "lease",
                reason: "no holder".into(),
            })
        })
        .await;
    }
```

(`tokio::spawn` can't take the `AsyncFnMut` closure's future — "implementation of `Send` is not
general enough" — hence `catch_unwind`.)

- [ ] **Step 2: Run them and see them fail**

Run: `cargo test -p data-avalanche --features e2e-hooks --test e2e harness::tests`
Expected: FAIL to compile, ``cannot find function `read_again` ``.

- [ ] **Step 3: Write `read_again` and read the lease through it**

Before `drop_slot`:

```rust
/// How many times [`read_again`] reads.
const READS: usize = 4;
/// The pause between [`read_again`]'s reads.
const READ_AGAIN_AFTER: Duration = Duration::from_secs(1);
```

`read_again(what, pause, read)`: calls `read`; on `Ok` returns the value; on
`Err(StateError::Store(StoreError::Transient { .. }))` with fewer than `READS` reads made, sleeps
`pause` and reads again; on any other error, or the last read's, panics with the message of the
Global Constraints. Its doc comment says the harness's own reads aren't the product's
(`cloud.yml`, 1.1.1).

`lease_of`:

```rust
    pub async fn lease_of(&self, id: &str) -> Option<Versioned<LeaseDoc>> {
        let leases = Leases::new(self.docs_at(&format!("{}/globals", self.prefix)));
        read_again(&format!("{id}'s lease"), READ_AGAIN_AFTER, async || {
            leases.observe(id).await
        })
        .await
    }
```

- [ ] **Step 4: Run the tests and see them pass**

Run: the command of Step 2. Expected: `4 passed` (Task 1b's and these three).

- [ ] **Step 5: The kill test says when its read came late**

In `a_killed_nodes_pipelines_are_taken_over`, the loop that records each victim lease's last
renewal reads the lease into a local, asserts it still names the victim, then records it:

```rust
    // The victim is dead: each lease it held has its last renewal now, read before its takeover
    // (a read that had to wait for the store could come after it).
            let lease = c.e.lease_of(id).await.expect("a lease").doc;
            assert_eq!(
                lease.holder_node_id, victim,
                "{id}: read after its takeover"
            );
            last.insert(id.clone(), lease);
```

Run: `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1 cluster::a_killed_nodes_pipelines_are_taken_over`
Expected: `1 passed`.

- [ ] **Step 6: Gates and commit**

```bash
git add crates/data-avalanche/tests/e2e/harness.rs crates/data-avalanche/tests/e2e/cluster.rs
git commit -m "test(e2e): the harness reads a lease again after a brief network error (M18d)"
```

### Task 3: The first page, part by part, and the docs (D-M18d.3)

**Files:**
- Modify: `ui/e2e/budget.spec.ts` (the first test)
- Modify: `doc/v1.2/README.md` (item 4; the index row)

- [ ] **Step 1: Log where the time went**

In `the Overview is drawn within … of asking for it`, after `const ms = …`, read the page's own
timings and log them, replacing the `drawn in` line:

```ts
  // Where the time went, from the page's own timings: the document, the app's script, then the
  // two reads the Overview waits on, the session's and the pipelines' (Admin_Console §8).
  const parts = await page.evaluate(() => {
    const at = (t: number) => Math.round(t);
    const nav = performance.getEntriesByType('navigation')[0] as PerformanceNavigationTiming;
    const res = performance.getEntriesByType('resource') as PerformanceResourceTiming[];
    const one = (part: string) => res.find((r) => new URL(r.name).pathname.startsWith(part));
    const span = (part: string) => {
      const r = one(part);
      return r === undefined ? `${part} unseen` : `${part} ${at(r.startTime)}–${at(r.responseEnd)}`;
    };
    return [
      `the document ${at(nav.responseEnd)}`,
      `the app ready ${at(nav.domContentLoadedEventEnd)}`,
      span('/ui/session'),
      span('/v1/pipelines'),
    ].join(', ');
  });
  console.log(`drawn in ${Math.round(ms)} ms (${parts} ms)`);
  expect(ms, `drawn in ${Math.round(ms)} ms (${parts} ms)`).toBeLessThan(FIRST_PAGE_MS);
```

- [ ] **Step 2: Run it and read the line**

Run (the app built): `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 DATA_AVALANCHE_UI=required DATA_AVALANCHE_BROWSER=1 cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1 console_app::the_pages_are_drawn`
Expected: `2 passed`, and a line `drawn in <ms> ms (the document …, the app ready …, /ui/session
…–…, /v1/pipelines …–… ms)` with `/v1/pipelines` the largest part. `npm run check` in `ui/` is clean.

- [ ] **Step 3: The docs**

`doc/v1.2/README.md`:
- item 4's three bullets each gain their outcome: the slot dropped and the guard; the read again
  (4 reads, 1 s apart, transient only); the first page measured again (the six runs and CI's
  range), the list read as most of it, the 909 ms explained as D-M18d.3 has it, and the breakdown
  kept in the test;
- the index row: **Done** with the tasks, as M18c's.

Nothing goes to "For the 1.2.0 release notes": nothing a user runs changes.

- [ ] **Step 4: Commit**

```bash
git add ui/e2e/budget.spec.ts doc/v1.2/README.md doc/v1.2/M18d-follow-ups.md
git commit -m "test(ui): the first page's time, part by part; the M18d docs (M18d)"
```

### Task 4: The manual setup's `--image` and `--replicas` (D-M18d.4)

**Files:**
- Modify: `test-infra/manual/up.sh` (its header; the options, after `ns=da-manual`; the image
  step; the Helm step)
- Modify: `test-infra/manual/README.md` (the opening paragraph, the commands, the paragraph after
  them)
- Modify: `test-infra/manual/values.yaml` (its header comment)

**Interfaces:**
- Consumes: `up.sh`'s own `import` (Docker pulls an image it hasn't, then it goes into k3s's
  containerd), `k3s.sh [--no-build]`, the chart's `replicaCount`, `image.repository`, `image.tag`.

- [ ] **Step 1: The options, and their refusals first**

The header's usage lines:

```bash
#   test-infra/manual/up.sh                     build the image from the working tree
#   test-infra/manual/up.sh --no-build          use the data-avalanche:k3s image already built
#   test-infra/manual/up.sh --image REPO:TAG    use that image (pulled if Docker hasn't it), no build
#   test-infra/manual/up.sh --replicas N        N data-avalanche pods instead of 3
```

After `ns=da-manual`:

```bash
usage() { echo "usage: $0 [--no-build | --image REPO:TAG] [--replicas N]" >&2; exit 2; }
fail() { echo "up.sh: $*" >&2; usage; }
build=yes image="" replicas=3
while [ $# -gt 0 ]; do
  case "$1" in
    --no-build) build=no ;;
    --image) [ $# -ge 2 ] || fail "--image needs an image"; image="$2"; shift ;;
    --image=*) image="${1#*=}" ;;
    --replicas) [ $# -ge 2 ] || fail "--replicas needs a count"; replicas="$2"; shift ;;
    --replicas=*) replicas="${1#*=}" ;;
    -h | --help) usage ;;
    *) fail "unknown option $1" ;;
  esac
  shift
done
[[ "$replicas" =~ ^[1-9][0-9]*$ ]] || fail "--replicas takes a count of 1 or more, not '$replicas'"
# The chart names an image by repository and tag (no digest); a reference without a tag is :latest.
case "$image" in
  "") da_image=data-avalanche:k3s ;;
  *@*) fail "--image takes REPO:TAG, not a digest ('$image')" ;;
  *) da_image="$image"
     [[ "${image##*/}" == *:* ]] || da_image="$image:latest" ;;
esac
da_repo="${da_image%:*}" da_tag="${da_image##*:}"
```

Run each, from the repository's root (bash, or zsh with `${=a}`):
`for a in "--replicas 0" "--replicas x" "--replicas=-1" "--replicas" "--image" "--image foo@sha256:abc" "--bogus"; do test-infra/manual/up.sh $a; echo "exit $?"; done`
Expected: each prints `up.sh: <its reason>` and the usage line, and `exit 2`; k3s isn't started.

- [ ] **Step 2: The image and the count it deploys**

The image step becomes:

```bash
step "k3s and the data-avalanche image ($da_image)"
. "$here/k3s-start.sh"
k3s_start
if [ -n "$image" ]; then
  echo "importing $da_image"
  import "$da_image"
elif [ "$build" = yes ]; then
  "$infra/k3s.sh"
else
  "$infra/k3s.sh" --no-build
fi
```

The Helm step's title becomes `"data-avalanche ($replicas pods of $da_image)"`, and its
`helm upgrade` gains, before the annotation, which now inspects `"$da_image"`:

```bash
  --set "replicaCount=$replicas" \
  --set-string "image.repository=$da_repo" --set-string "image.tag=$da_tag" \
  --set-string "podAnnotations.da-manual/image=$(docker image inspect -f '{{.Id}}' "$da_image")" \
```

- [ ] **Step 3: Run it with an image and two pods, then as before**

Run: `test-infra/manual/up.sh --image ghcr.io/alex-karpenko/data-avalanche:1.1.1 --replicas 2`
Expected: no `docker build` of data-avalanche; `exit 0`;
`kubectl -n da-manual get sts data-avalanche -o jsonpath='{.spec.replicas} {.spec.template.spec.containers[0].image}'`
prints `2 ghcr.io/alex-karpenko/data-avalanche:1.1.1`, and both pods are Ready.

Then: `test-infra/manual/up.sh --no-build`. Expected: `3 data-avalanche:k3s`, three pods Ready.
Then `test-infra/manual/down.sh`.

- [ ] **Step 4: The docs**

`README.md`: the opening paragraph says three pods "(or `--replicas`)" and the image built from
the working tree "(or `--image`)"; the commands gain

```sh
test-infra/manual/up.sh --image ghcr.io/alex-karpenko/data-avalanche:1.1.1
                                     # use that image instead, pulled if Docker hasn't it; no build
test-infra/manual/up.sh --replicas 5 # five data-avalanche pods instead of three (with any of the above)
```

and the paragraph after them says a later run with `--no-build` or `--image` takes a few minutes;
that `--image` takes `REPO:TAG` (no digest; no tag means `:latest`); and that a run again also
scales the pods to `--replicas` (3 when it's left out). `values.yaml`'s header says its three pods
and its image are up.sh's unless `--replicas` and `--image` set others.

- [ ] **Step 5: Commit**

```bash
git add test-infra/manual/up.sh test-infra/manual/README.md test-infra/manual/values.yaml
git commit -m "test(manual): up.sh --image runs an image already built; --replicas sets the pods' count (M18d)"
```

## After the last task

Pause for Oleksii. The whole-branch review and its fixes start when he asks; then the branch is
pushed and its PR opened against `main`.

## Deviations during execution

- **Approved** (Oleksii, 2026-12-13): Tasks 1–3 with no product change for the first page
  (D-M18d.3); then Task 4, which he added the same day.
- **Task 1** (`6360738`): as planned. RED: the thresholds E2E failed on the guard; GREEN: passed,
  its slot gone. The full PostgreSQL suite with the browser flows: 70 passed, no guard message;
  `--test load` builds. Review: approved, no Critical or Important.
- **Task 1b added** (Oleksii, 2026-12-13): Task 1's full run left the budget test's 49 slots
  (D-M18d.5).
- **Task 1b** (`dd6beab`): as D-M18d.5. RED: Task 1's run left 49 `e2e_console_app_budget_p*`
  slots; GREEN: the hermetic `the_other_pipelines_sources_are_found` passed, the budget test left 0
  slots and 0 publications, and `cluster::` passed 7/7 with 0 slots after. Review: approved, no
  Critical or Important.
- **Task 2** (`e8649bf`): as planned. `harness::tests` 4 passed;
  `cluster::a_killed_nodes_pipelines_are_taken_over` passed. The implementer didn't run the RED
  itself; it was accepted because the plan's replay measured it (4 × `error[E0425]: cannot find
  function read_again`). Review: approved, no Critical or Important.
- **Task 3** (`e79b7a7`): as planned. Its run drew the Overview in 429 ms (the document 92, the app
  ready 166, `/ui/session` 165–277, `/v1/pipelines` 279–414 ms), 2 passed; `npm run check` clean.
  That run was slow throughout, the document included: three more drew it in 211, 331 and 238 ms,
  with the session read at 1–2 ms in each, as D-M18d.3 measured. Review: approved, no Critical or
  Important.
- **Task 4** (`eae7eb9`): as planned. The seven refusals (`--replicas 0`, `x`, `=-1`, none; `--image` none, with
  a digest; `--bogus`) each printed `up.sh: <why>` and the usage line, `exit 2`, k3s not started.
  `up.sh --image ghcr.io/alex-karpenko/data-avalanche:1.1.1 --replicas 2` (2 min 4 s, no build, no
  pull): the StatefulSet read `2 ghcr.io/alex-karpenko/data-avalanche:1.1.1`, both pods Ready.
  `up.sh --no-build` after it (2 min 26 s): `3 data-avalanche:k3s`, three pods Ready;
  `data-avalanche:k3s` kept its Created time (2026-12-12T20:51:42Z) through both. `down.sh` after.
- **Whole-branch review** (Opus): ready to merge with fixes, 0 Critical / 1 Important / 7 Minor.
  Oleksii chose 1–7, fixed: an empty `--image` (`--image ""`, `--image=`) is refused, where it had
  silently built the working tree; the header names the `--image` image and `--replicas`; an
  `--image` value starting with `-` is refused (`--image --no-build`); an empty tag (`--image
  foo:`) is refused; `--help` prints the usage to stdout and exits 0, against the plan's Global
  Constraints, which said usage errors and help both exit 2; the READMEs (the wrapping, `--replicas`
  in the "What runs" table and in test-infra's section); these notes. Skipped: 8, `E2e::on`
  dropping the other pipelines' sources at start (beyond D-M18d.5). The refusal run (no k3s, no
  Docker): `--image ""`, `--image=`, `--image --no-build`, `--image foo:`, `--image
  localhost:5000/da:`, `--replicas 0`, `x`, `=-1`, none, `--image` none, a digest and `--bogus` each
  printed `up.sh: <why>` and the usage line to stderr, `exit 2`; `--help` and `-h` printed the usage
  to stdout, `exit 0`; no k3s container before or after.
- **The PR's CI** (`ce5f8e0`): green; the E2E suite 74/74 on PostgreSQL with the browser flows and on
  each MySQL/MariaDB server, no guard message. The budget test drew the page in 560 ms (the
  document 19, the app ready 344, `/ui/session` 344–345, `/v1/pipelines` 351–514 ms): on CI's
  runner the app's own load, not the list, was the larger part. D-M18d.3's 67–84 % is the test
  machine's; `doc/v1.2/README.md` item 4 says so.
