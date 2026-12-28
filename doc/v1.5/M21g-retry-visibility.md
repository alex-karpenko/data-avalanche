---
updated: 2026-12-28
domain: Architecture
tags: [v1.5, implementation-plan, m21g, pipeline-status, retries, kafka-sink, acls, admin-console, operability]
resolves: [DA-OPS-17, DA-SINK-25]
---

# M21g — The Retry's Cause Made Visible — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a seventh milestone of 1.5.0, before the release record (`doc/v1.5/README.md` item 7;
Oleksii, 2026-12-27: "is it reasonable to fix these new gaps DA-SINK-25 and DA-OPS-17 before
releasing 1.5.0?", then "start with M21g plan"). Two gaps M21f's ACL measurement found (§115.1):
- **DA-OPS-17:** a start whose source or sink call fails transiently retries it for ever, and the
  pipeline shows `starting` with nothing to say why. Only a log line names the cause.
- **DA-SINK-25:** the Kafka sink, denied `Write` on a topic, reports `delivering a message: …
  Purged in queue`, which doesn't name the authorization.

M21g makes the retry say why, everywhere an operator looks: `status.json` and every node's API,
the `pipeline.degraded` event, and the console. A retried call keeps being retried (D-M21g.2):
nothing halts that didn't before, and the pipeline goes on by itself once the cause is fixed.

**Architecture:**
- **The worker's retries show their last error as `degraded`** (`pipeline/src/worker.rs`,
  D-M21g.1, D-M21g.4):
  - A guard, `Retrying`, owned by each retry loop (`retry`, `write_retry`, `sink_retry`): each
    transient failure sets `WorkerStatus.degraded` to the error's text, and the guard's drop clears
    it, only if the text is still its own. So every way out clears it: success, a permanent error,
    a lease that lapsed (`may_write`), a cancelled future.
  - The loops take the worker's status sender (`&watch::Sender<WorkerStatus>`, `Core.status`).
    All 18 call sites pass `&core.status`; `highest_marker` gains the parameter.
  - Nothing else changes in the cluster crate: each controller poll copies the worker's status
    and writes `status.json` when it changed (`controller.rs`, `observe`, `report`), so a starting
    pipeline's `degraded` reaches every node's `GET /v1/pipelines/{id}`, and the
    `pipeline.degraded` / `pipeline.recovered` events fire.
- **The Kafka sink asks a purged transaction why** (`sink-kafka/src/sink.rs`, D-M21g.3): a
  delivery that fails with `PurgeQueue` is answered by `commit_transaction`, which returns the
  transaction's own error (`TopicAuthorizationFailed`, measured) and never commits. The reason
  puts that error first. The class stays the delivery error's (`PurgeQueue`, transient).
- **The console says it** (`ui/`): the pipeline's page gets a notice under its header (`Retrying:
  …`, or `Reconnecting to the source: …` from `/live`'s `worker.reconnecting`, which no page read
  until now); the Overview's attention line reads `<id> is retrying` instead of `can't commit`.
- **No new field anywhere persisted or answered.** `StatusDoc` is `deny_unknown_fields`, and a 1.4
  node reads a 1.5 node's `status.json` during a rolling upgrade: `degraded` was already there.
  No route, config key, V-rule, `HaltReason`, metric or event kind is added. Two event texts and
  two doc comments change; `openapi.json` doesn't.

**Tech Stack:** Rust 1.100.1, no new dependency. Svelte 5, TypeScript and vitest in `ui/`; Astro
Starlight in `docs/`. The Kafka tests run against a broker with an authorizer
(`test-infra/kafka-tls.sh`'s `StandardAuthorizer`, CI's); every other test is hermetic.

**Spec:**
- `doc/specs/Data-Flow.md` §Error Paths & Recovery: "Transient: retry with backoff (1 s → 60 s,
  jittered), without limit; status DEGRADED while retrying" (Sink Commit Failure). It says nothing
  of what the status shows while Phase 0 retries: **patched** by S-M21g.1 (below), approved by
  Oleksii 2026-12-28 with the plan.
- `doc/research/Pipeline_Lifecycle_State_Machine.md` (M9a: `status.json` carries `degraded`);
  `doc/v1.4/M20c-kafka-sink.md` (D-M20c.5, the sink's error classes).
- The gap tracker: DA-OPS-17 and DA-SINK-25 (§115.1).
- Evidence: the probe and the verification below (V1–V7).

## Global Constraints

- **`degraded` is the error's own text** (`Display`), unprefixed:
  `transient sink failure: <reason>` for a sink call, `transient source error: <message>` for a
  source call. The commit path's texts (`writer.rs`, `schema_change.rs`) don't change.
- **A retry clears only its own text:** on its end, `degraded` becomes `None` only when it still
  holds the text this retry showed last.
- **No persisted or API schema change.** `WorkerStatus`, `StatusDoc` and the API keep their
  fields. A 1.4 node must read every document a 1.5 node writes.
- **The Kafka sink's reason with a cause** (exact, before the client's last error that
  `Errors::reason` may append):
  `table <table>: the transaction failed with <code:?>: <text>; delivering a message: <error>`,
  e.g. `table public.items: the transaction failed with TopicAuthorizationFailed: Failed to add
  partition(s) to transaction on broker TxnCoordinator/1: Broker: Topic authorization failed
  (after 3 ms); delivering a message: Message production error: PurgeQueue (Local: Purged in
  queue)`. Without a cause, the reason is today's.
- **The Kafka sink's classes don't change:** a purged delivery is `Transient`, as today; a fatal
  error (a fence) still wins over it.
- **Texts** (exact):
  - `pipeline.degraded`: `{name}: a call fails and is retried: {degraded}`;
    `pipeline.recovered`: `{name}: the retried call succeeds again`.
  - The pipeline page's notice: `Retrying: {degraded}`, or `Reconnecting to the source:
    {reconnecting}` (the reconnect first), `role="status"`, orange.
  - The Overview's line: `{id} is retrying`, its why the `degraded` text.
  - `WorkerStatus.degraded` and `StatusDoc.degraded`'s doc comment: `A call that fails and is
    retried, by its last error: a commit, a state write, or a start's source or sink call
    (DA-OPS-17).`

## Review Focus

1. **Two writers of `degraded`.** The session's writer shows a failing commit, and a retry inside
   the session (`roll_forward`, `commit_empty`, a job's start) may run meanwhile: the one that
   ends must not clear the other's. Pinned: `a_retry_clears_only_its_own_degraded`.
2. **A retry that ends any other way than success:** a permanent error after transient ones, a
   lease lapsed (`may_write` refuses), the worker drained mid-retry. No stale `degraded` may stay.
   The guard's `Drop` covers every exit; pinned by the guard test's scope ends, and by the
   controller test (`running` with nothing degraded).
3. **Asking the transaction why must never commit it.** A commit of a purged transaction would
   advance the table's marker over messages that were never written. librdkafka refuses it
   (D-M21g.3, its source cited); pinned: `the_table_topic_needs_write` asserts the table's marker
   is still `None` after the failed append.
4. **A fenced producer.** A fence fails its queued messages as `PurgeQueue` too, and the sink tells
   it apart by the producer's fatal error, read after the new `commit_transaction`. Pinned: the
   sink's existing fence tests
   (`a_newer_producer_fences_the_older_and_a_newer_marker_fences_a_restart`,
   `a_fence_first_seen_in_ensure_table_starts_the_writer_again`) in the Kafka IT run.
5. **A 1.4 node in the cluster.** It reads `status.json` and shows `degraded` as it always has; the
   new texts are only texts. Pinned by the absence of any schema change (Global Constraints), and
   the `StatusDoc` round-trip tests standing.

## Decisions and rulings

- **D-M21g.1 — The cause rides on `degraded` (Claude).** The field exists end to end:
  `WorkerStatus`, `status.json`, `/v1/pipelines/{id}` and `/live`, the `pipeline.degraded` event,
  the Overview. A new field (`retrying`) would break a 1.4 node reading `status.json` mid-upgrade
  (`deny_unknown_fields`). Its meaning widens from "sink commits or state writes" to "a call that
  fails and is retried", and its texts say so. Cost if wrong: an operator alerting on
  `pipeline.degraded` now also hears of a start that retries, which is the point.
- **D-M21g.2 — A denied `Write` is retried, its cause named (Oleksii, 2026-12-27, as
  recommended).** The alternative was the halt the classifier was built for (D-M20c.5:
  `TopicAuthorizationFailed` is permanent, as the object store's denied write is). The probe
  showed a denied markers topic fails every table's transaction, a new table's at the start: as
  halts, every table would need a copy for one ACL. Retried, the pipeline waits and goes on by
  itself once the ACL is granted, as Delta does for a storage `403`. The classifier is unchanged:
  the purge's class (`Transient`) decides, and an authorization that reaches the sink as its own
  code still halts.
- **D-M21g.3 — Asking the transaction (Claude).** After a delivery fails with `PurgeQueue`, the
  sink calls `commit_transaction` (bounded by `CALL_TIMEOUT`, 30 s) and keeps the transaction's
  error when its code isn't `Inconsistent`.
  - It never commits: librdkafka counts a failed delivery before the application sees its report
    (`rd_kafka_dr_msgq0`, `rdkafka_broker.c:3138`, 2.16.0) and refuses to commit a transaction
    with one (`rd_kafka_txn_op_commit_transaction`, `rdkafka_txnmgr.c:2376`); in an abortable
    state it refuses before that, with the state's error, which is the answer the sink wants.
  - Only a `PurgeQueue` delivery asks: any other delivery error names its cause already.
  - The other source of the cause, librdkafka's error-level `ADDPARTS` log line (which also names
    the topic), is text: the structured code is the commit's.
- **D-M21g.4 — A retry clears only its own text (Claude).** A drop guard rather than an explicit
  clear on success: a retry loop leaves by `?`, by a permanent error and by cancellation too.
- **D-M21g.5 — Every retry loop shows its error, not only the start's (Claude).** The three loops
  run at the start and at a few places in a session (a chunk's roll-forward, an empty commit, a
  reset after a lost position); showing it there costs nothing and the guard keeps the writer's
  text. A stream's reconnect keeps its own phase, `reconnecting` (`/live`), which the console now
  shows; `status.json` doesn't carry it (Carried).
- **D-M21g.6 — The spec patch (Claude, for approval).** One paragraph at the head of Data-Flow's
  Error Paths & Recovery: what the status shows while anything retries (S-M21g.1).

## Spec patches (approved 2026-12-28; applied in the spec commit after the plan's)

`doc/specs/Data-Flow.md`. The old text occurs once (V7).

- **S-M21g.1 — Error Paths & Recovery, its head.** The text
  > ## Error Paths & Recovery
  >
  > ### Source Disconnect

  becomes
  > ## Error Paths & Recovery
  >
  > A failure worth another try is retried, and the pipeline's status says so while it is: a
  > Phase 0 source or sink call, a commit or a state write that fails transiently carries its last
  > error as the status's `degraded` (`status.json`, the API, the `pipeline.degraded` event) until
  > the call goes through, which clears it. A retry clears only the error it showed. A stream that
  > reconnects (below) shows its error in the worker's phase instead.
  >
  > ### Source Disconnect

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-pipeline/src/worker.rs` | 1 | `Retrying`; `retry`, `write_retry`, `sink_retry` and `highest_marker` take the status; the call sites; three tests |
| `crates/data-avalanche-pipeline/src/session/snapshot.rs` | 1 | `roll_forward`'s call site |
| `crates/data-avalanche-pipeline/src/status.rs`, `crates/data-avalanche-state/src/lifecycle.rs` | 1 | `degraded`'s doc comment |
| `crates/data-avalanche-cluster/src/{controller.rs,events.rs}` | 1 | a test; the two event texts |
| `crates/data-avalanche-sink-kafka/src/sink.rs` | 2 | `Failure::Purged`, `transaction_error`, the reason |
| `crates/data-avalanche-sink-kafka/src/tests/acls.rs` | 2 | `the_table_topic_needs_write`'s asserts; `the_markers_topic_needs_write` |
| `ui/src/model/types.ts`, `ui/src/pipelines/{detail.ts,detail.test.ts,Pipeline.svelte,Pipeline.test.ts}`, `ui/src/overview/{attention.ts,attention.test.ts}` | 3 | `worker.reconnecting`; `retrying`; the notice; the Overview's line |
| `docs/src/content/docs/{configuration/kafka.md,deployment/events.md,deployment/console.md,runbooks/halted-table.md}` | 4 | Permissions; the events row; the console's lines; "A pipeline that retries" |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md`, `doc/v1.5/README.md` | 4 | §116; the M21g row and item |
| `doc/v1.5/README.md` | plan | the M21f row merged; the M21g row; item 7 → M21g, item 8 the release |
| `doc/specs/Data-Flow.md` | spec | S-M21g.1, after approval |

## Verification (where the code came from)

Replayed on 2026-12-27 and 28 in a scratch worktree detached at `origin/main` (`56c4d53`). Nothing
was pushed. All four tasks together changed 19 files.

- **V1, the probe (DA-SINK-25):** a throwaway `apache/kafka:4.4.0` from a copy of
  `kafka-tls.sh` on other ports (the shared broker predates its authorizer), the ACL tests pointed
  at it, the sink instrumented to print librdkafka's logs, its error callback, each delivery's
  error, `fatal_error()` and what `commit_transaction` answers after a purge.
  - `Write` denied on the table's topic: the delivery `PurgeQueue`; no fatal error; no error
    callback; the logs `ADDPARTS … Failed to add partition "<prefix>.public.items" [0] to
    transaction: Broker: Topic authorization failed` and `TXNERR … (TOPIC_AUTHORIZATION_FAILED)`;
    `commit_transaction` → `TopicAuthorizationFailed`, `txn_requires_abort` true, not retriable,
    not fatal, `Failed to add partition(s) to transaction on broker TxnCoordinator/1: Broker:
    Topic authorization failed (after 3 ms)`.
  - `Write` denied on the markers topic: the same, at the start's `ensure_table` (its marker-only
    transaction), so today a start retries it for ever.
- **V2, the sink:** the spike's change, then the ACL tests against that broker: 8/8 passed. Both
  `Write` denials name `TopicAuthorizationFailed` and stay `Transient`; the table's marker is
  `None` after the failed append. The other six read as before. The whole Kafka sink IT run
  (`DATA_AVALANCHE_IT=1`, the shared broker, the ACL tests on the throwaway one): 78 of 79 passed,
  the fence tests among them. The one failure, `each_security_protocol_commits`, reads the
  broker's TLS files from `test-infra/.tls/kafka`, which are git-ignored and exist only in the
  checkout that started the broker, not in the spike's worktree; the task runs it where they are.
- **V3, the worker:** `a_start_retrying_the_sink_shows_why_until_it_goes_on`,
  `a_start_retrying_the_source_shows_why_until_it_goes_on` and
  `a_retry_clears_only_its_own_degraded` passed; with the guard's `failed` calls removed the first
  two failed on their 5 s bound.
- **V4, the controller:** `a_start_that_retries_writes_why_into_its_status` passed (`status.json`
  `starting` with `transient sink failure: Topic authorization failed (test)`, then `running` with
  none). With 20 faults it failed: they all ran out before the first poll; 3,000 outlast one. With
  the guard's `failed` calls removed it failed. The 13 event tests passed with the new texts.
- **V5, the console:** `npm run check` clean (437 files); `npm test` 54 files, 431 tests passed;
  `npm run build` passed. The Overview's test was updated to the new line.
- **V6, the docs:** `npm run build` in `docs/`, every internal link valid.
- **V7, the gates and the spec patch:** `cargo fmt --all --check` and the three clippy runs (the
  workspace, `e2e-hooks`, `--no-default-features`) clean. `cargo test --workspace`: 2,509 passed,
  0 failed (first written 2,510; the implementers' run of Task 1 recorded 2,509). After the
  whole-branch review's fix wave: 2,514 passed, 0 failed (its five new tests). The script applied
  S-M21g.1 to a copy of `Data-Flow.md`, its old text found once.

## Tasks

### Task 1: The worker's retries show their last error

**Files:**
- Modify: `crates/data-avalanche-pipeline/src/worker.rs` (`retry`, `write_retry`, `sink_retry`,
  `highest_marker`, the call sites; tests)
- Modify: `crates/data-avalanche-pipeline/src/session/snapshot.rs` (`roll_forward`)
- Modify: `crates/data-avalanche-pipeline/src/status.rs`, `crates/data-avalanche-state/src/lifecycle.rs` (doc comments)
- Modify: `crates/data-avalanche-cluster/src/events.rs` (texts), `crates/data-avalanche-cluster/src/controller.rs` (a test)

**Interfaces:**
- Produces: `sink_retry(tuning: &Tuning, status: &watch::Sender<WorkerStatus>, may_write: G, call: F)`
  (`pub(crate)`, the `status` second); `retry` and `write_retry` the same, private.
  `highest_marker(sink, tuning, status, tracked, checkpoint)`.

- [ ] **Step 1: Write the failing tests** in `worker.rs`'s tests, after
  `a_failing_sink_shows_degraded_until_it_recovers`:
  - `a_start_retrying_the_sink_shows_why_until_it_goes_on`: `World::new(&["a"])` (not started:
    the start ensures the table); `w.sink.fail(SinkOp::EnsureTable, None, 5, || SinkError::Transient
    { reason: "Topic authorization failed (test)".into() })`; in `run_with(&mode("mode: never"), …)`,
    wait (bounded by `tokio::time::timeout(Duration::from_secs(5), …)`, `expect("the start shows
    why it retries")`) for `degraded.is_some()`, then
    ```rust
    assert_eq!(shown.phase, Phase::Starting);
    assert_eq!(shown.degraded.as_deref(), Some("transient sink failure: Topic authorization failed (test)"));
    streamed(&h.status, &w).await;
    assert_eq!(h.status.borrow().degraded, None);
    ```
  - `a_start_retrying_the_source_shows_why_until_it_goes_on`: five
    `w.source.fail(Method::Preflight, SourceError::Transient("connection refused (test)".into()))`;
    the same waits, `Some("transient source error: connection refused (test)")`.
  - `a_retry_clears_only_its_own_degraded` (`#[test]`): a `watch::channel(WorkerStatus::default())`;
    a `Retrying` that `failed(&"transient sink failure: a")` shows it and, dropped, clears it; a
    second that fails, then the status set to `Some("table b: the writer's")` before its drop,
    leaves `"table b: the writer's"`.
- [ ] **Step 2: Run them:** `cargo test -p data-avalanche-pipeline --lib -- a_start_retrying a_retry_clears`.
  Expected: no `Retrying` to compile against. (In the spike, the start tests failed on their 5 s
  bound with the reporting removed.)
- [ ] **Step 3: Implement.** In `worker.rs`, before `retry`:
  ```rust
  /// A retried call's last transient error, the worker's `degraded` from its first failure until
  /// the call ends, however it ends (DA-OPS-17): a start that retries a source or sink call says
  /// why it doesn't go on. Only its own text is cleared: the writer's, or another call's shown
  /// since, stays.
  struct Retrying<'a> {
      status: &'a watch::Sender<WorkerStatus>,
      shown: Option<String>,
  }

  impl<'a> Retrying<'a> {
      fn new(status: &'a watch::Sender<WorkerStatus>) -> Self {
          Self { status, shown: None }
      }

      fn failed(&mut self, error: &dyn std::fmt::Display) {
          let text = error.to_string();
          self.status.send_modify(|st| st.degraded = Some(text.clone()));
          self.shown = Some(text);
      }
  }

  impl Drop for Retrying<'_> {
      fn drop(&mut self) {
          if let Some(text) = self.shown.take() {
              self.status.send_if_modified(|st| {
                  let own = st.degraded.as_deref() == Some(text.as_str());
                  if own {
                      st.degraded = None;
                  }
                  own
              });
          }
      }
  }
  ```
  `write_retry` and `sink_retry` make `let mut shown = Retrying::new(status);` before their loop
  and call `shown.failed(&e)` in the transient arm, before the sleep. `retry` passes `status` on.
  Every call site passes `&core.status` (in `highest_marker`, its new parameter; its caller passes
  `&core.status`). The doc comment of `WorkerStatus.degraded` (`status.rs`) and
  `StatusDoc.degraded` (`lifecycle.rs`) becomes the Global Constraints' text.
- [ ] **Step 4: The controller's test** (`controller.rs`, before `fn changed()`):
  `a_start_that_retries_writes_why_into_its_status` (`start_paused`): `TestFactory::new(&["a"])`,
  `f.sink.fail(SinkOp::EnsureTable, None, 3_000, …"Topic authorization failed (test)"…)` before
  `node(…)`; `status_doc_until(&docs, …, |d| d.actual == ActualState::Starting && d.degraded.is_some())`
  and its `degraded` is `Some("transient sink failure: Topic authorization failed (test)")`; then
  `until(&mut n.status, "running", is(Actual::Running))` and the `running` document's `degraded` is
  `None`. (3,000 faults at the test's 1–5 ms backoff outlast a poll; 20 don't.)
- [ ] **Step 5: The event texts** (`events.rs`, `StateWatch::changes`): the Global Constraints'.
- [ ] **Step 6: Run** `cargo test -p data-avalanche-pipeline --lib` and
  `cargo test -p data-avalanche-cluster --lib`. Expected: all pass.
- [ ] **Step 7: Commit** `feat(pipeline): a retried call shows its last error as degraded (DA-OPS-17)`.

### Task 2: The Kafka sink names a purged transaction's cause

**Files:**
- Modify: `crates/data-avalanche-sink-kafka/src/sink.rs` (`Failure`, `transact`, `transact_on`, `transaction_error`)
- Test: `crates/data-avalanche-sink-kafka/src/tests/acls.rs`

**Interfaces:**
- Consumes: nothing from Task 1.
- Produces: the reason in the Global Constraints, in a `SinkError::Transient`.

- [ ] **Step 1: The failing tests** (`acls.rs`; `DATA_AVALANCHE_IT`, a broker with an authorizer):
  - `the_table_topic_needs_write`: its doc comment says the reason names the transaction's own
    error; `"Purged in queue"`'s assert becomes
    ```rust
    assert!(e.to_string().contains("the transaction failed with TopicAuthorizationFailed"), "{e}");
    assert!(e.to_string().contains("Topic authorization failed"), "{e}");
    // Asking the transaction why didn't commit it: the table's marker stays where it was.
    assert!(s.table_state(&items()).await.unwrap().marker.is_none());
    ```
  - `the_markers_topic_needs_write` (new, after it): `Denied::new("Write", &["--topic",
    &c.markers_topic()])`; `start(c)` fails `SinkError::Transient` whose text contains
    `the transaction failed with TopicAuthorizationFailed`.
- [ ] **Step 2: Run them:** `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-sink-kafka --lib acls`.
  Expected: the two fail on the missing text. They need a broker with an authorizer: the shared
  `kafka` started from a checkout with M21d's `kafka-tls.sh` (the tests say so otherwise), or, as
  the spike did, a throwaway one (V1) with the tests' three constants pointed at it in the run's
  copy only, never committed.
- [ ] **Step 3: Implement** in `sink.rs`:
  - `Failure` gains, with its doc comment, `Purged(KafkaError, Option<String>)`: "A message the
    open transaction purged (`PurgeQueue`), and the transaction's own error when it names one
    ([`transaction_error`]): the purge alone doesn't say why (DA-SINK-25)."
  - After the enum:
    ```rust
    /// What failed the open transaction once one of its messages was purged: `commit_transaction`
    /// answers with the transaction's own error, `TopicAuthorizationFailed` for a topic whose `Write`
    /// is denied (measured, M21g). It never commits: librdkafka counts a failed delivery before it
    /// reports it (`rd_kafka_dr_msgq0`) and refuses to commit a transaction with one
    /// (`rd_kafka_txn_op_commit_transaction`), or one in an abortable state. `None` when the answer
    /// names nothing but the failed delivery (`Inconsistent`), or isn't a transaction's error.
    async fn transaction_error(producer: &FutureProducer<Errors>) -> Option<String> {
        let p = producer.clone();
        match blocking(move || p.commit_transaction(CALL_TIMEOUT)).await {
            Ok(Err(KafkaError::Transaction(t))) if t.code() != RDKafkaErrorCode::Inconsistent => {
                Some(format!("{:?}: {}", t.code(), t.string()))
            }
            _ => None,
        }
    }
    ```
  - `transact_on`'s delivery loop: an `Ok(Err((e, _)))` whose `e.rdkafka_error_code()` is
    `Some(RDKafkaErrorCode::PurgeQueue)` returns `Failure::Purged(e, transaction_error(producer).await)`,
    before the existing arm.
  - `transact`: the match yields `(begun, what, e, cause)` (`Failure::Purged(e, cause)` as
    `"delivering a message"`); with a cause the reason is
    `self.errors.reason(&format!("table {table}: the transaction failed with {cause}; {what}"), &e)`,
    without one today's. The fatal check and the class (`classify(&e)`) are unchanged.
- [ ] **Step 4: Run** the ACL tests (Step 2), then the whole Kafka sink's IT run:
  `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-sink-kafka`. Expected: all pass, the fence
  tests included.
- [ ] **Step 5: Commit** `fix(sink-kafka): a purged transaction's reason names its own error (DA-SINK-25)`.

### Task 3: The console says why a pipeline retries

**Files:**
- Modify: `ui/src/model/types.ts` (`Figures.worker`)
- Modify: `ui/src/pipelines/detail.ts`, `ui/src/pipelines/Pipeline.svelte`; `ui/src/overview/attention.ts`
- Test: `ui/src/pipelines/detail.test.ts`, `ui/src/pipelines/Pipeline.test.ts`, `ui/src/overview/attention.test.ts`

**Interfaces:**
- Consumes: `/live`'s `worker.degraded` and `worker.reconnecting` (both answered already), and
  `PipelineDetail.degraded`.
- Produces: `retrying(fig: Figures | null, d: PipelineDetail | null): string | null` in `detail.ts`.

- [ ] **Step 1: The failing tests:**
  - `detail.test.ts`, `it('says why it retries: a reconnect first, then a failing call, from its
    figures before its status')`: `liveFigures()` alone → `null`; its `worker` set to
    `{ lag_seconds: null, degraded: 'transient sink failure: Topic authorization failed' }` →
    `'Retrying: transient sink failure: Topic authorization failed'`; with `reconnecting:
    'transient source error: connection refused'` → `'Reconnecting to the source: transient
    source error: connection refused'`; a worker with `degraded: null` and a detail with
    `degraded: 'transient source error: x'` → `null` (the worker's figures win); `retrying(null,
    detail({ degraded: 'transient source error: x' }))` → `'Retrying: transient source error: x'`;
    `retrying(null, null)` → `null`.
  - `Pipeline.test.ts`, `it('says why it retries, under its header, and nothing once it no longer
    does')`: no `.retrying` at first; figures `{ ...liveFigures(), actual: 'starting', worker:
    { lag_seconds: null, degraded: 'transient sink failure: Topic authorization failed' } }` →
    `.retrying`'s text `Retrying: transient sink failure: Topic authorization failed`, its `role`
    `status`; `liveFigures()` again → none.
  - `attention.test.ts`: the orders-pg line becomes `'orange orders-pg is retrying: a commit
    failed: 503 from the store'`.
- [ ] **Step 2: Run** `npx vitest run src/pipelines src/overview` in `ui/`. Expected: the three fail.
- [ ] **Step 3: Implement:**
  - `types.ts`: `Figures.worker` gains `reconnecting?: string | null` ("The stream's last error
    while it reconnects to the source"), and `degraded`'s doc comment the Global Constraints' text.
  - `detail.ts`: `retrying` (doc comment: why the pipeline retries, DA-OPS-17): the reconnect first;
    else `fig.worker.degraded` when the figures have a worker, else `d?.degraded`; the texts the
    Global Constraints'.
  - `Pipeline.svelte`: `const why = $derived(retrying(page.figures, page.detail));` and, after the
    error and code, `{#if why !== null}<p class="notice retrying" role="status">{why}</p>{/if}`;
    `.notice.retrying` shares `.notice.failing`'s orange.
  - `attention.ts`: the line's `what` is `` `${fig.id} is retrying` ``; the comment listing the
    attention's sources says `a call failing and retried`.
- [ ] **Step 4: Run** `npm run check`, `npm test`, `npm run build` in `ui/`. Expected: clean, all
  pass.
- [ ] **Step 5: Commit** `feat(ui): a pipeline's page says why it retries`.

### Task 4: The docs and the records

**Files:**
- Modify: `docs/src/content/docs/configuration/kafka.md` (Permissions), `deployment/events.md`,
  `deployment/console.md`, `runbooks/halted-table.md`
- Modify: `doc/analysis/CDC_Design_Gap_Analysis_v1.md`, `doc/v1.5/README.md`

- [ ] **Step 1: The Kafka page's Permissions:** the table topic's `Write` bullet: its appends fail
  with `the transaction failed with TopicAuthorizationFailed: … Topic authorization failed`, and
  commit nothing; a new bullet, `Write` on the markers topic: every transaction writes a marker
  record, so every one fails the same way, a new table's at the start, any table's append. The
  paragraph after: all but the first are retried until the ACL is granted, and the pipeline then
  goes on by itself; meanwhile its status carries the last error as `degraded` (the
  `pipeline.degraded` event, and the console's pipeline page): a start keeps the pipeline
  `starting`, a failing append keeps it `running` with nothing committed, linking "A pipeline that
  retries". The `Read`/group sentence stays.
- [ ] **Step 2: The other pages:**
  - `events.md`: the `pipeline.degraded` row: a call starts failing and is retried (a commit, a
    state write, or a source or sink call of the start), the text its last error; the call
    succeeds again.
  - `console.md`: the Orange row's last item: a pipeline that retries a failing call (its last
    error); the pipeline page's paragraph: under its header it says why it retries, the two
    notices.
  - `halted-table.md`: the description adds "and one that retries"; a section at its end, `## A
    pipeline that retries`: the symptom (`pipeline.degraded`, a pipeline that stays `starting`,
    or one `running` whose sink receives nothing new); what is retried (a start's source or sink
    call, a commit, a state write), without limit, with a backoff of 1 s growing to 60 s
    (`Backoff::default`); where its last error shows (`degraded` in `GET /v1/pipelines/<id>`, the
    page's `Retrying: …`; `pipeline.recovered` once it goes through; a stream's reconnect as
    `worker.reconnecting` in `/live`); nothing committed and nothing lost, fix what the error
    names and it goes on; meanwhile the source keeps its log (a PostgreSQL slot's WAL, bounded by
    `max_wal_lag_bytes`; a MySQL binlog or a Kafka topic only its retention).
- [ ] **Step 3: Build** `npm run build` in `docs/`. Expected: every internal link valid.
- [ ] **Step 4: The records:**
  - The gap tracker: DA-OPS-17 ✅ and DA-SINK-25 ✅ (§116), each with its one-line rationale
    (D-M21g.1, D-M21g.3; the probe V1); a §116 "1.5.0 M21g: the retry's cause made visible"; the
    dashboard's 🟥 line (1.5.0 rows, not counted); `updated:`.
  - `doc/v1.5/README.md`: the M21g row "Executed …", and item 7's text.
- [ ] **Step 5: Commit** `docs(site): a pipeline that retries; the Kafka sink's denied writes`,
  then `gap: v1 §116 — DA-OPS-17 and DA-SINK-25 fixed`. No `[skip ci]` on either: one of them is
  the head of a PR with code.

## Deviations found during execution

- **Task 4, Step 4 (a ruling):** `doc/v1.5/README.md`'s item 7 text landed with the plan commit
  (`611af9c`); the task changed only the M21g row's status ("Executed …").
- **The whole-branch review, fix wave 1** (0 Critical, 1 Important, 5 Minor; all fixed in M21g):
  - **I-1, `degraded`'s two other writers** (ruled: fixed here rather than narrowing S-M21g.1,
    the spec being the authority). The session's writer and a schema change's apply set and
    cleared `degraded` without the guard: the writer's text outlived a session that ended by an
    error (the writer aborted, the next session's writer knew nothing of it, so the text stayed
    beside a reconnect, an error or a lost lease), the writer's recovery cleared a retry's text,
    and an apply that halted after transient failures kept its text. `Retrying` moved to
    `pipeline/src/status.rs` (generic over a borrowed or owned status sender, with `recovered`):
    the session owns one for its writer (a clone of the sender, so its drop clears the writer's
    text however the session ends), and `schema_change.rs`'s apply uses one. The texts are
    unchanged.
  - **The console's state filter** (ruled): `retrying` shows its notice only while the pipeline
    is `starting` or `running` (its figures' `actual`, else the detail's `actual_state`).
  - **M-3(ii)** (ruled): a purged transaction whose `commit_transaction` answers `Ok` (librdkafka
    rules it out) is logged as an error and fails the append `Permanent` (`a purged transaction
    committed: …`); `transaction_error` returns a `Result`. Its doc notes the up to
    `CALL_TIMEOUT` wait while messages are still in flight (M-3(i)).
  - **M-1, M-2:** tests for the retry loops ended by a permanent error, a lapsed lease and a
    dropped future; `the_markers_topic_needs_write` asserts its sibling's texts and that nothing
    was committed.
  - **M-4, M-5:** the tracker's §115.1 count line, DA-SINK-25's and DA-OPS-17's rows in the domain
    tables, §116's fix-wave entry; V7's count.
- **The whole-branch review, fix wave 2** (2 findings, both fixed):
  - **O-1, `pipeline.recovered`'s text** (ruled; the Global Constraints line above is the plan's
    original): the event also fires when a retry's guard drops on an error or a permanent end,
    just before `pipeline.error` or `pipeline.retrying`, so `the retried call succeeds again`
    could be false. The text is `{name}: no call is retried any more`, true in both cases;
    `events.md` says so.
  - **N-1, the purged transaction that committed:** its reason lacked the `table <table>: `
    prefix and the client's last error, and its log the pipeline. `transaction_error` now returns
    `Failure::PurgedCommitted`, and `transact` builds the reason (`self.errors.reason`) and logs it
    with the pipeline. Still `Permanent` and logged as an error.
- **Review Focus 1 and 2's pins** are now, beside the ones named there:
  `session::tests::the_writers_degraded_is_its_own_and_ends_with_the_session` (the writer's
  recovery leaves a retry's text; the session's end clears the writer's),
  `worker::tests::a_writers_degraded_ends_with_its_session` (a lease lapsed mid-commit-retry),
  `worker::tests::a_retry_that_ends_without_success_leaves_nothing_degraded` (a permanent error,
  a lapsed lease, a dropped future) and
  `session::tests::an_apply_halted_after_retries_leaves_nothing_degraded`.

## After the last task

Pause (CLAUDE.md step 4). The whole-branch review and its fix waves run when Oleksii asks; then
the branch is pushed and its PR opened, `1.5.0 M21g: the retry's cause made visible`.

## Carried

- **A stream's reconnect in `status.json`:** `reconnecting` is the worker's phase, shown by `/live`
  and now the console, but `status.json` (what any node answers) says `running`. Putting it there
  would be a new field or a new state, which a 1.4 node can't read: for a later release.
- **A denied `DescribeConfigs` on the markers topic** still fails after 30 s with `no
  cleanup.policy`, which doesn't name the authorization (the Kafka page says so).
