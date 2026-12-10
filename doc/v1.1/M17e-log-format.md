---
updated: 2026-12-10
domain: Architecture
tags: [v1.1.1, implementation-plan, m17e, logs, json, observability, e2e, jaeger, flaky-test, delta-rs, upload-budget]
---

# M17e — The JSON Log Line Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A JSON log line reads as people scan it (Oleksii, 2026-12-08): `timestamp` first,
then `level`, in lower case, then `message`, then everything else, with the event's fields at
the top level rather than under `fields`. And the E2E test that reads those lines stops failing
when it runs right after itself (Task 2). And delta-rs's warning that it raised its upload
budget, which comes on every commit under a memory limit of about 1.6Gi, is logged once a node
(Task 3, added 2026-12-10).

**Architecture:** One function changes. `correlated()` in `crates/data-avalanche/src/logging.rs`
already parses each line `tracing-subscriber`'s JSON format writes, to add the trace ids and the
spans' `pipeline`. It now also writes the line again, key by key, in a fixed order:

1. `timestamp`;
2. `level`, in lower case;
3. `message`;
4. the event's other fields, by name (the spans' `pipeline` among them);
5. `target`, `span`, `spans`, `trace_id` and `span_id`;
6. anything else the format writes, by name (nothing today).

Each value is written as `serde_json` writes it. `compact` and `pretty` are unchanged.

Task 2 is a test fix. The tracing E2E test asks Jaeger for the flushes from 5 s before the run's
start, and its pipeline has the same name in every run. So a run that starts within 5 s of the
last one can take that run's flush for its own. The test now leaves out every span that started
before the run.

Task 3 adds a filter beside the log level's. deltalake-core 1.1 warns `target file size is large
for the memory available` on every commit when a quarter of the memory limit is under four of its
100 MiB target files (M17d's day run, at 1Gi: 450 to 640 lines a pod in 15 minutes, enough that
the pods' logs rotated). The format layer now writes the first of those warnings and drops the
rest; the module's other warnings (a failed multipart upload, a failed abort) are unchanged.

**Tech Stack:** Rust 1.100.1 (edition 2024); `tracing-subscriber` 0.3's JSON format and
`serde_json` (with `arbitrary_precision`, as the workspace has it), already dependencies; for Task 3,
`tracing-subscriber`'s per-layer `Filter::event_enabled`, which its `And` and `Or` pass on. Nothing
is added.

**Spec:**
- `doc/specs/Configuration_Specification.md` §6.4 (`globals.log.format`: `json`, "Output format
  on stderr") and §6.6 ("`trace_id` / `span_id` are injected into JSON log records"). Neither
  describes the line's shape, and both stay true: no spec change for Tasks 1 and 2.
- §6.4's `level` row says how a bare level caps the Delta libraries' logs. Task 3 adds a sentence:
  **spec patch S-M17e.1** (D-M17e.9), approved with Task 3 and applied (`2419dc2`).
- `doc/research/Observability_Metrics_and_Tracing.md` §4 (the correlation as built in M10): its
  `fields.pipeline` becomes `pipeline`, and it records the line's shape.

## Global Constraints

- Toolchain `1.100.1`, edition `2024`. `unsafe_code = "forbid"`. Before every commit these pass:
  - `cargo fmt --all --check`;
  - `cargo clippy --workspace --all-targets -- -D warnings`;
  - `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings`;
  - `cargo test --workspace`.
- **The key order:** `timestamp`, `level`, `message`, the event's fields by name, `target`,
  `span`, `spans`, `trace_id`, `span_id`. A key with no value on a line is left out, not written
  `null`.
- **The level** is `trace`, `debug`, `info`, `warn` or `error`.
- **What M10 built stays:** the ids only in a sampled span; the spans' `pipeline` unless the
  event names its own; a line that isn't a JSON object written as the format wrote it.
- **One line per event**, ending in a newline. A value is never reformatted: a `u64` past 2^53
  and a float keep the format's digits.
- **Test gates:** plain `cargo test` stays hermetic. The E2E suite runs with
  `--features e2e-hooks` and `--test-threads=1`, on PostgreSQL and on MySQL
  (`DATA_AVALANCHE_E2E_SOURCE=mysql`). It logs in `compact`, except
  `observability::the_flushes_commits_and_chunks_are_traced_to_the_collector`, which logs in
  JSON and reads the lines.
- **The site follows the behaviour in the same milestone** (`doc/v1.0/README.md`).
- **Code blocks:**
  - They are the verified content (built and run in a scratch workspace before this plan was
    presented; see Verification), already formatted.
  - Every block is a `git apply`-ready diff, applied in the order given: Task 1's Step 3 on top
    of its Step 1, Task 2's on top of Task 1's.
- One commit per task, with the message given. Every commit ends with the session's attribution
  trailer, if one is configured.

## Review Focus

The inputs most likely to hurt someone reading 1.1.1's logs. Each is pinned by a test in the
task after the arrow.

1. **A field named like one of the line's keys** (`target`, `level`, `span`, …), whether a log
   call names it or a library does. Written as is, the line would hold the key twice, and a
   parser keeps one of them silently → `a_json_line_reads_timestamp_level_message_then_its_fields`
   (`field.target`, `field.span`).
2. **A message with quotes, a newline or non-ASCII text** (an error from a database or a cloud
   API). It must stay one valid JSON line → the same test.
3. **Large and fractional numbers** (byte counts past 2^53, ratios). Rewriting them must not
   round them → the same test (`18446744073709551615`, `0.1`).
4. **An event with no message, outside every span, untraced.** There's no `message` key and no
   empty one; no `pipeline`, no ids → `a_json_line_without_a_message_or_spans_has_neither`.
5. **The level as a log query matches it.** It must be lower case at every level, including
   above INFO where the format layer's own filter applies →
   `a_warn_level_line_keeps_its_ids_and_its_pipeline` (`"warn"`).
6. **Another warning from delta-rs's writer module** (a failed multipart upload or abort), and a
   generation's change of the log. The first must show every time, and the change must not bring
   the budget warning back → `delta_rs_s_upload_budget_warning_is_logged_once`.

## Decisions and rulings

- **D-M17e.1 Fields by name** (Oleksii, 2026-12-08: "Alphabetical"). After `message`, the
  event's fields come in the order of their names: a stable order whatever the call site wrote.
  `serde_json`'s map is ordered by key, so that order needs no work.
- **D-M17e.2 Lower case, in the rewrite** (Oleksii, 2026-12-08: "only if possible without severe
  changes"). `tracing-subscriber` writes the level in upper case and has no option for it. The
  rewrite that orders the keys lowers it too.
- **D-M17e.3 The line is written key by key.** `serde_json`'s map sorts its keys, and its
  `preserve_order` feature would change the map type for the whole workspace (the config, the
  API's answers, the state documents). So the line is written as text: each key and value as
  `serde_json` writes it, joined in the order above. `tracing-subscriber`'s `flatten_event`
  isn't used: it would still sort the keys once parsed, and it writes a clashing field twice.
- **D-M17e.4 A clash is written `field.<name>`** (my call). An event's field named like one of
  the line's own keys (`timestamp`, `level`, `target`, `span`, `spans`, `trace_id`, `span_id`) is
  written as `field.<name>`, in its place among the fields. The line keeps one value per key,
  and nothing is lost. None of our log calls uses such a name today. A field named `fields` is
  just a field now.
- **D-M17e.5 Its own milestone** (Oleksii, 2026-12-08: "Own milestone M17e"). M17e is built on
  its own branch from `main`, beside M17d, and goes into 1.1.1. Its plan, its index row and its
  release note touch the same lines of `doc/v1.1/README.md` as M17d's, and Task 3 the Memory
  passages of `kubernetes.md` and the chart's README that M17d rewrites, so whichever merges
  second is rebased on the other.
- **D-M17e.6 No gap.** M17e is Oleksii's request, not a gap in the design, so the tracker gets no
  row. Neither does Task 2's flake: a test's bug, fixed here.
- **D-M17e.7 The tracing E2E test's flake, in M17e** (Oleksii, 2026-12-08: "can we include
  flacky tests fix to the same logs fix milestone?"). Found while verifying Task 1, its cause
  measured (see Verification). The spans are cut by their own start time, which Jaeger keeps to
  the nanosecond: the query's 5 s margin stays, because its bounds are whole seconds. A unique
  pipeline name per run would fix it too, but it changes the harness every E2E test shares.
- **D-M17e.8 delta-rs's upload-budget warning, once a node** (Oleksii, 2026-12-10: "Yes", to M17d's
  open items, then "Approved"; the mechanism my call). deltalake-core 1.1 sizes its upload budget at a quarter of
  the memory limit, at least four 100 MiB target files, and warns on every commit it raises the
  budget to that floor. Its module, `deltalake_core::datafile::writer`, also warns of failed
  multipart uploads and aborts, so a cap on the target (as `QUIET` caps the MERGE's) would hide
  those: the filter matches the target and the start of the message. A smaller target file size,
  which would keep the floor under a quarter, was dropped in M17d (D-M17d.1). The text is
  deltalake-core 1.1.5's (`datafile/writer.rs`): a delta-rs that rewords it brings back a line a
  commit, as before this task. Once a process: the warning says the same each time, and the Memory
  docs say what it means.
- **D-M17e.9 Spec patch S-M17e.1** (Oleksii, 2026-12-10: "Approved"; applied in `2419dc2`). In
  `doc/specs/Configuration_Specification.md` §6.4, the `level` row, after "a filter that names one
  of them is taken as written.":
  > deltalake-core's warning that it raised its upload budget (`target file size is large for the
  > memory available`, on every commit under a memory limit of about 1.6Gi) is written once a
  > process.

## File map

| File | Task | What changes |
|---|---|---|
| `crates/data-avalanche/src/logging.rs` | 1 | `correlated()` writes the line in order; `LINE_KEYS`; its tests |
| `crates/data-avalanche/tests/e2e/observability.rs` | 1 | the flush's lines read `message` and `pipeline` at the top level |
| `docs/src/content/docs/deployment/observability.md` | 1 | "The log": the line's shape, an example |
| `doc/research/Observability_Metrics_and_Tracing.md` | 1 | §4: `pipeline` at the top level, the line's shape |
| `doc/v1.1/README.md` | 1 | the 1.1.1 release note |
| `crates/data-avalanche/tests/e2e/observability.rs` | 2 | `traced()` leaves out the spans that started before the run |
| `crates/data-avalanche/src/logging.rs` | 3 | `ONCE`, `OnceAProcess`, `Message`; the format layer's filter; a test |
| `docs/src/content/docs/deployment/kubernetes.md`, `deploy/helm/data-avalanche/README.md` | 3 | Memory: the warning, once a node |
| `doc/v1.1/README.md` | 3 | the release note |

## Verification (where the code came from)

**The line as 1.1.0 writes it**, read from a pod of the manual-test setup (M17d's day run,
2026-12-08): `tracing-subscriber`'s JSON format, parsed and written again by `correlated()`
through `serde_json`'s map, so every key is in alphabetical order and the event's fields are
nested:

```json
{"fields":{"message":"lease acquired","owner_epoch":1,"pipeline":"maria-billing"},"level":"INFO","target":"data_avalanche_cluster::controller","timestamp":"2026-12-08T13:32:25.015111Z"}
```

The site's example is the same event as M17e writes it.

**What reads the line** (searched on `b089c79`):
- `logging.rs`'s tests (`fields.message`, `fields.pipeline`);
- the E2E test that logs in JSON (`observability.rs`, its flush filter).

Nothing else parses it. The rest of the E2E suite logs in `compact`, so the smoke test's
`!log.contains("ERROR")` still sees the upper-case level. No script under `test-infra/`,
`deploy/` or `xtask/`, and no page of the site, reads `fields` or an upper-case level. The
runbooks' "a WARN" is prose.

**The code.** Every block below was built and run in a scratch workspace on `b089c79`:
- Step 2: `test result: FAILED. 8 passed; 6 failed`, the six named in the step, each failing as
  it says;
- Step 4: `test result: ok. 14 passed`;
- then `cargo fmt --all --check`, both clippy runs, and `cargo test --workspace`: 1,888 passed;
- the E2E test that reads the lines, with the test containers up: on PostgreSQL 18, 1 passed; on
  MySQL 8.4, 4 of 7 runs passed. The other three failed on
  `a logged flush's ids are a traced flush's`. The two whose message was kept had three logged
  flushes, their ids read from the new keys, and one or two traced flushes, none of them
  logged. Unchanged
  `b089c79` fails the same way, 1 of 5 runs, so the flake predates M17e. Both ran while M17d's
  day run loaded the machine.

**The flake** (Task 2). Each failing run's "traced" flush, looked up in Jaeger, started before
that run did, during the run just before it:

| Failing run (ran) | The flush it saw started | The run before ended |
|---|---|---|
| M17e, run 2 (16:43:27–40) | 16:43:23 | 16:43:24 |
| M17e, run 4 (16:43:58–44:11) | 16:43:54 | 16:43:57 |
| `b089c79`, run 4 (16:46:27–40) | 16:46:22 | 16:46:24 |

The query asks from 5 s before `since`, and the pipeline is `traced` in every run. A flush of
the run before met the wait at once, before this run's flushes reached Jaeger: the failing runs
were the short ones (about 13 s, against 14–19 s). Jaeger keeps a span's
`startTimeUnixNano` as a decimal string. With Task 2's fix, the test ran fifteen times back to
back, ten on MySQL and then five on PostgreSQL: 15 passed. Then `cargo fmt --all --check` and
the E2E clippy run passed.

The diffs were then replayed from this document on `b089c79` (`git apply`, in the task's order),
and the result matched the scratch workspace byte for byte.

**Task 3** (added 2026-12-10). The warning's frequency comes from M17d's second day run (1Gi, three
pods): 450 to 640 lines a pod in the 15 minutes before 03:10Z on 2026-12-10, and the pods' logs
rotated, losing what came before 02:55Z. Its condition and text are deltalake-core 1.1.5's
`datafile/writer.rs` (`share < floor`, the floor four `DEFAULT_TARGET_FILE_SIZE` files); the
module's seven other `warn!` calls are failed multipart uploads and aborts. Built in the scratch
workspace on top of Tasks 1 and 2:
- Step 2: `test result: FAILED. 14 passed; 1 failed`, `left: 3`, `right: 1`;
- Step 4: `test result: ok. 15 passed`;
- then `cargo fmt --all --check`, both clippy runs and `cargo test --workspace`: 1,889 passed.

Its diffs were replayed with `git apply` on Task 2's files, in order, and matched the scratch
workspace byte for byte. No E2E test reads the warning.

**Rebased on M17d** (2026-12-10, D-M17e.5). M17d merged first (#49, `e9fd3b5`), and this branch
was rebased on it; the index's rows were the only conflict. Every diff in this plan was replayed
from the document on the rebased branch, in order: Tasks 1 and 2 and Task 3's code applied as
they were (at new offsets); Task 3's docs did not, M17d having rewritten the lines around the two
Memory passages, so its Step 5 was made again on M17d's text, the same edits. With all three tasks
applied: `cargo fmt --all --check`, both clippy runs and `cargo test --workspace`, 1,909 passed;
`cargo test -p data-avalanche --lib logging`, 15 passed. The counts measured on `b089c79` above
(1,888 and 1,889) are from before M17d's tests.

## Tasks

### Task 1: The JSON line in order

**Files:**
- Modify: `crates/data-avalanche/src/logging.rs` (`Correlated`'s doc, `correlated()`, a new
  `LINE_KEYS`, the tests)
- Modify: `crates/data-avalanche/tests/e2e/observability.rs`
- Modify: `docs/src/content/docs/deployment/observability.md`,
  `doc/research/Observability_Metrics_and_Tracing.md`, `doc/v1.1/README.md`

**Interfaces:**
- Consumes: `correlated(line: &str, ids: Option<(String, String)>) -> Option<String>`, called by
  `Correlated::format_event` with the line `tracing-subscriber`'s JSON format wrote and the
  span's ids. Its signature and its caller don't change.
- Produces: the line's shape, which the E2E suite and the docs read.

- [ ] **Step 1: The tests**

The tests that read `fields.message` and `fields.pipeline` read them at the top level. The WARN
line's level is `"warn"`. Two tests call `correlated()` directly on lines in the format's own
shape and compare the whole output, which pins the order, the clash and the values. The E2E
filter reads the top level too.

````diff
diff --git a/crates/data-avalanche/src/logging.rs b/crates/data-avalanche/src/logging.rs
index 04ee609..48863c6 100644
--- a/crates/data-avalanche/src/logging.rs
+++ b/crates/data-avalanche/src/logging.rs
@@ -461,7 +461,7 @@ mod tests {
         let after = buf.lines("after");
         assert_eq!(after.len(), 1, "{after:?}");
         let line: serde_json::Value = serde_json::from_str(&after[0]).unwrap();
-        assert_eq!(line["fields"]["message"], "after");
+        assert_eq!(line["message"], "after");
     }
 
     #[test]
@@ -589,8 +589,9 @@ mod tests {
             Some(16),
             "{inside}"
         );
-        assert_eq!(inside["fields"]["pipeline"], "orders");
+        assert_eq!(inside["pipeline"], "orders");
         assert!(buf.lines("informed in the commit").is_empty());
+        assert_eq!(inside["level"], "warn");
     }
 
     fn line(buf: &Buf, what: &str) -> serde_json::Value {
@@ -611,14 +612,14 @@ mod tests {
         let (trace, span) = (inside["trace_id"].as_str(), inside["span_id"].as_str());
         assert_eq!(trace.map(str::len), Some(32), "{inside}");
         assert_eq!(span.map(str::len), Some(16), "{inside}");
-        assert_eq!(inside["fields"]["pipeline"], "orders");
+        assert_eq!(inside["pipeline"], "orders");
         let named = line(&buf, "naming its own");
-        assert_eq!(named["fields"]["pipeline"], "named");
+        assert_eq!(named["pipeline"], "named");
         assert_eq!(named["trace_id"].as_str(), trace, "the same trace");
         assert_ne!(named["span_id"].as_str(), span, "the flush, not the commit");
         let outside = line(&buf, "outside");
         assert!(outside.get("trace_id").is_none(), "{outside}");
-        assert!(outside["fields"].get("pipeline").is_none(), "{outside}");
+        assert!(outside.get("pipeline").is_none(), "{outside}");
     }
 
     /// Without an endpoint nothing is sampled: no ids, but the `pipeline` still.
@@ -628,7 +629,7 @@ mod tests {
         let inside = line(&buf, "in the commit");
         assert!(inside.get("trace_id").is_none(), "{inside}");
         assert!(inside.get("span_id").is_none(), "{inside}");
-        assert_eq!(inside["fields"]["pipeline"], "orders");
+        assert_eq!(inside["pipeline"], "orders");
     }
 
     /// DA-OBS-6: the text logs carry no escape sequences unless they are in colour.
@@ -656,6 +657,35 @@ mod tests {
         }
     }
 
+    /// Observability research §4: a JSON line reads `timestamp`, `level` (in lower case),
+    /// `message`, the event's own fields by name (the spans' `pipeline` among them, a field named
+    /// like a key of the line's own as `field.<name>`), then `target`, `span`, `spans` and the
+    /// ids; values as the format wrote them.
+    #[test]
+    fn a_json_line_reads_timestamp_level_message_then_its_fields() {
+        let line = r#"{"timestamp":"2026-12-08T10:00:00.000000Z","level":"WARN","fields":{"message":"a \"quoted\"\nline ü","zeta":1,"alpha":"a","target":"t","span":"x","big":18446744073709551615,"ratio":0.1},"target":"data_avalanche_sink_delta::sink","span":{"table":"public.a","name":"sink.commit"},"spans":[{"pipeline":"orders","name":"pipeline.flush"},{"table":"public.a","name":"sink.commit"}]}"#;
+        let ids = (
+            "0af7651916cd43dd8448eb211c80319c".to_owned(),
+            "b7ad6b7169203331".to_owned(),
+        );
+        assert_eq!(
+            correlated(line, Some(ids)).unwrap(),
+            r#"{"timestamp":"2026-12-08T10:00:00.000000Z","level":"warn","message":"a \"quoted\"\nline ü","alpha":"a","big":18446744073709551615,"pipeline":"orders","ratio":0.1,"field.span":"x","field.target":"t","zeta":1,"target":"data_avalanche_sink_delta::sink","span":{"name":"sink.commit","table":"public.a"},"spans":[{"name":"pipeline.flush","pipeline":"orders"},{"name":"sink.commit","table":"public.a"}],"trace_id":"0af7651916cd43dd8448eb211c80319c","span_id":"b7ad6b7169203331"}"#
+        );
+    }
+
+    /// An event without a message, outside every span, untraced: no `message`, no `pipeline`,
+    /// no ids; and a line that isn't an object is left to the caller.
+    #[test]
+    fn a_json_line_without_a_message_or_spans_has_neither() {
+        let line = r#"{"timestamp":"t","level":"INFO","fields":{"rows":3},"target":"x"}"#;
+        assert_eq!(
+            correlated(line, None).unwrap(),
+            r#"{"timestamp":"t","level":"info","rows":3,"target":"x"}"#
+        );
+        assert_eq!(correlated("[1]", None), None);
+    }
+
     #[test]
     fn colour_needs_a_terminal_and_no_no_color() {
         use std::ffi::OsStr;
diff --git a/crates/data-avalanche/tests/e2e/observability.rs b/crates/data-avalanche/tests/e2e/observability.rs
index 4ea77c3..dce08bb 100644
--- a/crates/data-avalanche/tests/e2e/observability.rs
+++ b/crates/data-avalanche/tests/e2e/observability.rs
@@ -352,7 +352,7 @@ async fn the_flushes_commits_and_chunks_are_traced_to_the_collector() {
         .log()
         .lines()
         .filter_map(|l| serde_json::from_str::<Value>(l).ok())
-        .filter(|v| v["fields"]["message"] == "flush durable" && v["fields"]["pipeline"] == e.test)
+        .filter(|v| v["message"] == "flush durable" && v["pipeline"] == e.test)
         .filter_map(|v| {
             Some((
                 v["trace_id"].as_str()?.to_ascii_lowercase(),
````

- [ ] **Step 2: Run them to see them fail**

```bash
cargo test -p data-avalanche --lib logging
```

Expected: `test result: FAILED. 8 passed; 6 failed`. The six:
- `a_json_line_reads_timestamp_level_message_then_its_fields` and
  `a_json_line_without_a_message_or_spans_has_neither`: the line comes back as 1.1.0 wrote it
  (`{"fields":{…},"level":"WARN",…}`);
- `a_generation_changes_the_level_and_the_format`: `message` is `Null`;
- `a_warn_level_line_keeps_its_ids_and_its_pipeline`,
  `a_json_line_in_a_sampled_span_carries_its_ids_and_its_pipeline` and
  `without_traces_a_json_line_carries_its_pipeline_but_no_ids`: `pipeline` is `Null`.

- [ ] **Step 3: The line in order**

`correlated()` takes the event's fields out of `fields`, adds the spans' `pipeline` among them
and the ids to the line, and lowers the level. Then it writes the keys in `LINE_KEYS`' order
around the fields, each as `serde_json` writes it.

````diff
diff --git a/crates/data-avalanche/src/logging.rs b/crates/data-avalanche/src/logging.rs
index 48863c6..e0cd5fc 100644
--- a/crates/data-avalanche/src/logging.rs
+++ b/crates/data-avalanche/src/logging.rs
@@ -197,7 +197,8 @@ fn coloured(terminal: bool, no_color: Option<&std::ffi::OsStr>) -> bool {
 
 /// The JSON format, correlated (config §6.6, Observability research §4): a line logged in a
 /// sampled span carries the span's `trace_id` and `span_id`, and one logged in a span with a
-/// `pipeline` field carries it as `fields.pipeline` unless it names its own.
+/// `pipeline` field carries it as `pipeline` unless it names its own; in the order
+/// [`correlated`] writes.
 struct Correlated {
     json: EventFormat<Json>,
     process: Process,
@@ -227,24 +228,65 @@ where
     }
 }
 
-/// `line`, a JSON log line, with the ids and the spans' `pipeline` added; `None` when it isn't
-/// an object.
+/// A JSON line's own keys, in its order: `timestamp` and `level` before the event's fields, the
+/// rest after them. An event's field of one of these names is written `field.<name>`.
+const LINE_KEYS: [&str; 7] = [
+    "timestamp",
+    "level",
+    "target",
+    "span",
+    "spans",
+    "trace_id",
+    "span_id",
+];
+
+/// `line`, a JSON log line as the format writes it, written again: `timestamp`, `level` in lower
+/// case, `message`, the event's other fields by name (the spans' `pipeline` among them), then
+/// `target`, `span`, `spans`, and the ids; `None` when it isn't an object.
 fn correlated(line: &str, ids: Option<(String, String)>) -> Option<String> {
     let Ok(Value::Object(mut map)) = serde_json::from_str::<Value>(line) else {
         return None;
     };
+    let mut fields = match map.remove("fields") {
+        Some(Value::Object(fields)) => fields,
+        _ => serde_json::Map::new(),
+    };
     let pipeline = map
         .get("spans")
         .and_then(Value::as_array)
         .and_then(|spans| spans.iter().rev().find_map(|s| s.get("pipeline")).cloned());
-    if let (Some(pipeline), Some(Value::Object(fields))) = (pipeline, map.get_mut("fields")) {
+    if let Some(pipeline) = pipeline {
         fields.entry("pipeline").or_insert(pipeline);
     }
     if let Some((trace, span)) = ids {
         map.insert("trace_id".to_owned(), trace.into());
         map.insert("span_id".to_owned(), span.into());
     }
-    Some(Value::Object(map).to_string())
+    if let Some(Value::String(level)) = map.get_mut("level") {
+        level.make_ascii_lowercase();
+    }
+    let mut out: Vec<(String, Value)> = Vec::new();
+    for key in &LINE_KEYS[..2] {
+        out.extend(map.remove(*key).map(|v| ((*key).to_owned(), v)));
+    }
+    out.extend(fields.remove("message").map(|v| ("message".to_owned(), v)));
+    for (name, value) in fields {
+        let key = if LINE_KEYS.contains(&name.as_str()) {
+            format!("field.{name}")
+        } else {
+            name
+        };
+        out.push((key, value));
+    }
+    for key in &LINE_KEYS[2..] {
+        out.extend(map.remove(*key).map(|v| ((*key).to_owned(), v)));
+    }
+    out.extend(map);
+    let entries: Vec<String> = out
+        .into_iter()
+        .map(|(key, value)| format!("{}:{value}", Value::String(key)))
+        .collect();
+    Some(format!("{{{}}}", entries.join(",")))
 }
 
 /// Installs the process's dispatch; logs go to stderr, in colour on a terminal.
````

- [ ] **Step 4: Run them to see them pass**

```bash
cargo test -p data-avalanche --lib logging
```

Expected: `test result: ok. 14 passed; 0 failed`.

- [ ] **Step 5: The docs**

The site's "The log" gets the line's shape and an example (a real line from the manual-test
setup, as M17e writes it). Research §4's `fields.pipeline` becomes `pipeline`, and §4 records the
shape and what 1.1.0 wrote. The release note goes in `doc/v1.1/README.md`'s "For the 1.1.1
release notes".

````diff
diff --git a/doc/research/Observability_Metrics_and_Tracing.md b/doc/research/Observability_Metrics_and_Tracing.md
index 795be31..6151dca 100644
--- a/doc/research/Observability_Metrics_and_Tracing.md
+++ b/doc/research/Observability_Metrics_and_Tracing.md
@@ -1,5 +1,5 @@
 ---
-updated: 2026-11-19
+updated: 2026-12-08
 domain: Architecture
 tags: [observability, metrics, prometheus, tracing, otlp, logs, correlation, cardinality, cdc, chart-history, console]
 resolves: [G-33, G-32]
@@ -159,9 +159,14 @@ trace backend.
 **As built (M10, D-M10.13, D-M10.14):**
 - A JSON line logged in a sampled span carries `trace_id` (32 hex digits) and `span_id` (16) at the
   top level. A span that wasn't sampled gives no ids.
-- A line logged in a span with a `pipeline` field carries it as `fields.pipeline`, unless the event
+- A line logged in a span with a `pipeline` field carries it as `pipeline`, unless the event
   names its own. The controller's lines name the pipeline already; a library's line inside a
   commit gets it from the span.
+- **The line's shape (M17e, 1.1.1):** `timestamp`, `level` in lower case, `message`, the event's
+  own fields by name, then `target`, `span`, `spans`, `trace_id`, `span_id`; the fields are no
+  longer nested under `fields`. A field named like one of the line's own keys is written
+  `field.<name>`. 1.1.0 wrote `{"fields":{"message":…},"level":"INFO",…}`, its keys in
+  alphabetical order.
 - The formatter reads the ids through the process's dispatch, held weakly, because inside an event
   a scoped dispatch isn't the current one.
 - The text formats are in colour only when stderr is a terminal and `NO_COLOR` is unset or empty
diff --git a/doc/v1.1/README.md b/doc/v1.1/README.md
index bff5548..fcf78c6 100644
--- a/doc/v1.1/README.md
+++ b/doc/v1.1/README.md
@@ -110,3 +110,7 @@ Collected as the milestones land, for the release's notes.
 - **An API time past 9999-12-30T22:00Z is refused** (M17c): `until` or `since` at the very end of
   year 9999 is now a 400, where 1.1.0 read it (and the history clamped `until` to now); and a time
   before year 0000 is a 400, as it was.
+- **A JSON log line has its fields at the top level** (M17e): `timestamp`, `level`, `message`,
+  the event's fields by name, then `target`, the spans and the trace ids; the level in lower case.
+  A log query on `fields.message`, `fields.pipeline` or `"level":"INFO"` reads `message`,
+  `pipeline` and `"level":"info"` instead. `compact` and `pretty` are unchanged.
diff --git a/docs/src/content/docs/deployment/observability.md b/docs/src/content/docs/deployment/observability.md
index 980e3f9..072cffb 100644
--- a/docs/src/content/docs/deployment/observability.md
+++ b/docs/src/content/docs/deployment/observability.md
@@ -221,6 +221,16 @@ To stderr, as `globals.log.format`: `json` (one object a line), `compact` or `pr
 `globals.log.level`, a level or a filter such as `info,data_avalanche_pipeline=debug`. Both apply
 on reload, and `--log-level` / `--log-format` override them. A log line never carries a secret.
 
+A JSON line reads `timestamp`, `level` (`trace`, `debug`, `info`, `warn` or `error`), `message`,
+then the event's own fields by name, then `target` (the module that logged it), `span` and
+`spans` (the span it was logged in and those around it, when there are any) and the trace ids
+(below). A line logged inside a pipeline's work carries `pipeline`. A field named like one of the
+line's own keys is written `field.<name>`.
+
+```json
+{"timestamp":"2026-12-08T13:32:25.015111Z","level":"info","message":"lease acquired","owner_epoch":1,"pipeline":"maria-billing","target":"data_avalanche_cluster::controller"}
+```
+
 ## Traces
 
 With `globals.tracing.otlp_endpoint` set, a node sends spans over OTLP/HTTP (protobuf) to
````

- [ ] **Step 6: The gates and the E2E test that reads the lines**

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
```

Then, with the test containers up (`test-infra/up.sh`), on both sources:

```bash
DATA_AVALANCHE_IT=1 cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1 observability::the_flushes_commits_and_chunks_are_traced_to_the_collector
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_E2E_SOURCE=mysql cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1 observability::the_flushes_commits_and_chunks_are_traced_to_the_collector
```

Expected: everything passes; the E2E test `1 passed` on each. Run within a few seconds of an
earlier run, it can fail on `a logged flush's ids are a traced flush's`: that is Task 2's flake,
so rerun it after a pause.

- [ ] **Step 7: Commit**

```bash
git add crates/data-avalanche/src/logging.rs crates/data-avalanche/tests/e2e/observability.rs docs/src/content/docs/deployment/observability.md doc/research/Observability_Metrics_and_Tracing.md doc/v1.1/README.md
git commit -m "feat(data-avalanche): a JSON log line in order: timestamp, level, message, its fields"
```

### Task 2: The tracing E2E test takes only its own run's spans

**Files:**
- Modify: `crates/data-avalanche/tests/e2e/observability.rs` (`traced()`)

**Interfaces:**
- Consumes: `traced(operation: &str, since: Timestamp) -> Vec<Span>`, whose two callers in
  `the_flushes_commits_and_chunks_are_traced_to_the_collector` (the flush's wait, the chunk's
  wait) pass the time taken just before the binary starts. Neither signature changes.
- Produces: nothing new.

- [ ] **Step 1: See it fail**

Run the test back to back, so that each run starts within 5 s of the last one's flushes:

```bash
for i in 1 2 3 4 5; do DATA_AVALANCHE_IT=1 DATA_AVALANCHE_E2E_SOURCE=mysql cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1 observability::the_flushes_commits_and_chunks_are_traced_to_the_collector 2>&1 | grep -E 'test result|traced \['; done
```

Expected: some runs fail on `a logged flush's ids are a traced flush's` (measured: 3 of 7 on
MySQL, see Verification). It's a race, so a set of five can also pass; the test is the fix's
reason, not its proof.

- [ ] **Step 2: The fix**

`traced()` skips each span whose `startTimeUnixNano` is before `since`. A span with no start
time, or one that doesn't parse, is skipped too.

````diff
diff --git a/crates/data-avalanche/tests/e2e/observability.rs b/crates/data-avalanche/tests/e2e/observability.rs
index dce08bb..74a04f1 100644
--- a/crates/data-avalanche/tests/e2e/observability.rs
+++ b/crates/data-avalanche/tests/e2e/observability.rs
@@ -228,7 +228,9 @@ async fn get(path: &str) -> Option<String> {
 }
 
 /// The spans of the traces of `operation` that started since `since` (`GET /api/v3/traces`);
-/// none when Jaeger has none, or doesn't answer within 5 s.
+/// none when Jaeger has none, or doesn't answer within 5 s. Jaeger outlives a run, and its query
+/// counts whole seconds (so it's asked from 5 s before): a span that started before `since`, an
+/// earlier run's of the same pipeline, is left out.
 async fn traced(operation: &str, since: Timestamp) -> Vec<Span> {
     let at = |t: Timestamp| t.strftime("%Y-%m-%dT%H:%M:%SZ").to_string();
     let path = format!(
@@ -254,6 +256,12 @@ async fn traced(operation: &str, since: Timestamp) -> Vec<Span> {
         let resource = attributes(&rs["resource"]["attributes"]);
         for ss in rs["scopeSpans"].as_array().into_iter().flatten() {
             for s in ss["spans"].as_array().into_iter().flatten() {
+                let started = s["startTimeUnixNano"]
+                    .as_str()
+                    .and_then(|n| n.parse::<i128>().ok());
+                if started.is_none_or(|n| n < since.as_nanosecond()) {
+                    continue;
+                }
                 spans.push(Span {
                     trace: s["traceId"].as_str().unwrap_or_default().to_owned(),
                     id: s["spanId"].as_str().unwrap_or_default().to_owned(),
````

- [ ] **Step 3: Run it back to back**

```bash
for src in mysql mysql mysql mysql mysql mysql mysql mysql mysql mysql postgres postgres postgres postgres postgres; do
  if [ $src = mysql ]; then export DATA_AVALANCHE_E2E_SOURCE=mysql; else unset DATA_AVALANCHE_E2E_SOURCE; fi
  DATA_AVALANCHE_IT=1 cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1 observability::the_flushes_commits_and_chunks_are_traced_to_the_collector 2>&1 | grep 'test result'
done
```

Expected: `test result: ok. 1 passed` fifteen times.

- [ ] **Step 4: The gates**

```bash
cargo fmt --all --check
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
```

Expected: both pass. The file is in the E2E target only, so the workspace's own clippy and tests
don't build it.

- [ ] **Step 5: Commit**

```bash
git add crates/data-avalanche/tests/e2e/observability.rs
git commit -m "test(e2e): the tracing test takes only the spans of its own run"
```

### Task 3: delta-rs's upload-budget warning, once a node

**Files:**
- Modify: `crates/data-avalanche/src/logging.rs` (`ONCE`, `OnceAProcess`, `Message`; the format
  layer's filter in `build()`; a test)
- Modify: `docs/src/content/docs/deployment/kubernetes.md` and `deploy/helm/data-avalanche/README.md`
  (Memory: the warning once), `doc/v1.1/README.md` (the release note)

**Interfaces:**
- Consumes: `build(log, node, args, writer, ansi) -> Result<(Dispatch, Logger), String>`, whose
  format layer is filtered by `spans_kept().or(filter_layer)`; the tests' `Buf`, `log()` and
  `args()`; `Logger::apply`.
- Produces: nothing public. The format layer's filter becomes
  `spans_kept().or(filter_layer).and(OnceAProcess::default())`; the traces' layer is unchanged.

- [ ] **Step 1: The test**

The warning twice, a generation's change, then once more; and another warning of the same module,
before and after. The log keeps the first budget warning and both others.

````diff
diff --git a/crates/data-avalanche/src/logging.rs b/crates/data-avalanche/src/logging.rs
index e0cd5fc..1ba546e 100644
--- a/crates/data-avalanche/src/logging.rs
+++ b/crates/data-avalanche/src/logging.rs
@@ -532,6 +532,46 @@ mod tests {
         );
     }
 
+    /// deltalake-core 1.1 warns that it raised its upload budget on every commit under a ~1.6Gi
+    /// memory limit (D-M17e.8): the log keeps the first, through a generation's change too, and
+    /// the module's other warnings every time.
+    #[test]
+    fn delta_rs_s_upload_budget_warning_is_logged_once() {
+        let buf = Buf::default();
+        let (dispatch, logger) = build(
+            &log("info", LogFormat::Json),
+            "n1",
+            &args(None, None),
+            buf.clone(),
+            false,
+        )
+        .unwrap();
+        let budget = || {
+            tracing::warn!(
+                target: "deltalake_core::datafile::writer",
+                "target file size is large for the memory available; raising the upload budget \
+                 to {} bytes so more than one upload can be in flight",
+                419_430_400
+            );
+        };
+        let abort = || {
+            tracing::warn!(
+                target: "deltalake_core::datafile::writer",
+                "failed to abort an in-progress multipart upload: gone"
+            );
+        };
+        tracing::dispatcher::with_default(&dispatch, || {
+            budget();
+            budget();
+            abort();
+            logger.apply(&log("info", LogFormat::Compact));
+            budget();
+            abort();
+        });
+        assert_eq!(buf.lines("raising the upload budget").len(), 1);
+        assert_eq!(buf.lines("multipart upload").len(), 2);
+    }
+
     /// The traces take the pipeline's spans once an endpoint is set, whatever the log level:
     /// none before it, and none of the libraries'.
     #[test]
````

- [ ] **Step 2: Run it to see it fail**

```bash
cargo test -p data-avalanche --lib logging
```

Expected: `test result: FAILED. 14 passed; 1 failed`, the new test on its first assert
(`left: 3`, `right: 1`): every budget warning is written.

- [ ] **Step 3: The filter**

`OnceAProcess` is a per-layer filter beside the level's: it passes every metadata, and of the
events from `deltalake_core::datafile::writer` whose message starts with `ONCE`'s text, only the
first. Its flag lives in the format layer's filter, which a generation's change doesn't replace
(it reloads the `EnvFilter` inside), so "once" holds for the process. A level that hides warnings
doesn't spend the one: `tracing-subscriber`'s `Filtered` asks a filter's `event_enabled` only for an
event its `enabled` let through, so a hidden event never reaches `OnceAProcess`.

````diff
diff --git a/crates/data-avalanche/src/logging.rs b/crates/data-avalanche/src/logging.rs
index 1ba546e..22c5f89 100644
--- a/crates/data-avalanche/src/logging.rs
+++ b/crates/data-avalanche/src/logging.rs
@@ -3,17 +3,19 @@
 //! (D-M10.6). The log level filters the log alone: the traces' layer has a filter of its own,
 //! which passes the pipeline's spans while an endpoint is set and nothing otherwise.
 
+use std::sync::atomic::{AtomicBool, Ordering};
 use std::sync::{Arc, Mutex, OnceLock, PoisonError};
 
 use data_avalanche_config::{Log, LogFormat, Tracing};
 use data_avalanche_telemetry::{Traces, shown, trace_ids};
 use serde_json::Value;
 use tracing::dispatcher::WeakDispatch;
-use tracing::{Dispatch, Event, Level, Subscriber};
+use tracing::field::{Field, Visit};
+use tracing::{Dispatch, Event, Level, Metadata, Subscriber};
 use tracing_subscriber::filter::{FilterExt as _, LevelFilter, Targets, filter_fn};
 use tracing_subscriber::fmt::format::{Format as EventFormat, Json, Writer};
 use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields, MakeWriter};
-use tracing_subscriber::layer::SubscriberExt;
+use tracing_subscriber::layer::{Context, Filter, SubscriberExt};
 use tracing_subscriber::registry::LookupSpan;
 use tracing_subscriber::{EnvFilter, Layer, Registry, reload};
 
@@ -119,6 +121,51 @@ fn spans_kept<S>() -> impl tracing_subscriber::layer::Filter<S> {
     })
 }
 
+/// deltalake-core 1.1's warning that it raised its upload budget: it comes on every commit when
+/// a quarter of the memory limit is under four of its 100 MiB files (about 1.6Gi), and the log
+/// keeps the first of them (D-M17e.8). Its target and the start of its message.
+const ONCE: (&str, &str) = (
+    "deltalake_core::datafile::writer",
+    "target file size is large for the memory available",
+);
+
+/// [`ONCE`]'s warning written once a process, every other event as the level says.
+#[derive(Debug, Default)]
+struct OnceAProcess(AtomicBool);
+
+impl<S> Filter<S> for OnceAProcess {
+    fn enabled(&self, _: &Metadata<'_>, _: &Context<'_, S>) -> bool {
+        true
+    }
+
+    fn event_enabled(&self, event: &Event<'_>, _: &Context<'_, S>) -> bool {
+        if event.metadata().target() != ONCE.0 {
+            return true;
+        }
+        let mut message = Message::default();
+        event.record(&mut message);
+        !message.0.starts_with(ONCE.1) || !self.0.swap(true, Ordering::Relaxed)
+    }
+}
+
+/// An event's `message`, as text.
+#[derive(Default)]
+struct Message(String);
+
+impl Visit for Message {
+    fn record_str(&mut self, field: &Field, value: &str) {
+        if field.name() == "message" {
+            value.clone_into(&mut self.0);
+        }
+    }
+
+    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
+        if field.name() == "message" {
+            self.0 = format!("{value:?}");
+        }
+    }
+}
+
 /// The process's dispatch, once built: the JSON format reads a span's trace ids through it.
 /// Inside an event a scoped dispatch isn't the current one any more, so it is held, weakly.
 type Process = Arc<OnceLock<WeakDispatch>>;
@@ -167,7 +214,9 @@ where
     let traces = Arc::new(Traces::new(node));
     let (spans_filter, spans) = reload::Layer::new(Targets::new());
     let layers: Vec<Format> = vec![
-        Box::new(format_layer.with_filter(spans_kept().or(filter_layer))),
+        Box::new(
+            format_layer.with_filter(spans_kept().or(filter_layer).and(OnceAProcess::default())),
+        ),
         Box::new(traces.layer().with_filter(spans_filter)),
     ];
     let dispatch = Dispatch::new(tracing_subscriber::registry().with(layers));
````

- [ ] **Step 4: Run it to see it pass**

```bash
cargo test -p data-avalanche --lib logging
```

Expected: `test result: ok. 15 passed`.

- [ ] **Step 5: The docs**

````diff
diff --git a/deploy/helm/data-avalanche/README.md b/deploy/helm/data-avalanche/README.md
index 5de047b..c810924 100644
--- a/deploy/helm/data-avalanche/README.md
+++ b/deploy/helm/data-avalanche/README.md
@@ -145,8 +145,8 @@ test of three pipelines of four 200,000-row tables, a process held about 3 GiB w
 
 Keep the limit at 2Gi, the default, or more. delta-rs sets aside a quarter of the pod's memory
 limit for files still uploading, and at least 400 MiB (four of its 100 MiB target files). Under
-about 1.6Gi it raises the budget to that floor anyway and logs `target file size is large for the
-memory available` on every commit.
+about 1.6Gi it raises the budget to that floor anyway, on every commit, and warns `target file size
+is large for the memory available`, which a node logs once.
 
 Measured on the manual-test setup (`test-infra/manual/`: k3s, three pods, nine pipelines of four
 tables each, about 500 changes a second):
diff --git a/doc/v1.1/README.md b/doc/v1.1/README.md
index 75af773..2b42821 100644
--- a/doc/v1.1/README.md
+++ b/doc/v1.1/README.md
@@ -129,3 +129,7 @@ Collected as the milestones land, for the release's notes.
   the event's fields by name, then `target`, the spans and the trace ids; the level in lower case.
   A log query on `fields.message`, `fields.pipeline` or `"level":"INFO"` reads `message`,
   `pipeline` and `"level":"info"` instead. `compact` and `pretty` are unchanged.
+- **delta-rs's upload-budget warning, once a node** (M17e): under a memory limit of about 1.6Gi,
+  `target file size is large for the memory available` came on every commit (450 to 640 lines a
+  pod in 15 minutes at 1Gi); a node now logs the first, in every format and at every level that
+  shows warnings. delta-rs's other warnings are unchanged.
diff --git a/docs/src/content/docs/deployment/kubernetes.md b/docs/src/content/docs/deployment/kubernetes.md
index 4799d7a..eb5bcb3 100644
--- a/docs/src/content/docs/deployment/kubernetes.md
+++ b/docs/src/content/docs/deployment/kubernetes.md
@@ -87,8 +87,9 @@ test of three pipelines of four 200,000-row tables, a process held about 3 GiB w
 600 MiB with jemalloc.
 
 Keep the chart's 2Gi limit or more. delta-rs sets aside a quarter of the limit for files still
-uploading, at least 400 MiB; under about 1.6Gi it logs `target file size is large for the memory
-available` on every commit. On a test cluster with 200,000-row tables, pods at a 1Gi limit were
+uploading, at least 400 MiB; under about 1.6Gi it raises the budget to that floor on every commit
+and warns `target file size is large for the memory available`, which a node logs once. On a test
+cluster with 200,000-row tables, pods at a 1Gi limit were
 OOMKilled within about 15 minutes, and each kill moved its pipelines onto pods that then ran out
 in turn; with 20,000-row tables and 2Gi they held 250–370 MiB. With jemalloc and
 `merge_concurrency: auto`, pods at a 1Gi limit ran a day without a restart, at 150–390 MiB resident
````

- [ ] **Step 6: The gates**

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
```

Expected: all pass (measured: 1,909 passed, on M17d's `main`).

- [ ] **Step 7: Commit**

```bash
git add crates/data-avalanche/src/logging.rs docs/src/content/docs/deployment/kubernetes.md deploy/helm/data-avalanche/README.md doc/v1.1/README.md
git commit -m "fix(data-avalanche): delta-rs's upload-budget warning, once a node"
```

## After the last task

Pause for the whole-branch review (on request). Then push `feat/claude/m17e-log-format` and open
its PR against `main`, rebased on M17d's if that merged first (D-M17e.5). When it merges, M17e's
index row reads merged.

## Deviations during execution

Tasks 1–3 were executed as planned (the rebase on M17d is in Verification).

The whole-branch review found 0 Critical, 0 Important and 6 Minor. This wave fixed five:

- `OnceAProcess` passes every callsite, so it now says `Interest::always()` from
  `callsite_enabled` and the format layer keeps tracing's callsite caching.
- A test: a level that hides the budget warning drops it without spending the one line. The
  fix brief's check, that the test fails with the `.and(...)` operands swapped, didn't hold: it
  passes either way, because `Filtered` asks `event_enabled` only for what `enabled` let through
  (tracing-subscriber 0.3.23, `layer_filters/mod.rs`), whatever the operands' order. Task 3's
  Step 3 said `And` asked the level first; it now gives that reason. The test pins the behaviour,
  not the order.
- The plan's spec-patch commit is `2419dc2` (it read `8aa45b0`, from before the rebase).
- The index row names S-M17e.1 and reads Done, and the tracker's DA-SINK-13 and DA-SINK-14
  closing notes have their full stop.
- The site's log section says which lines carry `pipeline` (a line logged inside a pipeline's
  flush, chunk or schema-change span, or one that names its own `pipeline`).

Left: `correlated()` builds a string per key (polish).
