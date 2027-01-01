---
updated: 2027-01-01
domain: Architecture
tags: [code-review, architecture, performance, tests, operations, documentation]
---

# Full code and architecture review: data-avalanche 1.5.2

- **Date:** 2026-12-31, extended 2027-01-01 (the areas first left out, coverage,
  mutation sample, integration tests, real Debezium, a profile, specs against code)
- **Commit:** `b81b5cc` (`main`, 1.5.2)
- **Scope:** all workspace crates, tests, documentation, admin console, deployment files, GitHub workflows
- **Excluded on request:** formatting and standard clippy findings

## 1. Summary

The code base is in good condition. There is no `unsafe` code, the lease and fencing design is
careful, and the tests are far stronger than usual. Three findings give wrong data in normal operation,
each for a specific kind of table: a PostgreSQL primary key with `INCLUDE` columns (C-12),
unchanged TOASTed `hstore`, `uuid[]`, `bytea[]` or `jsonb[]` values read from Debezium's topics (C-13), and
unchanged large PostgreSQL values that the target doesn't have yet (C-23). The other serious findings sit in narrow windows: a process that stalls past its lease, a worker restarted under
the same lease, a binlog file past 4 GiB, a node short of memory, or a background task that panics.

Fix these first:

| # | Finding | Why first |
|---|---|---|
| [C-12](#c-12) | A primary key with `INCLUDE` columns gets the wrong identifier | Reproduced. Leaves stale rows in the mirror. The fix is one condition |
| [C-13](#c-13) | Some of Debezium's "unchanged" placeholders are stored as values | Reproduced end to end with Debezium 3.8. Overwrites good data without an error |
| [C-23](#c-23) | An unchanged large value can become NULL in the mirror | Reproduced with the default settings. Specified behaviour, but nothing reports it |
| [C-1](#c-1) | A former owner's checkpoint can overwrite the new owner's | Reproduced. Can force a full re-snapshot. The fix is small |
| [C-5](#c-5) | Default buffer limits are larger than the chart's memory limit | Reachable with the default configuration |
| [C-2](#c-2) | The pipeline controller can block on a full command channel | Lease loss and shutdown go unhandled meanwhile |
| [O-1](#o-1) | No alert fires for a pipeline that no node owns | A stopped pipeline goes unnoticed |
| [O-15](#o-15) | A node whose cluster task died stays live and ready | Reproduced end to end. Its pipelines run nowhere |
| [O-9](#o-9) | The release workflow uses mutable action tags and doesn't check CI | Supply-chain exposure in jobs that can publish |

### How to read this report

Each finding has an impact (**High**, **Medium**, **Low**) and a confidence level:

- **Reproduced** or **Measured**: I ran code that shows it.
- **Read**: it follows from the code I read. I didn't run it.
- **Plausible**: it depends on something I couldn't confirm. The finding says what.

The performance findings come from reading the code. I profiled one snapshot and one streaming run
afterwards, and the table at the start of section 3 says what each finding cost there.

Paths are relative to `crates/`, with the `data-avalanche-` prefix left out (`state/src/doc.rs` is
`crates/data-avalanche-state/src/doc.rs`), unless they start with `deploy/`, `docs/`, `ui/`,
`.github/` or `test-infra/`. The binary crate is written `data-avalanche/`. Snippets are sketches of
the change; none was compiled or tested.

### Counts

| Section | High | Medium | Low |
|---|---|---|---|
| [CRITICAL] | 5 | 4 | 14 |
| [PERFORMANCE] | 0 | 15 | 16 |
| [TESTS] | 0 | 3 | 7 |
| [ARCHITECTURE / IDIOMATIC], code | 0 | 5 | 13 |
| [ARCHITECTURE / IDIOMATIC], operations | 2 | 8 | 8 |
| [DOCUMENTATION] | 0 | 3 | 7 |
| **Total: 110** | 7 | 38 | 65 |

---

## 2. [CRITICAL] Bugs, races, deadlocks and panics

No undefined behaviour is possible from this workspace's own code: `unsafe_code = "forbid"` applies
everywhere, and a search found no `unsafe` block to audit.

<a id="c-1"></a>
### C-1. A former owner's checkpoint can overwrite the new owner's

**High. Reproduced at the state-store level.**
`state/src/pipeline.rs:214, 228`, `state/src/doc.rs:196`, `pipeline/src/writer.rs:332`

`save_slot` and `save_position` use `DocStore::modify` with a closure that ignores the stored
document. `modify` reloads and tries again after a conflict, up to 16 times. So the compare-and-swap
detects the race, and the retry then discards that result:

1. Node A passes `guard.may_commit()`, then stalls (a VM pause, `SIGSTOP`, a very slow request).
2. A's lease expires. Node B takes over and writes a newer checkpoint.
3. A wakes up. Its write conflicts, `modify` reloads B's document and writes A's older one over it.

The writer checks the guard before each call, but the retry is inside the call. I reproduced this
with the real `state` crate, an in-memory store and a wrapper that lets B write during A's first
attempt:

```text
new owner wrote   binlog:binlog.000009:900
old owner's CAS   conflict
old owner's CAS   landed
stored checkpoint binlog:binlog.000002:200
```

**Effect.** B's next checkpoint repairs the document, so the damage needs B to restart or hand off
before that, which is likeliest on a quiet pipeline. Then:

- **PostgreSQL:** the slot's confirmed position is past the stored one, so `source-pg/src/slot.rs:123`
  returns `Recreate(PositionLost)`: the slot is dropped and the tables are snapshotted again. With
  `require_existing` the start is refused instead, or the slot is adopted and re-snapshotted.
- **MySQL and MariaDB:** the changes are replayed. Mirror mode is idempotent and changelog mode has
  its guard, so this costs time only, while the binlogs still exist.

`save_table_snapshot` (`state/src/snapshot.rs:373`), `save_table_schema` (`tables.rs:158`) and
`save_dumps` (`tables.rs:241`) have the same form, and nothing rewrites those documents regularly.
`record_halt` and `clear_halt` merge instead of replacing, but a former owner can still apply them.

**Fix.** Check the guard inside the closure, after the load and before the conditional write. That is
enough: a write by B that came before the load means A's lease has already expired, and one that
comes after it makes A's write conflict and check again. The stored format doesn't change, which
matters because these documents use `deny_unknown_fields` and an older node would refuse a new field.

```diff
-pub async fn save_position(&self, doc: &PositionDoc) -> Result<Versioned<PositionDoc>, StateError> {
+pub async fn save_position(
+    &self,
+    doc: &PositionDoc,
+    may_write: impl Fn() -> bool + Send,
+) -> Result<Versioned<PositionDoc>, StateError> {
     self.docs
-        .modify(POSITION_KEY, |_: Option<PositionDoc>| Ok(doc.clone()))
+        .modify(POSITION_KEY, |_: Option<PositionDoc>| {
+            // After every load: a retry after a conflict must not outlive the lease.
+            if may_write() { Ok(doc.clone()) } else { Err(StateError::Fenced) }
+        })
         .await
 }
```

`save_status` (`state/src/lifecycle.rs:120`) already protects against this: it keeps a stored status
with a higher `owner_epoch`. The checkpoint, which matters more, has no such protection.

<a id="c-2"></a>
### C-2. The pipeline controller can block on a full command channel

**High. Read.** `cluster/src/controller.rs:985, 989, 1244, 1260`, `pipeline/src/worker.rs:110`

The controller awaits `control.send(..)` on a channel of 16 inside its main loop, with no timeout.
The worker doesn't read that channel while it retries its start-up phase, waits in `until_durable`,
or backs off in `re_query`. If 16 commands queue up during a long outage (flush requests or
reloads), the controller stops. It then doesn't handle lease loss, a stop, a hand-off or shutdown
until the worker reads again. The lease guard still blocks commits, so this is a liveness problem,
not a loss of data.

**Fix.** Pause and configuration are states, so only the newest value matters. A flush is a signal
that can be merged with others. None of them needs a queue:

```rust
pub struct WorkerHandle {
    pub wanted: watch::Sender<Wanted>, // { paused: bool, pipeline: Arc<Pipeline> }
    pub flush: Arc<Notify>,            // many requests, one flush
    pub drain: CancellationToken,
}
// In the controller: never waits.
w.handle.wanted.send_modify(|x| x.paused = true);
```

A smaller change is `try_send`, with the command kept and sent again on the next pass when the
channel is full.

<a id="c-3"></a>
### C-3. MySQL binlog positions wrap past 4 GiB

**Medium. Read; not reproduced against a server.** `source-mysql/src/binlog.rs:192-211`

The event header's `log_pos` is a `u32`. One transaction can push a binlog file past 4 GiB, because
a transaction is never split between files. MySQL's manual recommends keeping `max_binlog_cache_size`
at 4 GB for this reason, but the server doesn't enforce it
([MySQL bug 94487](https://bugs.mysql.com/bug.php?id=94487)). Past that point `event()` returns an
offset that jumps backwards, and so does `_seq`:

- Mirror: `supersede` (`pipeline/src/buffer.rs:639`) keeps the image with the higher `_seq`, so the
  **older** row wins and the newer one is dropped without an error.
- Changelog: events carry the wrong order.
- File-position mode: the checkpoint is wrong.

The window is narrow. Only the part of a transaction past 4 GiB is affected, and the default 1 GiB
`max_transaction_buffer_bytes` normally halts the pipeline first. It is reachable when
`max_transaction_batch_rows` is set, when that limit is raised, or when most of the transaction's
rows belong to tables that aren't tracked. I found no handling, test or documentation of it.

```diff
-        self.end = match log_pos {
-            0 => self.end + size,
-            set => u64::from(set),
-        };
+        let next = self.end + size;
+        self.end = match log_pos {
+            0 => next,
+            // The header holds the low 32 bits only: past 4 GiB our own count is the position.
+            set if next as u32 == set => next,
+            set => u64::from(set),
+        };
```

<a id="c-4"></a>
### C-4. A late upload can replace a committed change file

**Medium. Read.** `sink-object/src/layout.rs:29-52`, `cluster/src/controller.rs:1290`

A data file is named by append sequence and owner epoch. The doc comment on `data_key` already names
the risk: it matters "only if a session restarted under the same lease and accumulated a larger log
for the same sequence". That restart exists. `discard()` aborts the worker on a reload that needs a
restart, and the next worker runs with the same epoch. So does a drain that is cut off.

Aborting a task doesn't recall a PUT that the store has already received. If the old PUT finishes
after the new worker has committed the same sequence, the committed file is replaced by one with
different rows, and nothing reports it. The window is one request long.

**Fix.** Raise the lease's epoch before starting a worker after an abort. The reader rule already
keeps only the highest epoch of a sequence, so neither the file names nor the documented reader
contract changes:

```rust
// controller, after `discard` or a drain that timed out:
run = self.leases.raise_epoch(&run).await?; // a late file of the old worker now loses by name
```

`raise_epoch` is a name I made up. The controller already has a path that moves the lease above a
table's epoch after a fence, which may be reusable.

<a id="c-5"></a>
### C-5. Default buffer limits are larger than the chart's memory limit

**High. Read; no out-of-memory kill was provoked.**
`deploy/helm/data-avalanche/values.yaml:112`, `pipeline/src/session/snapshot.rs:853`,
`docs/src/content/docs/configuration/` (sink page, "Large transactions")

The chart limits a pod to 2 GiB. The defaults allow, for **each** pipeline:

- a 1 GiB open transaction (`max_transaction_buffer_bytes`)
- 512 MiB of committed changes (`flush.bytes`), with the Arrow batches built while the rows are
  still held
- 200,000 rows waiting for the writer (`buffer_capacity_rows`), counted in rows and not in bytes
- snapshot chunks bounded by `chunk_size` rows only (`buffer_bytes: u64::MAX`)

DataFusion's MERGE memory comes on top. Two busy pipelines, or one with wide rows, can exceed 2 GiB
before any limit applies. The kernel then kills the pod, its pipelines move to another node, and the
same input can kill that one too. The documentation says a transaction that is too big "halts the
pipeline rather than the process running out of memory", which these defaults don't guarantee.

**Fix.** Share one byte budget between a node's pipelines:

```rust
/// One per node: every pipeline takes its buffered bytes from here.
pub struct MemoryBudget { bytes: Arc<Semaphore> } // 1 permit = 64 KiB

let permit = budget.reserve(event_bytes).await; // back-pressure, not a halt
```

Until then, lower the defaults or raise the chart's limit, document the sizing rule, and count
`buffer_capacity` in bytes as well as in rows.

<a id="c-12"></a>
### C-12. A primary key with `INCLUDE` columns gets the wrong identifier

**High. Reproduced** against PostgreSQL 17. `source-pg/src/catalog.rs:441-458`

The catalog query lists every column of `pg_index.indkey`. For `PRIMARY KEY (id) INCLUDE (name)` that
array holds the key columns and then the included ones, and only `indnkeyatts` says where the key ends.
The query never reads it, so the identifier becomes `(id, name)`. With a `NOT NULL` included column:

- an `UPDATE` of `name` looks like a new key, so the old row stays in the mirror beside the new one. An
  upsert topic keeps the stale key
- the first `DELETE` carries only the real key, so the table halts with `NULL_IDENTIFIER` on `name`

A nullable included column halts the table at the start instead. The same list decides whether
`REPLICA IDENTITY USING INDEX` covers the identifier, so that check is wrong for such an index too.

**Fix.** Limit both subqueries to the key columns, and add a catalog test with an `INCLUDE` key:

```diff
                             JOIN pg_catalog.pg_attribute a
                               ON a.attrelid = i.indrelid AND a.attnum = k.attnum
+                           WHERE k.ord <= i.indnkeyatts
                            ORDER BY k.ord),
...
-                              WHERE k.coll <> a.attcollation) AS o
+                              WHERE k.ord <= i.indnkeyatts AND k.coll <> a.attcollation) AS o
```

Tables that already run with the wrong identifier need a new snapshot after the fix.

<a id="c-13"></a>
### C-13. Some of Debezium's "unchanged" placeholders are stored as values

**High. Reproduced end to end with Debezium Connect 3.8.** `codec/src/decode/connect.rs:391-406`

When PostgreSQL doesn't send an unchanged TOASTed value, Debezium writes a placeholder instead. The form
depends on the column's type. `unavailable` knows four forms. Debezium's
[`UnchangedToastedPlaceholder`](https://github.com/debezium/debezium/blob/main/debezium-connector-postgres/src/main/java/io/debezium/connector/postgresql/UnchangedToastedPlaceholder.java)
has more, and the decoder passes these on as data:

| Column | Placeholder Debezium sends | What `json_message` returns |
|---|---|---|
| `text` (known form) | the text | `Unchanged` |
| `hstore`, JSON and map modes | `{"__debezium_unavailable_value": "__debezium_unavailable_value"}` | `Json(…)` with that object |
| `uuid[]` | a list with the UUID `b68a35a7-17ad-35b3-af2a-ae46edb4545a` | `Array` with that UUID |
| `bytea[]` | a list with the placeholder's bytes | `Array` with those bytes |
| `jsonb[]` | a list with the placeholder text | `Array` with that text as JSON. Protobuf keeps the value |

**Effect.** With a Kafka source and a mirror sink, an update of any other column replaces the real value
with the placeholder. Nothing reports it. It needs a value large enough to be TOASTed and a replica
identity other than `FULL`.

**The test.** PostgreSQL 19, Debezium Connect 3.8, Kafka, the release build and a Delta mirror. 22 column
types, each with a value over 2 kB stored out of line, then an `UPDATE` of another column. I ran it with the
JSON, Avro and Protobuf converters, and with JSON and `hstore.handling.mode: map`:

| Result | Types |
|---|---|
| Value kept | `text`, `citext`, `jsonb`, `xml`, `bytea`, `text[]`, `varchar[]`, `int[]`, `bigint[]`, `date[]` |
| Placeholder stored as the value (this finding) | `hstore`, `uuid[]`, `bytea[]`; `jsonb[]` with JSON and Avro |
| NULL stored, because Debezium sends `null` (D-9) | `smallint[]`, `numeric[]`, `real[]`, `float8[]`, `boolean[]`, `timestamp[]`, `timestamptz[]`, `varbit` |

The same tables through this project's own PostgreSQL source kept all 22 values.

**Fix.** Add the missing forms, and extend `a_placeholder_is_unchanged` (`codec/tests/decode.rs:342`)
and the list in `doc/research/Type_Mapping.md:945`:

```diff
-        (Conv::Text | Conv::Json, Datum::String(s)) => s == UNAVAILABLE,
+        (Conv::Text, Datum::String(s)) => s == UNAVAILABLE,
+        // `hstore` as JSON text: an object of the placeholder alone.
+        (Conv::Json, Datum::String(s)) => s == UNAVAILABLE || s == UNAVAILABLE_HSTORE,
+        // `hstore` as a map.
+        (_, Datum::Map(pairs)) => matches!(pairs.as_slice(),
+            [(Datum::String(k), Datum::String(v))] if k == UNAVAILABLE && v == UNAVAILABLE),
         (Conv::Bytes, Datum::Bytes(b)) => b == UNAVAILABLE.as_bytes(),
         (Conv::Array(_), Datum::Array(items)) => match items.as_slice() {
-            [Datum::String(s)] => s == UNAVAILABLE,
+            // `UUID.nameUUIDFromBytes` of the placeholder, for `uuid[]`.
+            [Datum::String(s)] => s == UNAVAILABLE || s == UNAVAILABLE_UUID,
+            [Datum::Bytes(b)] => b == UNAVAILABLE.as_bytes(),
```

The diff leaves out `jsonb[]`: there the single element is JSON text, so that arm must compare with the
placeholder both bare and in JSON quotes. Give all three decoders the same test cases. An E2E run like the one
above would catch any form that Debezium adds later.

<a id="c-14"></a>
### C-14. A zero timer passes validation and panics

**Medium. Reproduced.** `pipeline/src/session.rs:176`, `cluster/src/reconciler.rs:533`,
`cluster/src/coordinator.rs:855`

`tokio::time::interval` panics on a zero period. These settings accept `0s` with no error or warning. I
loaded all three, and saw the second one panic in a running node. The heartbeat's panic follows from the
code:

| Setting | What happens |
|---|---|
| `source.postgres.heartbeat` | The worker panics in `timers`. The setting can be reloaded, so a reload can do this to a healthy pipeline. MySQL (V-121) and Kafka (V-167) have a range rule |
| `globals.cluster.lease_renewal_interval` | The reconciler and the coordinator both panic at start. See O-15 for what the node looks like then. V-073 checks only the upper limit |
| `globals.cluster.lease_duration` | Loads, and is then recorded in `globals.state` as a fixed field, so correcting the file isn't enough |

**Fix.** Give each one a minimum next to the existing rules. The rules are in the spec, so this needs a
spec change first.

```rust
if let Some((v, loc)) = val(ctx, &pg.heartbeat, &hb_at) && v < Duration::from_secs(1) {
    ctx.error("V-<new>", &hb_at, loc, "heartbeat must be at least 1s".to_owned());
}
```

<a id="c-23"></a>
### C-23. An unchanged value the target doesn't have becomes NULL, silently

**Medium. Reproduced.** `pipeline/src/buffer.rs:428-430`, `pipeline/src/session.rs:882`

With `toast_strategy: carry_forward` (the default) and `REPLICA IDENTITY DEFAULT` (PostgreSQL's default), an
update leaves out a large value that didn't change. If the target has no row under that key, there is nothing
to carry forward, and the sink writes NULL. I ran the release build into Delta and got this for both cases:

| Case | Source | Mirror |
|---|---|---|
| `snapshots.mode: never` (the default), then an update of a row that was there before the pipeline | `doc` has 9,600 characters | `doc` is NULL |
| An update that changes the primary key of a row the pipeline had already written in full | `doc` has 9,600 characters | `doc` is NULL |

`Data-Flow.md:319` describes the NULL, and says a metric counts it. The metric was never added (the comment in
`buffer.rs` says it "comes with a later milestone"), and nothing is logged. The user page
(`configuration/sources.md:95-97`) says only that the pipeline "keeps the value it wrote last".

**Fix.** Add the metric and one warning per table, and describe both cases on the page, with `re_query` or
`REPLICA IDENTITY FULL` as the way to avoid them. For the second case the value isn't lost: the target still has
the old row when the flush starts, so the writer could read it, or the session could use the `re_query` path for
changed keys alone.

### Correctness bugs with low impact

<a id="c-6"></a>
**C-6. A Kafka message timestamp can overflow. Low. Read.**
`source-kafka/src/stream.rs:396, 648, 696`. The producer sets the timestamp, and `m * 1000` on an
extreme `i64` panics in a debug build and wraps in a release build.

```diff
-h.timestamp_ms.map(|m| m * 1000)
+h.timestamp_ms.map(|m| m.saturating_mul(1000))
```

<a id="c-7"></a>
**C-7. `members()` can panic on a malformed column type. Low. Reproduced** with `a)b(c` ("byte range
starts at 4 but ends at 1"). `source-mysql/src/types.rs:142`. MySQL's own `COLUMN_TYPE` never looks
like this, so it is a robustness fix for a public function.

```diff
-    let inner = &column_type[start + 1..column_type.rfind(')').unwrap_or(column_type.len())];
+    let end = column_type.rfind(')').unwrap_or(column_type.len());
+    let Some(inner) = column_type.get(start + 1..end) else {
+        return vec![];
+    };
```

<a id="c-8"></a>
**C-8. A panicking orphan task blocks that removal on the node. Low. Read.**
`cluster/src/reconciler.rs:605`. The id leaves `orphaned` only when the task returns `Ok`, so after a
panic this node never takes the removal up again. Nothing is logged either.

```rust
let task = state.orphans.spawn(async move { orphan(doc, deps).await });
state.orphan_ids.insert(task.id(), id);
// ...
Some(ended) = state.orphans.join_next_with_id() => {
    let task = match &ended { Ok((t, ())) => *t, Err(e) => e.id() };
    if let Err(e) = &ended { tracing::error!("a removal ended abnormally: {e}"); }
    if let Some(id) = state.orphan_ids.remove(&task) { state.orphaned.remove(&id); }
}
```

<a id="c-9"></a>
**C-9. A panicking JWKS fetch stops all later fetches. Low. Read.** `api/src/auth.rs:848`.
`in_flight` is cleared only at the end of the spawned task. Treat a closed `watch` sender as "no
fetch in flight":

```rust
let busy = cache.in_flight.as_ref().is_some_and(|w| w.has_changed().is_ok()); // Err: sender gone
```

<a id="c-10"></a>
**C-10. A writer panic can look like a clean end. Low. Read.** `pipeline/src/session.rs:491`.
`finish()` reads writer events until the channel closes, and a panic closes it too. The function then
returns `Ok(end)` and logs nothing. The checkpoint isn't written, so no data is lost. Join the writer
and return an error if it panicked.

```rust
if let Err(e) = (&mut self.writer.0).await {
    return Err(WorkerError::Refused(format!("the writer ended abnormally: {e}")));
}
```

<a id="c-11"></a>
**C-11. The console's token refresh can spin. Low. Read.** `ui/src/lib/session.ts:101`. `setTimeout`
takes a signed 32-bit delay. A session that expires more than about 24.8 days ahead overflows it, so
the timer fires at once, again and again.

```diff
-    timer = setTimeout(() => void refresh(s), wait);
+    const MAX = 2 ** 31 - 1;
+    timer = setTimeout(() => (wait > MAX ? plan(s) : void refresh(s)), Math.min(wait, MAX));
```

<a id="c-15"></a>
**C-15. A short catalog outage halts a table as `UNSAFE_DDL`. Low. Read.**
`pipeline/src/schema_change.rs:183`. After `augment_attempts` transient failures the table halts, and
an operator must clear it, although nothing unsafe was seen. Stopping the worker with a transient error,
so that it restarts from its checkpoint, would need no operator.

<a id="c-16"></a>
**C-16. A refusal from the schema registry is remembered until the worker restarts. Low. Read.**
`source-kafka/src/kafka_decoder.rs:127-149`. The comment is right that an id's schema never changes, but
the cache also keeps 401, 403 and 404 answers, which an operator can fix. Cache parse failures only:

```diff
-            Err(e) => return Err(self.refused(id, registry_failure(e))),
+            Err(e) => return Err(registry_failure(e)), // access can be granted later
```

<a id="c-17"></a>
**C-17. A message can ask for gigabytes through a decimal's scale. Low. Read.**
`codec/src/decode/connect.rs:615-622`. `VariableScaleDecimal` carries its scale in the message, and
`"0".repeat(scale)` follows it up to 2³¹. Refuse a scale outside PostgreSQL's range (−1000 to 16383)
before building the text.

<a id="c-18"></a>
**C-18. A Kafka message can be keyed by the placeholder. Low. Plausible.** `codec/src/debezium.rs:537-555`.
When a key column is an unchanged TOASTed value and there is no before-image, the code notes that the key
isn't known but still writes the message with the placeholder in it. It needs a key column larger than
about 2 kB, which a B-tree index mostly rules out. Halting the table would be safer.

<a id="c-19"></a>
**C-19. The PostgreSQL catalog is read in three queries without one snapshot. Low. Read.**
`source-pg/src/catalog.rs`, `describe`. DDL that commits between them gives a mix of old and new tables,
columns and indexes. Run them in one `REPEATABLE READ` read-only transaction.

<a id="c-20"></a>
**C-20. A template can split a name inside a character. Low. Plausible.** `config/src/template.rs`, `fill`.
`split_at` panics off a character boundary. Kafka's own topic names are ASCII, so I see no way to reach
it today. Use `split_at_checked`.

<a id="c-21"></a>
**C-21. Console lists can show older data. Low. Read.** `ui/src/model/model.svelte.ts` (`events`, `lag`)
and the pipeline, job, table and node pages. A list read replaces events that arrived on the live stream
while it ran, and when two reads overlap, the older answer can win. `EventsPage` handles both with a
counter (`#reads`). Use the same pattern everywhere:

```ts
const mine = ++this.#reads;
const rows = await readEvents();
if (mine === this.#reads) this.events = merge(rows, this.fresh);
```

<a id="c-22"></a>
**C-22. A nested `float32` gets false digits. Low. Reproduced.** `codec/src/decode/connect.rs:634`. In a
map or struct from a Kafka source, `1.1` becomes `1.100000023841858`. `json_text` (line 236) avoids this
for lists and says why. Use the same conversion in `to_json`:

```diff
-        (Datum::Float32(f), _) => float_json(f64::from(f)),
+        // The f32's own shortest digits, as `json_text` writes them.
+        (Datum::Float32(f), _) => float_json(f.to_string().parse().unwrap_or(f64::from(f))),
```

---

## 3. [PERFORMANCE]

P-1 to P-30 were found by reading. I then profiled two runs, which change the priorities: **waiting for
commits limits throughput, not the per-row work.**

**The setup.** PostgreSQL 19 to a Delta mirror on RustFS, all on one laptop (6 cores, 12 threads), with an
optimised build without link-time optimisation. The tables have 10 columns, one of them `jsonb`. Each run was done once, and the times
are accurate to about 2 s.

| Run | Rows | Rate | CPU used | Time in Delta commits |
|---|---|---|---|---|
| Snapshot, one table, default chunks of 10,000 | 2,000,000 in about 57 s | 35,000 rows/s | 1.2 cores | 196 commits, 54 s in total |
| The same with `chunk_size: 100000` | 2,000,000 in about 48 s | 42,000 rows/s | 0.9 cores | 20 commits, 27 s in total |
| Streaming a backlog of inserts into 10 tables, 1,000 rows per transaction | 1,000,000 in about 22 s | 46,000 rows/s | 1.2 cores | 96 commits, 17 s in total |

Share of the busy CPU samples (functions that call each other overlap, so the rows don't add up):

| Finding | Snapshot | Streaming |
|---|---|---|
| P-12, building Arrow batches on the event loop | 11% | 10% |
| P-4, `conform_row` | 3% | 10% |
| P-5, measuring values (all types, not only JSON) | 6% | 8% |
| P-2 and P-20, copying rows with their column names | 7% | under 1% |
| P-1, summing the buffer totals, with 10 tables | under 1% | 1% |
| P-17, checking keys again | 1% | 1% |
| P-10, publishing progress | under 1% | under 1% |
| P-3, cloning `TableRef` | not seen | not seen |

So start with P-16 and P-31. P-12, P-4 and P-5 are worth doing for the CPU cost. P-1 grows with the number of tables,
and I tested 10. P-3 and P-10 can wait. The MySQL and Kafka sources weren't profiled, so P-6, P-7 and P-8 are still
unmeasured.

### Per row or per event

**P-1. Buffer totals are summed again for every event. Medium.**
`pipeline/src/accumulator.rs:339, 352, 497-516`. `apply()` adds up `open_bytes` over all tables,
sometimes twice, and `due()` adds up rows and bytes again after each event. With 500 tables, that is
over a thousand additions per change. Keep running totals:

```diff
-        let open_bytes: usize = self.tables.values().map(Buffer::open_bytes).sum();
+        let open_bytes = self.totals.open_bytes;
         ...
-        if let Err(e) = buffer.apply(event) {
+        let before = buffer.open_bytes();
+        let applied = buffer.apply(event);
+        self.totals.open_bytes = self.totals.open_bytes - before + buffer.open_bytes();
+        if let Err(e) = applied {
```

**P-2. A row carries its column names. Medium.** `core/src/value.rs:189`. `Row` is
`Vec<(String, ColumnValue)>`, so each value of each row allocates a copy of its column's name
(`source-pg/src/stream.rs:516`). `conform_row` then looks every name up with a linear scan, which is
quadratic in the number of columns. `project()` in `source-kafka/src/stream.rs:1086` does the same.
This is the largest structural gain available on the hot path. As a first step that changes little:

```diff
-pub struct Row(pub Vec<(String, ColumnValue)>);
+pub struct Row(pub Vec<(Arc<str>, ColumnValue)>);
```

The full version makes rows positional, against a column list shared by the relation:

```rust
pub struct Row { columns: Arc<[Arc<str>]>, values: Vec<ColumnValue> }
```

**P-3. `TableRef` is cloned for every row. Medium.** `source-pg/src/stream.rs:544`,
`source-mysql/src/stream.rs:1643`. That is two `String` allocations per change. Use `Arc<TableRef>`
in `CdcEvent`, or `Arc<str>` for its two fields.

**P-4. `conform_row` clones every value of an event that is already owned. Medium.**
`pipeline/src/buffer.rs:160-187`. Every text, JSON and bytes value is copied once more. `apply` takes
`&CdcEvent` only so that the caller can retry after `SplitRequired`. Check for the split first, then
move the event:

```diff
-            match self.acc.apply(e, now) {
-                Err(AccumulatorError::SplitRequired) => self.split()?,
-                r => break self.absorb(r)?,
-            }
+        if self.acc.split_required() {
+            self.split()?;
+        }
+        let applied = self.acc.apply(event, now); // by value
+        self.absorb(applied)?;
```

**P-5. JSON values are serialized just to measure them. Medium.** `core/src/value.rs:196`.
`j.to_string().len()` builds the whole text. It runs when a row is stored, when it is replaced and
when it is committed, and then the value is serialized again for Arrow. Count without allocating, or
store the size with the row:

```rust
struct Count(usize);
impl std::io::Write for Count {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> { self.0 += b.len(); Ok(b.len()) }
    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}
ColumnValue::Json(j) => {
    let mut n = Count(0);
    let _ = serde_json::to_writer(&mut n, j);
    n.0
}
```

**P-6. The Kafka source clones every partition's offset for every message. Medium.**
`source-kafka/src/stream.rs:434, 479`. Each message is its own transaction, so its commit position is
a clone of the whole `KafkaOffsets` map. The cost grows with topics × partitions. A mutex is also
taken per message to report progress. Use a persistent map or `Arc` with copy-on-write, or combine
messages that are already fetched into one transaction boundary.

**P-7. The MySQL source formats its GTID set for every binlog event. Medium.**
`source-mysql/src/stream.rs:1675`. The text is used only in the error branch.

```diff
-            let at = self.position.to_tagged();
             let ev = match self.events.next().await {
                 Some(Ok(ev)) => ev,
                 Some(Err(e)) => {
+                    let at = self.position.to_tagged();
```

**P-8. The MySQL source makes further copies. Medium.** `source-mysql/src/stream.rs`.
- Lines 1120, 1142, 1160: the GTID set, once or more per transaction.
- Line 1565: the whole `Tracked` entry (columns, decode plan, enum members) per rows event.
- Line 1560: the table map per rows event.
- Line 1641: the transaction's identity per row.

Take the position out instead of cloning it, and hold the shared parts in `Arc`:

```diff
-        let tracked = self.tables.get(&table).cloned().expect("tracked");
+        let tracked = Arc::clone(self.tables.get(&table).expect("tracked")); // HashMap<_, Arc<Tracked>>
```

**P-9. `re_query` finds duplicate keys with a linear search. Low.** `pipeline/src/session.rs:894`. A
transaction that updates 100,000 rows with unchanged TOAST values compares keys about 5 billion
times. The key type needs a hash, such as the `Key` type `buffer.rs` already uses.

```diff
-        let keys = self.requery.entry(e.table.clone()).or_default();
-        if !keys.contains(&key) {
-            keys.push(key);
-        }
+        self.requery.entry(e.table.clone()).or_default().insert(key); // IndexSet keeps the order
```

**P-10. Progress is published at every transaction boundary. Low.** `pipeline/src/session.rs:1308`.
Each one clones the frontier, reads the clock and writes to the watch channel. For many small
transactions, publish at most every 100 ms and always before going idle.

**P-11. The Kafka JSON encoder starts from an empty buffer for each message. Low.**
`codec/src/debezium_json.rs:133`. With schemas on, the schema text is also copied into every message,
which the format requires. Reserve the space once:

```diff
-    let mut out = Vec::new();
+    let mut out = Vec::with_capacity(if schemas { schema.len() + 512 } else { 512 });
```

### Per flush or commit

**P-12. Arrow batches are built on the session's event loop. Medium.** `pipeline/src/session.rs:1390`
→ `accumulator.take` → `batch::build`. Up to 512 MiB of rows is converted synchronously. During that
time the session doesn't read its source, answer commands or report progress, and one runtime thread
is occupied. Move the conversion into the writer task, on a blocking thread:

```rust
let changes = tokio::task::spawn_blocking(move || taken.into_changes()).await?;
```

**P-13. One runtime serves everything. Medium.** `data-avalanche/src/main.rs:15`. MERGE execution,
Arrow and Parquet encoding, the lease renewer, gossip and the API share the same worker threads. A
long synchronous section can delay a lease renewal. The chart sets no CPU limit, so threads follow
the node's cores. Under a limit of one CPU I would expect a single worker thread, where this matters
most. Give the coordination plane its own small runtime:

```rust
let coordination = tokio::runtime::Builder::new_multi_thread()
    .worker_threads(1).thread_name("coordination").enable_all().build()?;
coordination.spawn(lease_renewer);
coordination.spawn(gossip);
```

**P-14. Change files are encoded on an async thread, then copied. Medium.**
`sink-object/src/sink.rs:396-414, 516`. Parquet, zstd and gzip run synchronously in `append`. Each
encoded file is then deep-copied before its upload, because `files` holds `Vec<u8>`. Everything is
encoded again if the marker's compare-and-swap is lost. `Bytes` makes the clone free:

```diff
-    ) -> Result<Vec<(String, Vec<u8>)>, SinkError> {
+    ) -> Result<Vec<(String, Bytes)>, SinkError> {
...
-                Ok((key, bytes))
+                Ok((key, Bytes::from(bytes)))
...
-    pub(crate) async fn put(&self, key: &str, bytes: Vec<u8>) -> Result<(), SinkError> {
+    pub(crate) async fn put(&self, key: &str, bytes: Bytes) -> Result<(), SinkError> {
-        let bytes = Bytes::from(bytes);
```

**P-15. Files and multipart parts are uploaded one at a time. Low.**
`sink-object/src/sink.rs:300, 516`. A backfill that spans many days writes one file per day, in
sequence.

```rust
futures_util::stream::iter(files.iter().cloned())
    .map(|(key, bytes)| async move { self.put(&key, bytes).await })
    .buffer_unordered(4)
    .try_collect::<()>()
    .await?;
```

**P-16. A flush commits its tables one after another. Medium.** `pipeline/src/writer.rs:170`. This is
documented behaviour, listed here because it bounds the replication lag: with 50 tables at 2 s per
MERGE, a flush takes at least 100 s. Each commit is atomic per table and the checkpoint is written
after all of them, so bounded parallelism looks compatible with the design. It would multiply the
MERGE memory, so it needs C-5 first. *Measured:* in the streaming run each commit took about 0.18 s,
and the ten tables of a flush took them in turn, which adds up to 17 s of a 22 s run.

**P-17. Key uniqueness is checked again on every commit. Low.** `core/src/change_set.rs:220-257`.
`check_keys` converts every key and puts it in a `HashSet`, although the collapse step already keeps
its rows in a map by key. Keep the cheap checks, and run the full one in debug builds and tests:

```diff
-        self.check_keys().map_err(err)
+        if cfg!(debug_assertions) { self.check_keys().map_err(err)?; }
+        Ok(())
```

The full check also rejects a NULL in a key column. Keep that part in release builds.

**P-18. The Kafka sink encodes a whole append before it sends anything. Low.** `sink-kafka/src/sink.rs`.
Memory holds the Arrow data and every encoded message together. Encode and send in chunks inside the
same transaction.

### Start-up, snapshots and the rest

**P-19. Start-up reads and creates tables one at a time. Medium.**
`pipeline/src/worker.rs:453, 1001, 1002, 1237, 1604, 1693`. `table_state`, `table_snapshot` and
`ensure_table` each take at least one round trip per table. With 500 tables and 50 ms per call, three
serial passes take 75 s, and every failover pays for them.

```rust
let states: HashMap<_, _> = stream::iter(&tables)
    .map(|t| async move { Ok::<_, WorkerError>((t.clone(), sink.table_state(t).await?)) })
    .buffer_unordered(16)
    .try_collect()
    .await?;
```

**P-20. Each snapshot row is cloned although the chunk is owned. Low.**
`pipeline/src/session/snapshot.rs:659`.

```diff
+        let read = chunk.rows.len() as u64;
-        for row in chunk.rows.iter().cloned() {
+        for row in std::mem::take(&mut chunk.rows) {
```

**P-21. PostgreSQL's catalog is read again for every snapshot chunk. Low.**
`source-pg/src/snapshot.rs:493`. `read_plan` detects a schema change between chunks, so it can't
simply be removed. Reading it inside the chunk's transaction, in the same round trip, keeps the check.

**P-22. The snapshot reconciler removes from the middle of a `Vec`. Low.**
`pipeline/src/reconcile.rs:125`. `log.remove(i)` is O(n), and each key is stored twice. Mark entries
as removed and compact the log now and then, or use a `BTreeMap` by sequence.

**P-23. The registry client copies the schema text to look it up. Low.** `kafka/src/registry.rs:317`.
Use a hash of the text as the cache key, or a map from subject and kind to `(Arc<str>, id)`.

**P-24. Synchronous librdkafka calls run on an async thread. Low.** `source-kafka/src/consumer.rs`.
This concerns `position`, `pause`, `resume` and `assign`. They are normally short. Topic discovery
also delays `next()` for one metadata read per heartbeat.

**P-25. Redundant clones and one large future. Low.** Reported by clippy's stricter lints:
`codec/src/parquet_file.rs:26`, `sink-object/src/sink.rs:704`, `sink-kafka/src/sink.rs:1162`, and a
19,720-byte future at `cluster/src/reconciler.rs:481` that `Box::pin` would move to the heap.

### The API and the newly read code

**P-26. The cluster page reads leases one at a time. Medium.** `api/src/cluster.rs:104-128`.
`/v1/cluster/status` waits for each pipeline's lease before it asks for the next, and one failed read
turns the whole answer into a 503. `nodes.rs:106` explains why this is too slow and reads 16 at a time.
Three console pages poll this endpoint every 5 s with a 5 s limit, without waiting for the previous call
and also in a hidden tab. At 30 ms per read, about 165 pipelines reach that limit (an estimate).

```diff
-    for id in ids {
-        let lease = match node.leases.observe(id).await {
+    let leases = futures_util::stream::iter(ids)
+        .map(|id| async move { (id, node.leases.observe(id).await) })
+        .buffered(READ_AT_ONCE)
+        .collect::<Vec<_>>()
+        .await;
+    for (id, lease) in leases {
+        let lease = match lease { // on `Err`, report it in this pipeline's entry
```

**P-27. Every Protobuf decimal looks its scale up again. Low.** `codec/src/decode/protobuf.rs:690`.
`params(f)` searches the descriptor pool and builds a `Vec<(String, String)>` for each cell. The Connect
schema is built once per schema and already holds the scale. Pass it in.

**P-28. Small repeated costs in the Kafka codecs. Low.** `minified_json` parses JSON that was already
parsed. The Avro writer copies text and byte cells. The Protobuf body is copied into its frame.
`KafkaDecoder::options` takes a mutex and hashes a topic name for each message.

**P-29. A reload reads files on an async thread. Low.** `config/src/load.rs`, `material.rs`. The files
are small. Use `spawn_blocking`, because a mounted secret can sit on a slow file system.

**P-30. `/v1/history?table=*` has no size limit. Low.** `api/src/history.rs`. The answer holds up to 1,440
points for each table, so its size grows with the number of tables. Limit the tables or the points.

**P-31. Every snapshot chunk is its own commit. Medium. Measured.**
`pipeline/src/session/snapshot.rs:796-890`. `emit_snapshot` flushes after each chunk, so 2,000,000 rows became 196
Delta commits of about 0.27 s, and at least 196 small files that later MERGEs and readers must open. With chunks of 100,000 rows the same copy
took about 15% less time, with a tenth of the commits. Peak memory rose from about 340 MB to 550 MB. Reading and committing overlap only in
part: in that run the reads took 23 s and the commits 27 s of about 48 s. Collect several chunks into one flush, up to
`flush.rows` or `flush.bytes`, and keep a read ahead of the writer. Until then, describe the effect of `chunk_size`
next to its default on the snapshots page. The cursor is saved with the flush, so a restart would repeat more rows.

---

## 4. [TESTS]

### What is good

- 2,739 test functions, none marked `#[ignore]`. The ones I read assert exact results, not just that
  something succeeded.
- Property tests cover the collapse logic, positions and sinks.
- E2E tests crash the process at each phase boundary. Others use `SIGSTOP`, network partitions,
  rolling restarts and failover.
- 163 uses of tokio's paused clock keep timing tests fast and deterministic.
- The lease protocol is tested against real cloud stores.
- Every alert has at least two references in the rule tests, and every configuration example in the
  documentation is validated.

### Findings

**T-1. The narrow windows from section 2 have no tests. Medium.** I found none for:
- a stale checkpoint after a conflict (C-1): `state/tests/races.rs` tests races, but not this one
- a full control channel (C-2)
- binlog offsets past 4 GiB (C-3)
- an aborted upload that lands late under the **same** epoch (C-4). The tests for a late upload cover
  an older epoch
- a primary key with `INCLUDE` columns (C-12)
- Debezium's placeholder for `hstore`, `uuid[]` and `bytea[]` (C-13)
- zero timers (C-14), and a cluster task that dies (O-15)

C-1 and C-3 fit in small unit tests:

```rust
#[test]
fn an_offset_past_4_gib_keeps_counting() {
    let mut o = Offsets::at("binlog.000001", u64::from(u32::MAX) - 10); // use the real constructor
    assert_eq!(o.event(89, 100).unwrap(), (1 << 32) + 89);
}
```

**T-2. No fuzz targets. Medium.** The pgoutput, binlog, DDL, Avro, Protobuf and Debezium JSON decoders
read bytes from outside. Some have property tests. Add `cargo-fuzz` targets for them and run each for
a few minutes in `weekly.yml`:

```rust
fuzz_target!(|data: &[u8]| { let _ = pgoutput::decode(&Bytes::copy_from_slice(data)); });
```

**T-3. Coverage isn't measured in CI. Medium.** No workflow runs `cargo llvm-cov`. I measured two runs. The
plain `cargo test --workspace`, which uses no servers, executes **82.4% of production lines** (41,662 of
50,557, inline test modules excluded). With the integration tests against local servers it is **92.3%**
(46,665):

| Crates | Without servers | With servers |
|---|---|---|
| `telemetry`, `kafka`, `config`, `state` | 96–98% | 96–98% |
| `pipeline`, `api`, `sink-delta`, `storage`, `sink-object`, `core` | 92–95% | 93–95% |
| `source-pg` | 46% | 94% |
| `source-kafka` | 56% | 93% |
| `sink-kafka` | 28% | 90% |
| `cluster`, `codec`, `xtask` | 86–90% | 86–90% |
| `source-mysql` | 53% | 89% |
| `data-avalanche` (the binary) | 63% | 63% |

So the code that talks to servers is well covered. Two gaps in the table come from what I ran: the binary is
exercised by the E2E suite, which I didn't run, and I used MySQL 9.7 only, while CI also runs the MySQL source's tests on
other targets. The largest uncovered parts of `source-mysql` are for those (`roll_back` and `innodb_binlog`, both for
MariaDB). Branch coverage needs a nightly compiler and wasn't measured.

These parts need no server and are still not executed:

- `codec/src/decode/connect.rs`: `to_json` for maps, nested lists and most value types (where C-22 hides),
  and most types in `text_of`, which serves `column_type_overrides: string`. A table of cases would cover
  both.
- `cluster/src/controller.rs:1587-1630`: the paths that decide **not** to tear a removed pipeline down when
  its tombstone is gone or can't be read. They protect a replication slot from deletion.
- `core/src/append.rs:62-75`: the checks that a change log has the table's column types.
- `cluster/src/history.rs:376-438` (the chart sampler) and `cluster/src/advertised.rs:65-82`.

`cargo-llvm-cov` 0.6.16 reported 42% here. It doesn't search the build directory layout of this Cargo
version and silently leaves out most test binaries. I passed the binaries to `llvm-cov` myself. Before
adding a CI job, check that the version it installs handles this, for example by looking at
`pipeline/src/worker.rs`, which should be near 94%.

**T-4. Some source and sink combinations have thin E2E coverage. Low.** The matrix is reasonable:

| Area | Covered per PR | Thinner or not seen |
|---|---|---|
| Sources | PostgreSQL 19, MySQL 9.7 (GTID and file), MariaDB 12.3, Kafka | Older servers run weekly |
| Delta | Mirror, the deepest coverage | Kafka source → Delta changelog |
| Change files | JSON lines, plain and gzip | Parquet, Avro, CBOR and CSV run only in sink and codec tests |
| Kafka sink | JSON, Avro | Protobuf didn't appear in the E2E names |
| Real clouds | 5 scenarios on S3, GCS and Azure | Everything else runs on emulators |

Parquet is probably the encoding most users will pick, so it deserves an E2E run first:

```diff
-            object_store: Some("encoding: jsonl, compression: gzip"),
+            object_store: Some(encoding), // run the scenario for jsonl+gzip and for parquet
```

**T-5. A skipped scenario counts as passed. Low.** E2E tests for another source return early, so the
run shows them as `ok`. A test disabled by mistake would look the same. Print a count of skipped
scenarios, and fail when a job runs fewer than it expects.

**T-6. Fixed waits. Low.** `crates/*/tests` has 71 `sleep(` calls. Some are poll intervals. Others are
plain waits, such as the 2 s in `a_kill_under_load_loses_nothing`. Prefer waiting for a condition with
a deadline.

**T-7. No E2E test runs two released versions together. Low.** The upgrade guide promises that some
versions can run side by side. Unit tests cover documents written by older versions, but I found no
test that rolls a cluster from the previous release to the current one.

**T-8. The Delta conformance test checks its model only by row count. Low.**
`sink-delta/tests/sink/conformance.rs` compares Delta's contents with a reference sink in memory, which is
good. It compares both with the expected database only by the number of rows, and uses one epoch with no
restart. An error that both sinks share would pass. `pipeline/tests/collapse_properties.rs` covers the
values before they reach the sink. Compare the contents with the model, and add a case with a crash and a
new epoch.

**T-9. MySQL's generated and invisible columns have no tests. Low.** I found none for a generated column,
an `INVISIBLE` column or a generated invisible primary key (`sql_generate_invisible_primary_key`).

**T-10. Some safety checks can be broken without a test failing. Low.** I changed the code of critical files
in 211 small ways (`cargo mutants`, a sample) and ran the tests that need no server. 44 changes didn't
compile. Of the other 167, tests caught 144 (86%). For `core` I also ran the tests of the crates that use
it, apart from `sink-delta` and `sink-kafka`. The 23 survivors fall into these groups:

| Place | What no test notices |
|---|---|
| `core/src/append.rs:43, 68` | The check that a change set or log has the table's column **types** can be removed. `check_set_columns` has only the Kafka sink as a caller. The in-memory test sink has its own copy of this check (`testkit/src/memory_sink.rs:76-93`), and the tests run that copy |
| `core/src/append.rs:119` | Looking up a column added earlier in the same change |
| `core/src/change_log.rs:211-270` | Five parts of `TableChangeLog::validate`: too few columns, a mask of the wrong type or nullable, different masks in two batches, an open transaction that isn't last |
| `pipeline/src/buffer.rs:124` | A list whose element type differs from its column's |
| `pipeline/src/buffer.rs:176` | An unchanged TOASTed value in a **before**-image becoming NULL |
| `state/src/doc.rs:203-219` | The limit of 16 attempts in `modify`, and that only a lost race is tried again. This is the loop behind C-1 |
| `sink-object/src/sink.rs:42, 53`, `config.rs:55` | The multipart threshold, the sequence in a file name when facts are counted, and parsing the compression name |

One unit test with a table of bad inputs would cover `validate`, and another would cover `check_columns`. The
test sink should call the functions in `core` instead of its copy.
---

## 5. [ARCHITECTURE / IDIOMATIC]

### 5.1 Code

**A-1. `phase_0` is about 1,190 lines long. Medium.** `pipeline/src/worker.rs:660-1847`. It reads
facts, decides and writes state, with about 40 local variables alive throughout. It is hard to review
and can only be tested as a whole. Split it along those three lines. `decide.rs` already has this
form:

```rust
let facts = StartFacts::read(&core).await?;  // I/O only
let plan = StartPlan::decide(&facts)?;       // pure, tested with tables of cases
plan.apply(&mut core).await?;                // I/O only, each step idempotent
```

**A-2. `CdcEvent` allows invalid states. Medium.** `core/src/event.rs:179`. `op`, `before` and `after`
are independent, so `validate()` checks them at run time, and `buffer.rs:384, 392` and
`log_buffer.rs:111` rely on `expect` and `unreachable!`. An enum removes the check and the panics:

```rust
pub enum RowChange {
    Insert { after: Row },
    Update { before: Option<Row>, after: Row },
    Delete { before: Row },
    Snapshot { row: Row },
}
```

`TableChangeSet` and `TableChangeLog` have a similar problem: `snapshot`, `reposition` and `truncate`
are separate flags that depend on each other.

**A-3. Three sinks copy the same argument checks. Medium.** `sink-delta/src/sink.rs:579-624`,
`sink-object/src/sink.rs:859-884`, `sink-kafka/src/sink.rs:1369-1381, 1447-1472`. These checks protect
exactly-once delivery, and a fourth sink could forget one. Move them to `core`:

```rust
impl CommitMarker {
    pub fn check_log(&self, log: &TableChangeLog, pipeline: &str) -> Result<(), SinkError> { /* … */ }
    pub fn check_set(&self, cs: &TableChangeSet, pipeline: &str) -> Result<(), SinkError> { /* … */ }
}
```

**A-4. Errors are classified by their text. Medium.** `sink-delta/src/error.rs:19, 27` looks for
"Resources exhausted" and "failed validation check". Its comments explain that delta-rs passes these
on as text. An upgrade that rewords a message would turn a permanent error into endless retries.
Make sure a test provokes each real error, so an upgrade can't break this unnoticed. PostgreSQL's
case is avoidable: `source-pg/src/snapshot.rs:413, 429` reads the SQLSTATE back out of a message this
project formatted. Carry it in the error:

```diff
-    Permanent(String),
+    Permanent { message: String, code: Option<SqlState> },
```

**A-5. Row values appear in halt reasons and errors. Medium (privacy).**
`source-pg/src/value.rs:83`, `pipeline/src/buffer.rs:136`, `sink-delta/src/write.rs:112`,
`source-kafka/src/stream.rs:1109`, `codec/src/decode/connect.rs:408`, `codec/src/debezium_avro.rs:403`,
`codec/src/debezium_protobuf.rs:487`, and the MySQL value errors. The text reaches the state documents,
the API, the console and the logs. It can hold personal data, and its length isn't limited. Name the
type and size instead of the value, or shorten it and make the full value opt-in:

```diff
-        (v, t, _) => Err(Misfit::Type(format!("a value {v:?} doesn't fit the column type {t:?}"))),
+        (v, t, _) => Err(Misfit::Type(format!(
+            "a value of type {} ({} bytes) doesn't fit the column type {t:?}", v.kind(), v.bytes()
+        ))),
```

**A-6. The calendar algorithm exists twice. Low.** `core/src/value.rs:133` and
`source-pg/src/value.rs:225-258`. Delete the PostgreSQL copy and use `core`'s.

**A-7. Test helpers are in the production API. Low.** `DeltaSink::content` and `events`
(`sink-delta/src/sink.rs:192, 204`), `TableHandle::content` and `events` (`table.rs:488-593`). I found
no production caller. Put them behind a `test-util` feature.

**A-8. Poisoned mutexes are handled in two ways. Low.** `kafka/src/registry.rs` and
`state/src/charts.rs` use `expect`, so one panic breaks every later call. Elsewhere the code uses
`PoisonError::into_inner`. Both of these hold caches or samples, where recovering is safe:

```diff
-self.ids.lock().expect("not poisoned")
+self.ids.lock().unwrap_or_else(PoisonError::into_inner)
```

**A-9. The registry client reads answers of any size. Low.** `kafka/src/registry.rs:540`. The OAuth2
and peer clients have a limit. Use the same helper here.

**A-10. A reload holds a mutex across storage calls. Low.** `cluster/src/coordinator.rs:366-481`.
`generation()`, `config()` and `restart_pending()` wait for it, so a slow store slows the API during a
reload. Publish the running state in a `watch` or an `ArcSwap`, and keep the mutex only to serialize
reloads. The `fingerprints` map there has no size limit, while `masked` has one.

**A-11. The controller's poll waits for several storage reads. Low.** `cluster/src/controller.rs`,
`Event::Poll`. Lease loss is handled only after they finish. The guard still blocks commits. Run the
reads in a task and take the result as an event.

**A-12. The chart sampler writes to storage in its sampling loop. Low.** `cluster/src/history.rs`,
`sample_history`. A slow store delays or skips samples. Send the samples to a writer task.

**A-13. Blocking file system call in async code. Low.** `sink-delta/src/table.rs:105`. Local `file://`
tables only.

```diff
-            std::fs::create_dir_all(&path)
+            tokio::fs::create_dir_all(&path).await
```

**A-14. A dependency will stop compiling. Low.** The compiler warns that a future Rust version will
reject `proc-macro-error2 2.0.1`. It is transitive. Run `cargo tree -i proc-macro-error2` to see what
brings it in.

**A-15. One unreadable pipeline fails the whole pipeline list. Low.** `api/src/pipelines.rs:175-199`.
`/v1/tables` and `/v1/snapshots` list what they can and name what they can't read. `/v1/pipelines`
answers with an error for everything, and it is the page an operator opens first in an outage.

**A-16. Duplicate and roundabout code. Low.** `phase()` exists in both `api/src/cluster.rs:55` and
`api/src/nodes.rs:24`. The JSON log layer (`data-avalanche/src/logging.rs:263-346`) serializes each line,
parses it, changes it and serializes it again. A custom event formatter would write it once.

**A-17. Two accessibility gaps in the console. Low.**
- `ui/src/lib/Dialog.svelte` is a `div` with `aria-modal`. The Tab key can leave it, and closing it
  doesn't return the focus. The native `<dialog>` element with `showModal()` does both.
- On the Overview, the severity of an item (`overview/Overview.svelte:48`) and of a recent event is shown
  by colour alone. A `title` on an empty `span` isn't read reliably. Add the word, at least for screen
  readers.

**A-18. `modify` tries again without a pause. Low. Plausible.** `state/src/doc.rs:202-222`. After a lost
race it reads and writes again at once, up to 16 times. Google Cloud Storage limits writes to one object to
about [one per second](https://docs.cloud.google.com/storage/quotas), so writers that compete for one
document can use up their attempts quickly. Add a short random delay that grows.

**`unwrap`, `expect` and indexing.** Stricter clippy lints reported 185 index expressions, 134 slices
and 90 casts outside tests. I went through the list and opened the sites that read external data: the
binlog, DDL tokens, JSON paths, Avro, session cookies and PostgreSQL times. All were guarded except
C-7. The split between `thiserror` in libraries and process-level errors in the binary is clean.

**Channels.** The unbounded ones between session and writer are bounded in practice by a semaphore on
rows. The others carry low-rate control messages. See C-5 for rows against bytes.

### 5.2 Deployment, operations and security

<a id="o-1"></a>
**O-1. A pipeline that no node owns triggers no alert. High.** Only the owning node exports a
pipeline's series. If no node owns it, its lag, status and lease series disappear, and every rule that
reads them goes quiet. The API has an `unowned` state, but no metric reports it. Export the number of
configured pipelines from every node:

```yaml
- alert: DataAvalanchePipelineUnowned
  expr: >
    max(data_avalanche_configured_pipelines{job="data-avalanche"})
      > (sum(data_avalanche_owned_pipelines{job="data-avalanche"}) or vector(0))
  for: 5m
  labels: { severity: critical }
```

`data_avalanche_configured_pipelines` is a new metric. Leave stopped pipelines out of its count if
they are not owned on purpose.

**O-2. No alert when every target disappears. Medium.** `deploy/prometheus/alerts.yaml:12`. `NodeDown`
needs `up == 0`. If the pods leave service discovery, there is no `up` series at all.

```yaml
- alert: DataAvalancheAbsent
  expr: absent(up{job="data-avalanche"})
  for: 5m
  labels: { severity: critical }
```

**O-3. The lag shows 0 while the source is unreachable. Medium.** `replication_lag_seconds` is 0 when
nothing that was read is pending. During a source outage with nothing buffered it stays 0, and the
status stays `running`. Only the `SourceReconnects` alert covers this. Add a gauge with the time of
the last contact with the source, and a `reconnecting` status.

**O-4. A Kafka source has no lag metric. Medium.** The documentation says so, and its lag appears only
in the API and the console. So nothing can alert on a pipeline that falls behind or gets close to the
topic's retention, where messages are lost. Export it with one rule and one panel:

```yaml
# a new metric
expr: max by (pipeline) (data_avalanche_source_kafka_lag_messages) > 1e6
```

**O-5. The API is open by default. Medium (security).** `globals.api.auth` defaults to `none`, which
makes every caller an admin, and the address defaults to `0.0.0.0:8080`. The console shows a warning
banner. No validation rule warns about it, the getting-started guide (which publishes the port with
`docker run -p 8080:8080`) doesn't mention it, and the chart's example configuration sets no
authentication. Add a validation warning for `auth: none` on an address that isn't loopback, and publish the port
locally in the guide:

```diff
-docker run -p 8080:8080 …
+docker run -p 127.0.0.1:8080:8080 …
```

**O-6. The pod's grace period is shorter than the worst hand-off. Medium.**
`deploy/helm/data-avalanche/values.yaml:114-116`. The default is 90 s. The Kubernetes page explains
that the worst case is 130 s for one pipeline, and more with several. Pipelines cut off this way fail
over and replay, so nothing is lost. The comment in `values.yaml` and the chart's README only say that
90 s is above `drain_timeout`.

```diff
-# Above globals.cluster.drain_timeout (60s by default): a deleted pod hands its pipelines off
-# before it is killed.
-terminationGracePeriodSeconds: 90
+# The worst hand-off of one pipeline takes about 130s with the default drain_timeout (60s). See
+# the Kubernetes page for the formula with several pipelines.
+terminationGracePeriodSeconds: 150
```

**O-7. The chart doesn't spread its pods. Medium.** `topologySpreadConstraints` and `affinity` are
empty, so all three replicas may run on one node, and losing it stops everything.

```yaml
topologySpreadConstraints:
  - maxSkew: 1
    topologyKey: kubernetes.io/hostname
    whenUnsatisfiable: ScheduleAnyway
    labelSelector: { matchLabels: { app.kubernetes.io/name: data-avalanche } }
```

**O-8. Other gaps in the chart. Low.** There is no `values.schema.json`, so a misspelled value is
ignored without a message. There is no optional `NetworkPolicy`, which would limit the API and gossip
ports. There is no `priorityClassName`, and no size limit on the `emptyDir` volume.

<a id="o-9"></a>
**O-9. The release workflow trusts mutable tags and doesn't check CI. Medium (security).**
`.github/workflows/release.yml`. All actions are pinned by tag, in jobs that hold `packages: write`,
`id-token: write` and `contents: write`. Whoever controls one of those tags can publish an image. The
workflow also runs no tests, and doesn't check that the tag is on `main` or that CI passed there.

```diff
-      - uses: docker/build-push-action@v7
+      - uses: docker/build-push-action@<full commit SHA> # v7
```

```yaml
- name: The tag is on main, and its CI passed
  env: { GH_TOKEN: "${{ github.token }}" }
  run: |
    git fetch origin main
    git merge-base --is-ancestor "$GITHUB_SHA" origin/main
    gh run list --workflow ci.yml --commit "$GITHUB_SHA" --status success --json databaseId \
      --jq 'length > 0' | grep -qx true
```

`ci.yml` runs only on pull requests today, so the second check fails as written. Either run CI on
`main` too, or look up the merged PR and check its head commit. The checkout needs `fetch-depth: 0`.

**O-10. Base images are pinned by tag. Low.** `deploy/docker/Dockerfile:7, 14, 33`. Pin them by digest
and let Dependabot move them. The repository has no Dependabot configuration file.

**O-11. Release artifacts are only partly covered. Low.** The chart is neither signed nor attested,
and the SBOM attached to the GitHub release covers linux/amd64 only.

**O-12. `cargo audit` doesn't block a pull request. Low.** It is deliberate, and it does block the
release. Worth a second look for advisories on dependencies that a PR adds.

**O-13. CI writes a port list by hand. Low.** The PostgreSQL E2E job in `ci.yml` lists reserved ports
that `test-infra/reserve-ports.sh` derives from `compose.yaml`. Call the script there too.

**O-14. A controller that keeps panicking has no metric. Low.** `cluster/src/reconciler.rs:562`. It is
started again on each pass with an error log only. Add a restart counter and a delay that grows.

<a id="o-15"></a>
**O-15. A node whose cluster task died stays live and ready. High. Reproduced end to end.**
`data-avalanche/src/run.rs:355`, `api/src/lib.rs:916`. The main loop waits only for stop requests. Nobody
watches the gossip, reconciler, coordinator or HTTP server tasks, and `/health/live` always answers 200.
If one of them panics, Kubernetes sees a healthy pod. The node also stays in the hash ring, so other
nodes leave its pipelines to it.

I ran the release's code with a storage emulator and `lease_renewal_interval: 0s` (C-14) as the trigger.
Both tasks panicked in the first second. `/health/live` and `/health/ready` kept answering 200, and the
pipeline stayed `unowned`. The same file with the default interval ran normally. Any other panic in these
tasks would look the same, and O-1 means that no alert fires.

```diff
     loop {
-        let stop = stops.next().await;
+        let stop = tokio::select! {
+            s = stops.next() => s,
+            // Ends only when a long-lived task panicked or returned: let Kubernetes restart us.
+            name = tasks.first_ended(), if cluster.is_some() => {
+                return Err(Fatal::TaskEnded(name));
+            }
+        };
```

`tasks` stands for the join handles that `Gossip::start`, `ClusterReconciler::start` and the coordinator
would have to expose. A normal leave must disarm the branch first, as sketched.

**O-16. A configuration can't be checked offline. Low.** The binary has only the `run` command. Validation
needs a running node's API, so a CI job or a Helm hook can't check a file before it is deployed. Add
`data-avalanche validate --config <file>`, which loads the file, prints the diagnostics and exits.

**O-17. A renewed API certificate needs a restart and blocks reloads. Medium. Read.**
`config/src/mutability.rs` (`globals.api.tls`: process restart), `runbooks/config-changes.md:113`. When
cert-manager renews the mounted certificate, the nodes keep serving the old one until they restart. Until
then a configuration reload for any other change is refused too, unless it is sent with
`?restart=accept`. The runbook says so, but nothing warns before the old certificate expires. rustls can change a certificate
without dropping connections: implement `ResolvesServerCert` over an `ArcSwap<CertifiedKey>` and make the
key reloadable. Until then, export the certificate's expiry time as a metric and add an alert.

**Checked and sound.** The chart passes `helm lint --strict` and renders with all four CI value files.
The dashboards and alert rules inside the chart are byte-identical to the originals. The alert rule
tests pass, and every alert has a runbook section. The image is distroless, runs as non-root with a
read-only file system, and drops all capabilities.

**O-18. A local build can embed an old console without saying so. Low. Reproduced.**
`api/build.rs:14-22`. The build script embeds whatever `ui/dist` holds. My local debug build served a console from
4 December while `ui/src` had changed on 31 December. It looked broken, because the old app didn't know the
new API fields. CI and the image build the app first, so releases aren't affected. Print a `cargo::warning` when a file under
`ui/src` is newer than `ui/dist/index.html`.

---

## 6. [DOCUMENTATION]

The documentation is accurate and detailed. Versions, layout, links and configuration examples matched
the repository where I checked. The Kubernetes example with `advertise_url` is a good model for the
rest.

**D-1. The storage permissions omit multipart uploads. Medium.** `storage.md:33-34`. On AWS, cleaning up
a failed upload needs `s3:AbortMultipartUpload`. On Google Cloud, a custom role for XML API multipart
uploads needs the `storage.multipartUploads.*` permissions
([uploads](https://docs.cloud.google.com/storage/docs/multipart-uploads),
[permissions](https://docs.cloud.google.com/storage/docs/access-control/iam-xml)). *Plausible for
Google:* I believe `object_store` uses that API there but didn't verify it. The predefined role named
on the page should be checked at the same time.

```diff
-| `aws` | `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` on the objects; `s3:ListBucket` on the bucket |
+| `aws` | `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:AbortMultipartUpload` on the objects; `s3:ListBucket` on the bucket |
```

**D-2. The sizing advice covers MERGE memory only. Medium.** The Memory section in `kubernetes.md`
doesn't mention the buffers from C-5, and `sink.md` promises more than the defaults hold. Suggested
text for `sink.md`:

> Each pipeline can hold up to `max_transaction_buffer_bytes` plus `flush.bytes`, and briefly more
> while a flush is built. Set the pod's memory limit above the sum over the pipelines one node may own,
> or lower these limits.

**D-3. No advice on abandoned multipart uploads. Low.** A worker that is killed during an upload leaves
parts behind. They are billed and don't appear in a listing. Recommend a lifecycle rule:

```json
{ "Rules": [{ "ID": "abort-incomplete-uploads", "Status": "Enabled", "Filter": {},
  "AbortIncompleteMultipartUpload": { "DaysAfterInitiation": 7 } }] }
```

**D-4. The chart README omits an environment variable. Low.** `DATA_AVALANCHE_POD_DNS_NAME` is set by
the StatefulSet and needed for TLS, but it is missing from the README's table. The first list in
`kubernetes.md` omits it too, although the page explains it later.

```diff
+| `DATA_AVALANCHE_POD_DNS_NAME` | the pod's own DNS name under the headless Service (for `advertise_url` with TLS) |
```

**D-5. The provenance promise doesn't always hold. Low.** `container.md:20` says each release carries an
attestation. `release.yml:147` skips it while the repository is private. State the condition.

**D-6. The 4 GiB binlog limit isn't documented. Low.** Until C-3 is fixed, the source configuration page
should recommend `max_binlog_cache_size` ≤ 4 GiB.

**D-7. The getting-started guide doesn't mention authentication. Low.** See O-5. One sentence and a link
are enough.

**D-8. Four halt codes are missing from the specs. Low.** `EVOLUTION_DISABLED`,
`IDENTIFIER_NOT_IN_REPLICA_IDENTITY`, `NULL_IDENTIFIER` and `SNAPSHOT_TIMEOUT` exist in `core/src/halts.rs`
and on the documentation site, but no file in `doc/specs/` names them, and the specs are the source of truth.
Otherwise a scripted comparison found them in step: the same 167 validation rules, all 237 configuration
keys named, and no default that differs among the 103 I could match.

**D-9. Debezium itself drops some unchanged values, and the page says they are kept. Medium. Reproduced.**
`docs/…/configuration/kafka-source.md:201-203`. For the eight types in C-13's last row, Debezium 3.8 sends a
plain `null` instead of its placeholder (I read the raw messages). No consumer can tell it from a real NULL, so
the mirror loses the value with no error. The page promises that an unread value "keeps the sink's
earlier value". Suggested addition:

> For arrays of `smallint`, `numeric`, `real`, `float8`, `boolean` and timestamps, and for `varbit`, Debezium
> sends NULL instead of the placeholder, and the sink stores that NULL. Use `REPLICA IDENTITY FULL` on
> tables that have large values of these types.

**D-10. The specs and the code disagree in places. Low. Read.** I read `Data-Flow.md`, `System-Overview.md` and
`Schema_Change_Detection_and_Evolution.md` in full, and the prose of `Configuration_Specification.md`. They
match the code well. These passages don't:

| Spec | What it says | What the code does |
|---|---|---|
| `Configuration_Specification.md:1385` | An explicit `stop` discards the buffer and replays it later | A stop drains: it flushes first (`pipeline/src/status.rs:20`). `Data-Flow.md` agrees with the code |
| `Configuration_Specification.md:251` | `__data_avalanche_` columns are never persisted | Changelog tables store `__data_avalanche_before` and `__data_avalanche_unchanged` |
| `Configuration_Specification.md:300, 316` | `globals.state` holds a cluster membership cache | There is none |
| `Data-Flow.md:319` | An unresolved TOAST value increments a metric | No such metric exists (C-23) |
| `Data-Flow.md:619, 1385-1409` | One array builder per column; separate reader, accumulator and checkpointer tasks | One session loop and one writer task. The checkpoint follows each flush, as Phase 5 of the same spec says |
| `System-Overview.md:100` | The listening address is a command-line parameter | It is `globals.api.address`. The command line has `--config`, `--log-level` and `--log-format` |
| `Schema_Change…md` §10–12, and several mentions of delta-rs 1.0 | Describes the old `catalog.schema_evolution` block and edits already made | The workspace is on `deltalake` 1.1 |

The `[[…]]` links at the end of `Data-Flow.md` and `Schema_Change…md` point to no file in this repository.

---

## 7. [QUESTIONS / ASSUMPTIONS]

1. **Memory.** Is memory for wide rows bounded anywhere besides the row counts and the per-pipeline
   byte limits? C-5 assumes it isn't.
2. **Worker panics.** A panic becomes `WorkerError::Refused`. Does the pipeline then stay in error until
   an operator acts, and is that intended? A retry with a growing delay may suit a one-off panic better.
3. **Open API.** Is `auth: none` without a validation warning a deliberate default for the released
   chart?
4. **Parallel commits.** Was committing the tables of a flush in parallel (P-16) rejected for a reason
   beyond memory?
5. **Clock.** The fix for C-1 assumes the lease guard measures time that passes while the process is
   stopped. `SIGSTOP` is covered by an E2E test. Is a suspended VM, where Linux's monotonic clock
   stands still, in scope?
6. **Same-epoch restarts.** Is there a reason not to raise the epoch when a worker is restarted (C-4)?

---

## 8. What was reviewed and run

### Run

| Check | Result |
|---|---|
| `cargo test --locked --workspace` (without integration gates) | 2,620 passed, 0 failed. Tests that need a server return early without their environment variable and count as passed |
| Line coverage of the same run | 82.4% of production lines (T-3) |
| Integration tests with `DATA_AVALANCHE_IT=1` for the sources, sinks, state, storage and pipeline (PostgreSQL 19, MySQL 9.7, Kafka, RustFS, Azurite) | All passed. With the plain run, 92.3% of production lines (T-3) |
| Profile of a snapshot and a streaming run, release build | Section 3 |
| C-23 with the release build, PostgreSQL 19 to Delta | Reproduced |
| Mutation sample: 211 changes in `core`, `state`, `pipeline` and `sink-object` | 144 of 167 viable changes caught (T-10) |
| Specs against code (script): rule IDs, halt codes, configuration keys and defaults | In step, apart from D-8. Reading them found D-10 |
| Checks over all 2,738 test bodies (script) | Looked for tests without an assertion, `is_err()` without checking which error, either/or assertions, copied bodies and early returns. No test without a purpose was found. The early returns are T-5 |
| Stricter clippy lints on libraries and binaries | Completed; the results are used above |
| Reproductions in scratch crates | C-1, C-7, C-13, C-14 and C-22 reproduced |
| C-12 against a PostgreSQL 17 container | Reproduced |
| Two nodes of the real binary with a storage emulator | O-15 reproduced; the control node ran normally |
| `helm lint --strict`, `helm template` with the 4 CI value files | Pass |
| `promtool test rules` (Prometheus 3.17.0) | Pass |
| Console: type check, 445 unit tests, production build | Pass, with the local `node_modules` (Vite 8.4.1; `package.json` pins 8.4.6) |
| Documentation site build | Pass, 41 pages, internal links valid |
| Debezium Connect 3.8 to a Delta mirror, 22 TOASTed types, 4 converter setups | C-13 confirmed, D-9 found |
| `cargo audit`, `cargo xtask audit` | Pass. Six accepted advisories, all still matching |
| `actionlint` 1.7.12 | Pass |
| `kubeconform` 0.8.0 (Kubernetes 1.37.0), the 4 CI value files | All resources valid |
| `hadolint` on both Dockerfiles | One warning: `deploy/docker/Dockerfile:17` doesn't pin its `apt` packages (DL3008). Pinning them makes the build fail when Debian replaces a version, so I wouldn't |

### Not run

- E2E, load, chaos, soak and real-cloud tests
- The integration tests on other MySQL and MariaDB versions, and those that need Google Cloud
- A profile of the MySQL and Kafka sources, or of changelog mode
- `cargo doc`
- **The console in a browser with long names.** My first attempt used an outdated console build (O-18), so I discarded
  its results. The second attempt, with a fresh build, was blocked by the permission settings of my session. The project's rule
  to look at pages at 1280 px is therefore unchecked

### Read closely

- **Data path:** `core`, most of `pipeline` (with `schema_change.rs`), the three sinks, `codec`, the
  streams, decoders, catalogs and type mappings of the three sources
- **Coordination:** `state`, `storage`, and most of `cluster`
- **Configuration:** parsing, merging, templates, masking, building, comparing, and every validation rule
- **Surface:** the API's server, authentication and handlers; telemetry; the binary's start-up, logging and
  command line; the console's stores, routing, live updates and session code
- **Operations:** the Dockerfile, every chart template, the alerts, the queries of all three dashboards,
  the workflows (`cloud.yml` in part), and the `test-infra` scripts
- **Documentation:** the main user pages, three of the four specs, and the prose of the fourth
  (`Configuration_Specification.md`; its tables were compared by script)
- **Tests:** about 150 bodies in full: `buffer.rs`, `decide.rs`, `writer.rs`, `lease.rs`, the change-file
  sink, most of the Kafka sink, the Delta conformance and crash tests, and a sample of `worker.rs`. Each proved what its name
  says

### Sampled

I read a part of these, so a finding may be missing:

- **The other test bodies** (about 2,590). Covered by the script, the coverage run and the mutation sample,
  but not read line by line
- **Svelte pages:** the scripts of all pages and the markup of most. No page was checked in a browser
- **`testkit`:** the in-memory sink in full, the first third of the fake source
- **`xtask`:** `deps`, `audit`, `limits` and the entry point. The other page generators were only run
  through their tests
- **`test-infra/manual/`:** the scripts and half of `config.yaml`

### Not read

- The data tables in `config`: `registry.rs`, `field_docs.rs`, `raw.rs`, `enums.rs`. Tests compare them with the
  rest of the crate
- `api/src/openapi.rs`, which a test compares with the checked-in `openapi.json`
- `test-infra/manual/`: the Kubernetes manifests, the loader and the vacuum job
- **Most of `doc/`:** the research documents, the plans and the gap tracker. I opened single passages

### Checked and dismissed

These looked suspicious and turned out to be fine:

- The Delta sink falling back to an older known marker: the sink is built again for each worker.
- A changelog table idle for longer than the log retention: it halts, as documented.
- Quoting of PostgreSQL snapshot literals: `standard_conforming_strings` is pinned to `on`.
- Kafka discovery marking partitions before it assigns them: a failed assignment ends the stream.
- Configuration masking, merging and templates, the console's sign-in, CSRF protection and content security
  policy, the CSV export, and the Prometheus reader: no defect found.
- 19 links in old milestone plans that look broken: they quote paths of the documentation site.
- Lease and claim compare-and-swap logic, session sealing, OAuth2 refresh, gossip authentication,
  connection limits and event streaming: no defect found.
