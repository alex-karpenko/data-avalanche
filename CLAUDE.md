# data-avalanche — Project Instructions

---

## What this project is

A **Rust-based Change Data Capture (CDC) system** that replicates row-level changes from
PostgreSQL, MySQL and MariaDB, or the changes in Kafka topics (`source.type: kafka`, from 1.5.0),
into **lakehouse tables on cloud object storage** (S3, GCS, Azure Blob), or into Kafka topics. The
target is **pluggable per pipeline** (`sink.type`, required, no default):

- **Delta Lake** via `delta-rs` — the v1 mirror sink (MERGE commits deletes + upserts atomically);
  from 1.3.0 also **changelog mode** (`sink.write_mode: changelog`: every change appended, in
  source order, exactly once).
- **Change files** (`sink.type: object_store`, from 1.3.0) — the changelog as Parquet, Avro, JSON
  lines, JSON arrays, CBOR or CSV files in a Hive layout (`data-avalanche-codec` serializes them),
  committed by a compare-and-swap of a marker per table.
- **Kafka** (`sink.type: kafka`, from 1.4.0, `rdkafka` over librdkafka) — the changelog as
  Debezium's envelope in JSON, Avro or Protobuf (a schema registry), each table's append one
  Kafka transaction with its marker; or, in mirror mode, an upsert topic (key = identifier,
  delete = tombstone).
- **Apache Iceberg** via `iceberg-rust` — designed and partly probed, but **deferred to v2**
  (2026-09-26): mirror mode needs a delete-capable commit iceberg-rust doesn't ship (DA-SINK-1i). In
  v1 an Iceberg pipeline is refused at start; the Iceberg gaps are the ⏭ v2 backlog (tracker §26.2).

Key subsystems: distributed worker cluster (consistent hashing + SWIM gossip via `foca` + storage
CAS lease), Apache Arrow as the in-memory columnar format, a sink-neutral `Sink` trait with
per-format realizations, a management API with an embedded admin console (Svelte, `ui/`), a user
documentation site (`docs/`), and a Docker image and Helm chart (`deploy/`). The Iceberg catalog
backends (AWS Glue, HMS, REST) are designed for v2, not built.

**Current phase: released; one minor release at a time.** v1 (M0–M12, `doc/v1.0/`) shipped as
1.0.0. Each later release plans its milestones in its own folder (`doc/v1.1/` M13–M17,
`doc/v1.2/` M18, …). The newest folder's `README.md` is the source of truth for status: what has
landed and what is next (this file doesn't repeat it). `doc/v1.0/README.md` still holds the
conventions every release follows (plan format, test gates, the Releases checklist).

Work style: **plan-driven, test-first implementation**, with the design kept alive beside it.
- For each milestone, Claude writes a detailed plan, verifies its code in a scratch workspace, and
  gets it approved. Then the plan is executed **subagent-driven** (P-9): one implementer and one
  reviewer per task, and a whole-branch review at the end.
- Each milestone, plan and implementation both, is **its own branch and its own pull request**.
  Oleksii reviews and merges every PR. The flow is under "Implementation workflow" below.
- Design questions that come up while building go back into the specs (with approval), the
  research docs and the gap tracker, as in-place edits.

---

## Repository layout

A Cargo workspace (`crates/*`, `xtask`); `ls` and each crate's `Cargo.toml` `description` say
what is where. What the tree doesn't say:
- `crates/data-avalanche/` holds the E2E suite (`--test e2e`, feature `e2e-hooks`) and the
  acceptance runs (`--test load`); `crates/data-avalanche-api/openapi.json` is checked in.
- `xtask/`: `cargo xtask docs | deps | audit | bench | chaos | soak`. `dependency-exceptions.yaml`
  and `.cargo/audit.toml` are the release gates' holds.
- `test-infra/`: `compose.yaml` (every source server the tests use, RustFS, Azurite, Kafka, its
  schema registry and Debezium Connect, Jaeger),
  `up.sh`/`down.sh`, `k3s.sh`, `manual/`. `.github/workflows/`: `ci.yml` (PRs), `cache.yml`
  (main: the Rust build cache `ci.yml` restores), `cloud.yml` (real clouds), `weekly.yml` (older
  servers), `docs.yml`, `release.yml` (tags `v*`).
- `doc/`: `specs/` (source of truth), `research/`, `v1.<n>/` (one folder per release: plans,
  index, release record; `v1.0/README.md` holds the conventions), `analysis/` (the gap trackers),
  `sources/` (read-only). Authority per folder is the table below.
- `prototypes/`: capability probes, frozen evidence: standalone crates excluded from the
  workspace, with their own lockfiles. Their READMEs hold the results (probe IDs below).

---

## Document authority and edit rules

| Directory | Authority | Claude may edit? |
|---|---|---|
| `doc/specs/` | Source of truth | Propose patches; edit only on explicit approval |
| `doc/research/` | Claude authors; Oleksii reviews | Yes — in-place edits/extensions on request |
| `doc/analysis/` | Claude maintains | Yes — in-place updates every gap-analysis cycle |
| `doc/sources/` | Static reference | Never edit |
| `prototypes/` | Claude maintains | Yes — probes are evidence, keep READMEs current with results |
| `doc/v1.*/` | Claude authors; Oleksii approves | Yes — a new or changed plan needs approval before execution; record deviations found during execution in the plan |
| `crates/`, `xtask/`, `ui/`, `docs/`, `deploy/`, `test-infra/`, `.github/` | Claude implements the approved plan | Yes — through the plan's tasks; changes outside a plan need a request |

When Oleksii says **"update the gap report"** or **"re-run gap analysis"**, edit
`doc/analysis/CDC_Design_Gap_Analysis_v1.md` in place: update the affected rows, record the change
in a dated section (e.g. §25 "Multi-sink re-scope"), and bump `updated:`. Leave
`CDC_Gap_Analysis_Report.md` untouched (legacy audit trail).

When Oleksii says **"write a research doc on X"**, create `doc/research/X.md` following the
frontmatter convention below.

When Oleksii says **"apply this fix to the spec"**, make the surgical `str_replace`-style edit to
the relevant `doc/specs/*.md` file and summarise what changed. For larger spec changes, draft the
patch on scratch copies, get approval, then apply.

---

## Frontmatter convention

Every document must carry a YAML frontmatter block:

```yaml
---
updated: YYYY-MM-DD
domain: <one of: Architecture | Data Types | Configuration | Data Flow | Auth | Clustering | Schema Evolution | Sink>
tags: [comma, separated, tags]
resolves: [DA-xx-n, G-yy]       # gap IDs closed or advanced by this doc (omit if none)
sources: [source name, ...]     # from Sources_Index_v3.md (omit if none)
---
```

---

## Gap analysis conventions

### Severity codes
- 🔴 **Blocker** — implementation cannot start without resolving this
- 🟡 **High** — wrong answer causes correctness bugs or data loss
- 🟢 **Medium** — wrong answer degrades performance or operability

### Status markers
- ✅ **Resolved** — spec or research doc fully closes this gap
- 🔄 **Partial** — progress made; sub-questions remain open
- 🟥 **Open** — no settled answer yet
- 🧪 **Verify** — settled on paper, rests on an unproven external capability (crate / cloud) —
  closed by a prototype, not by a document
- ⏭ **v2** — out of v1 scope (deferred with the Iceberg sink); kept as the v2 backlog, not closed
- 🆕 **New gap** — surfaced by the latest revision cycle

### Gap ID system
- **Current tracker:** `DA-<DOMAIN>-<n>` (`SYS`, `CFG`, `FLOW`, `TYPE`, `SCHEMA`, `CLUS`, `SNAP`,
  `DEDUP`, `CAT`, `SINK`, `SRC`, `OBS`, `API`, `OPS`, `DEP`), cross-cutting `DA-X-<n>`, multi-sink
  `DA-MS-<n>`.
- **Legacy (in parentheses for reconciliation):** `G-1…G-40`, `G-NEW-1…G-NEW-22`, `OQ-*`.
- **Design decisions** live in research docs: `D-<n>` / `D-<gap>.<n>` (e.g. `D-13.1`), multi-sink
  `D-MS.<n>`, v1 scope `D-V1.<n>`, revisions `R-<n>`.
- Probe IDs: lease `T1–T10`, iceberg `G1–G5` (+ `G2b`, `G2c`), delta `P1–P10`, source `S-PG0–8` / `S-MY0–9`,
  cluster `F1–F8` (foca) / `C*` (memberlist), streams `K1–K13` (Kafka, replay) / `O1–O3` (object store, writers) /
  `I1` (Iceberg).

When closing a gap, mark it ✅ and add a one-line rationale pointing at the doc/section (or probe)
that closes it. **Do not delete resolved gaps** — they are the audit trail. An upstream claim (epic
checkbox, release note) is never proof: verify against the compiled crate or a real service.

---

## Core domain concepts (quick reference)

### Sources
- **PostgreSQL:** logical replication via `pgoutput`, WAL/LSN, replication slots, publications
- **MySQL:** binlog / GTID-set, row-based replication (`binlog_row_image = FULL`); MariaDB via the
  MySQL path — **in v1** (D-V1.5; GTID dialect proven, S-MY9)
- **Kafka (`rdkafka`, 1.5.0):** a topic is a table: Debezium's envelope or upsert topics, in JSON with
  its schemas, Avro or Protobuf (`data-avalanche-codec` decodes, the registry client is shared with
  the sink in `data-avalanche-kafka`). We assign the partitions (its consumer group only shows
  lag tools the offsets), the pipeline's state keeps the offsets, reads are `read_committed`. It has
  no keyset snapshot and can't fetch rows (`SourceCapabilities`): a snapshot replays the topic
  inside the stream
- **Client crates (proven 2026-09-26, `prototypes/source-capability/`):** PG `pgwire-replication`
  (`=0.6.0`; the probes ran 0.5.0) is transport-only — **the pgoutput decoder is ours**;
  MySQL/MariaDB `mysql_async =0.37.1` binlog stream
  (+ own MariaDB `GTID_EVENT` decode, + payload guard DA-SRC-12). Install one rustls `CryptoProvider`
  at process start (two providers are linked — DA-DEP-5).

### In-memory format and the sink boundary
- **Apache Arrow** `RecordBatch` — columnar; a **single arrow major** workspace-wide (arrow 59 as
  deltalake 1.1 resolves it; iceberg-rust 0.11 is on 58, `main` on 60 — tracker §66)
- **`ColumnValue` enum** — source-decoded value (incl. `UInt64`, tz-flagged `Timestamp`, `Time`,
  typed `Array`)
- **Collapse** (keep-last by per-change `_seq`, ≤1 delete + ≤1 upsert per key) happens in the core;
  the sink receives a sink-neutral **`TableChangeSet`**. Changelog mode doesn't collapse: an
  append-only event buffer hands the sink a **`TableChangeLog`** (`Sink::append`)
- **Idempotency is correctness** for mirror (PK-upsert); there the position guard and epoch fence
  are optimizations / defense-in-depth. For changelog the per-transaction guard and the atomic
  data + marker commit are correctness (Q-SS-1)

### Sinks (`sink.type`, one per pipeline)
- **`Sink` trait:** `table_state`, `ensure_table`, `evolve` (Applied / Degraded / Unsupported→halt),
  `commit` (mirror) and `append` (changelog), each atomic per table, idempotent, fenced by
  `owner_epoch`; declared **capabilities** (write modes among them) checked at pipeline start
- **Delta Lake (delta-rs 1.1, DataFusion):** one MERGE per table per flush; fence = `txn`
  app-transaction; position = `commitInfo` + own-commit walk-back; truncate = metadata-only delete;
  S3 commits via conditional PUT (no DynamoDB); column mapping **off** (it blocks ADD COLUMN); no
  drop/rename/widen → soft-drop / halt; cost ∝ files touched (random-key churn ≈ full rewrite —
  D-MS.15, DV writer post-v1). Changelog mode: a plain append, the guard's marker in `commitInfo`
- **Object store (`object_store`, 1.3.0):** changelog only; one file per table per UTC day per append,
  `dt=<day>/part-<sequence>-e<epoch>.<ext>`; the marker (`_data_avalanche/marker`) is the commit
  point and the fence (probe O1); a reader keeps the files the marker counts
- **Kafka (`rdkafka`, 1.4.0):** one transactional producer per pipeline (`transactional.id` per
  pipeline: a new owner's `init_transactions` fences the old); each table's append is one
  transaction with its marker record in the pipeline's compacted markers topic; consumers read
  `read_committed`; Debezium's envelope (golden files from probes K7, K12, K13) through the
  registry's subject strategies; mirror = an upsert topic, and a truncate halts the table (a topic
  can't be emptied)
- **Apache Iceberg (iceberg-rust):** MOR equality deletes / COW designed; public `Transaction` API is
  **append-only** on every release so far → mirror gated; fence = `cdc.owner_epoch` table property
  (+ snapshot summary), position = own-snapshot walk-back (DA-X-10); commits are **pinned to the
  fenced base** — `Transaction::commit` otherwise rebases a stale zombie (DA-X-11, probe G2b)
- **Iceberg catalogs:** AWS Glue, Hive Metastore (Thrift: none / LDAP / Kerberos), REST (bearer /
  oauth2 / sigv4); REST's built-in `/v1/oauth/tokens` is deprecated (Java 1.6.0), removed in 2.0 —
  `oauth2` must point to an external IdP. Delta tables are path-based in v1 (no catalog registration)
- **Maintenance:** external for data rewrite/expiry/vacuum; Delta checkpoints + log cleanup built-in

### Type mapping chain
```
DB wire format → ColumnValue (decode) → Arrow + logical tag (accumulate) → sink schema (Hop 3a Iceberg / 3b Delta / 3c files and Kafka messages)
```
Non-trivial cases: `TINYINT(1)` boolean detection via `information_schema`; `BIGINT UNSIGNED` →
`decimal(20,0)`; Delta has no `uuid`/`time` (→ string); Iceberg `timestamp` = no tz but Delta
`timestamp` = with tz — config type overrides use a **sink-neutral logical grammar**.

### Cluster coordination
- **AP plane:** SWIM via `foca =2.0.0` driven by our own tokio actor (no Lifeguard; `memberlist`
  failed the M8 gate, `prototypes/cluster-capability/`); hash ring is *derived* from membership
  (not gossiped); suspects stay in the ring (flap immunity)
- **CP plane:** per-pipeline lease object in `globals.state`, **compare-and-swap** acquire / renew /
  takeover with a renewal safety deadline; `ClusterReconciler` + per-pipeline `PipelineController`
- **Storage client: `object_store` everywhere** (P-5): S3, GCS (generation preconditions) and
  Azure through one crate. The native per-backend stores in `prototypes/lease-conformance` are the
  proven fallback; T1–T10 were re-proven on `object_store` in M2
- **Single-node** is a one-member cluster with the lease active — same code path

### State storage
- `globals.state`: cluster anchor (`tokens`, `lease_duration`, `lock_backend`, `fingerprint_key`),
  config generation (raw config text snapshots), leases — cross-pipeline only; every file has a
  `version`, updates are conditional writes
- Per-pipeline state (offsets, snapshot cursors, recorded `sink_type`) under the pipeline's
  `state.prefix` / `sink.prefix`

---

## Implementation workflow

- **`main` is off limits.** Never commit to, push to or merge into `main`. This is strictly
  prohibited. Oleksii merges every PR himself.
- **Every release refreshes its dependencies.** Before a release's version bump, move everything
  `cargo xtask deps` lists to its newest stable version, or hold it in `dependency-exceptions.yaml`
  with the reason it can't move. `cargo xtask deps --check` passes before the release's PR is
  opened; `release.yml` doesn't re-run it at the tag. The release also drops every
  `.cargo/audit.toml` exception nothing matches any more and re-checks the rest
  (`cargo xtask audit`); `release.yml` refuses a tag while `cargo xtask audit --check` fails.
  The release also triages the open Dependabot alerts: it closes every one a dependency move can
  close, and records each one left open with its reason (no fix yet, or a dependency that needs
  the old version). An open alert is not a release blocker. The checklist is `doc/v1.0/README.md`
  (Releases).
- **Every release checks its docs for consistency.** Before a release's version bump, check
  `README.md`, `CLAUDE.md`, the docs site (`docs/`) and the `doc/` indexes (the newest
  `doc/v1.<n>/README.md`, the gap tracker's counts) against the repository as it is: the
  current version, the supported source versions, the layout, the commands, the links. Fix
  what drifted in the release's PR (a `CLAUDE.md` fix included).
- **One milestone, one branch, one PR.** Every milestone's planning and implementation happen on
  one branch cut from the current `origin/main` (`git fetch` first), named
  `feat/claude/m<n>-<topic>`. The branch ends as one PR against `main`. The flow, with its pauses:
  1. Create the milestone branch from `main`.
  2. Write the plan, verify its code in a scratch workspace, and present it. **Pause.** Approving
     the plan is not a request to execute it: wait for an explicit request to start.
  3. Execute task by task (one implementer and one reviewer per task). **Pause after every task**
     and wait for Oleksii's "go" before starting the next.
  4. After the last task, **pause**. Start the whole-branch review and its fixes only when Oleksii
     asks. The review may take more than one fix wave, even after the PR is open: each wave is
     one fixer with the whole findings list, then a scoped re-review of its range. Start another
     wave when that re-review, or Oleksii, finds more to fix. This overrides the SDD skill's
     single fix wave.
  5. After the review and its fixes, push the milestone branch and open its PR against `main`.
     Don't merge it.
- **Commits.** Inside this flow, commit as the plan says: one commit per task, plus plan, doc and
  spec commits. Outside the flow, commit, push or open a PR only when asked. Any other change,
  such as a `CLAUDE.md` edit, also goes on its own branch and PR.
- **PR descriptions** carry no link to the Claude session. This overrides any attribution the
  harness suggests for PRs.
- **The spec wins.** When a plan and a spec disagree, stop and raise it. Spec edits need explicit
  approval, even when a plan that proposes them is approved.
- **Plans.** Each `doc/v1.*/M<n>-*.md` follows `doc/v1.0/README.md`: frontmatter, Goal /
  Architecture / Tech Stack / Spec, Global Constraints, Review Focus, Decisions and rulings, a file
  map, and test-first tasks (failing test → expected failure → implementation → passing run →
  commit). The code blocks are replayed in a scratch workspace before the plan is presented.
- **Quality gates** before every commit:
  `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`,
  `cargo test --workspace`, and for the E2E code
  `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings`. Touching
  code under the `kafka` feature:
  `cargo clippy -p data-avalanche --no-default-features --all-targets -- -D warnings`. Touching
  `ui/`: `npm run check`, `npm test`, `npm run build` there. Touching `docs/`: `npm run build`
  there. Changing what the generated reference documents (config keys, V-rules, the API): run
  `cargo xtask docs` (a workspace test fails while a page is stale) and, for the API,
  `DATA_AVALANCHE_BLESS=1` to rewrite `openapi.json`. Workspace lints: `unsafe_code = "forbid"`
  (so tests can't call `std::env::set_var`); libraries return `thiserror` errors; every public
  type is re-exported at its crate root.
- **Test gates** (the table in `doc/v1.0/README.md`): `DATA_AVALANCHE_IT` (emulators; start with
  `test-infra/up.sh`), `DATA_AVALANCHE_GCS_BUCKET` + `GOOGLE_SERVICE_ACCOUNT_PATH` (real GCS),
  `DATA_AVALANCHE_SKIP_GCS`, `DATA_AVALANCHE_CLOUD=s3|azure` (real clouds). The E2E suite and its
  neighbours add `E2E_SOURCE`, `MYSQL`, `PG_PORT`, `PG_REPLICA` / `PG_SYNC_REPLICA`, `E2E_STORE`,
  `E2E_CONNECT`, `LOAD`, `BROWSER`, `K3S` (all `DATA_AVALANCHE_`-prefixed).
  `DATA_AVALANCHE_UI=required` makes a build fail without `ui/dist` (run `npm run build` in `ui/` first). E2E runs share the test
  servers: never run two at once. Plain `cargo test` stays hermetic.
- **Credentials and keys.** Never print, search for or record credentials, or the path to a key
  file, in docs, code or output. When a command needs Oleksii's credentials, ask him to run it with
  `!`. Never commit key material; tests generate throwaway keys at run time.
- **Verification before claims.** A result that depends on a crate, an emulator or a cloud is
  measured, not assumed, and a plan or README says where each result came from.
- Temporary files go in the session scratchpad, not the repository.

---

## Console rules (`ui/`)

From the console bugs 1.5.0's manual tests found (M21i). `ui/src/kinds.test.ts` runs every type
through the pipeline list, the Overview and a pipeline's page: its name in the filters, rows and
panel titles, its address in the panels alone, and no `<option>` written out. A new page that shows
a source or a sink joins it.

- **Never write a list of types by hand.** Filter choices, titles and labels come from
  `SOURCE_NAMES` and `SINK_NAMES` (`ui/src/model/facts.ts`), or from what is listed.
- **A new source or sink type reaches every page in the milestone that adds it.** Add it to
  `SourceAt` or `SinkAt` (`ui/src/model/types.ts`); the type check then asks for its name and its
  fixture (`SOURCES`, `SINKS` in `ui/src/model/fixtures.ts`).
- **Lists name, panels detail.** A list, or a pipeline's header, shows a short name (`Kafka dbz`).
  Hosts, brokers, URLs and settings go in the pipeline page's Source and Sink panels.
- **Source and sink are twins.** What one gets (a title, a filter, a column, its config shown
  while no worker runs it), the other gets in the same change, or the plan says why not.
- **Look at the page, with values as long as real ones** (three brokers with full host names, a
  cloud database's endpoint), at 1280 px, before a `ui/` task is done: nothing cut mid-word, no
  sideways scroll. jsdom has no layout, so no unit test sees it, and `kafka:9092` hides it.

---

## Session startup checklist

For **implementation work**:

1. Read the newest `doc/v1.<n>/README.md` (status), `doc/v1.0/README.md` (conventions, test
   gates, releases), the roadmap sections the task touches (§2 layout, §3 interfaces), and the
   current milestone plan.
2. Read the specs and research docs the plan's **Spec** list names.
3. Check `git log` and `git status` before changing anything. Check which branch you're on:
   never work on `main`. After a context reset, trust the SDD ledger and `git log` over memory.

Before responding to any gap-analysis or spec-review request:

1. Read `doc/analysis/CDC_Design_Gap_Analysis_v1.md` (dashboard §3, the latest dated section, and
   the domain tables relevant to the request).
2. Read the specific `doc/specs/` or `doc/research/` files relevant to the request.
3. For a capability question, check the matching `prototypes/*/README.md` first — results there
   outrank documentation claims.
4. Cross-reference with `doc/sources/Sources_Index_v3.md` if the topic maps to a known source.
5. Only then produce analysis or edits.

For a **full re-evaluation cycle**, read all specs, all research docs, the current tracker and the
prototype READMEs before writing.

---

## Commit message conventions

```
spec: <file or topic> — <what changed>        # spec doc edit
research: <topic> — <what this covers>        # new or updated research doc (+ its prototype)
gap: v1 §<N> — <what resolved/surfaced>       # gap tracker update
infra: <topic>                                # CLAUDE.md, repo structure, doc/v1.* plans
```

Code commits (as each plan task specifies): `build:`, `ci:`, `feat(<crate>):`, `fix(<crate>):`,
`test(<area>):`, `docs(<crate>):`.

Doc-only commits and PRs carry `[skip ci]` in both the commit message and the PR title. So do
commits and PRs that change only `test-infra/manual/` (the manual-test setup): no CI job or test
reads it. A PR with any other change never has `[skip ci]` in its title or on its head commit, even
when that commit is doc-only: a skipped head leaves the PR's changes untested.
PR titles: a milestone's is `<release> M<n>: <summary>` (e.g. `1.2.0 M18d: …`); a release's is
`<release>: the release — <summary>`.
