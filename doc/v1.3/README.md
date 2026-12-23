---
updated: 2026-12-23
domain: Architecture
tags: [v1.3, implementation-plan, index, changelog, object-store, serialization]
resolves: []
---

# v1.3 planning artifacts

This folder holds the plans for building 1.3.0. 1.3.0 is a minor release: the changelog path (an
append-only delivery beside today's mirror), Delta in changelog mode, the serialization crate, and
the object-store sink, and two follow-ups (the table page's reads, the console's labels for another
sink). The research behind it is `doc/research/Sources_and_Sinks_Expansion.md`;
its decisions are Q-SS-1…11 (Oleksii, 2026-12-13). When a plan and a spec disagree, the spec wins:
stop and raise it.

The plans follow `doc/v1.0/README.md`. How they are written and run, the test gates, the release
checklist (its docs-consistency step included) and the commit conventions all apply unchanged.
1.3.0 is one release built as several milestones, each on its own branch with its own PR, and
nothing is tagged until the last one merges.

## Index

| File | What it is | Status |
|---|---|---|
| [`../research/Sources_and_Sinks_Expansion.md`](../research/Sources_and_Sinks_Expansion.md) | New sinks and sources, the changelog path, exactly-once for append sinks, the serialization layer, the probes, the rollout | Done 2026-12-13 (#67); Q-SS-1…11 decided |
| [`../../prototypes/stream-capability/`](../../prototypes/stream-capability/README.md) | Probes K9 (replay order), O2 (writer type coverage), O1 (the object-store commit protocol) and O3 (readers of the codec's files) | **Done** 2026-12-14: K9 ✅ on PostgreSQL 19, MySQL 9.7 and MariaDB 12.3; O2 ✅ Parquet, Avro, CBOR, ⚠️ arrow-json (NaN/infinity → null; decimals as bare numbers). **Done** 2026-12-18 (tracker §95): O1 ✅ on RustFS and Azurite, with the owner epoch in the file name (by the first transaction alone a zombie loses data); O3: DuckDB 2.0.1 reads every encoding across an added column, Spark 4.3.0 only Parquet and JSON lines; Spark refuses Parquet `UUID` and (by default) `time`; no reader takes a `time` beyond a day |
| [`M19a-changelog-core.md`](M19a-changelog-core.md) | The changelog core | **Merged** 2026-12-15 (#72; DA-SINK-16 ✅, DA-SINK-15 🔄 until keyless tables; a 1.2.0 mirror defect found, DA-SINK-20, for 1.2.1; plan approved 2026-12-14: 5 tasks; S-M19a.1/2 applied; keyless tables deferred, Q-M19a-1; the final review's guard defects fixed by S-M19a.3, 2026-12-15) |
| [`M19b-delta-changelog.md`](M19b-delta-changelog.md) | Delta in changelog mode | Plan approved 2026-12-16: 4 tasks; S-M19b.1/2 applied; Q-M19b-1…4 decided (a lost marker halts: probe P12 found delta-rs can't write the `domainMetadata` feature). **Executed 2026-12-16**: 4 tasks, commits 77b00c0 through 0c436fc, each reviewed (Tasks 2 and 3 with one fix round each); E2E on PostgreSQL 19, MySQL 9.7 and MariaDB 12.3; GCS not run. The whole-branch review and its fix wave (2026-12-16): docs caveats, evolve keeps the write mode, the append's races tested. New gaps for the merge's tracker section: DA-SINK-22 (a lost marker halts an append; waits for delta-rs `domainMetadata`), DA-FLOW-9 (row order within a binlog rows event), DA-SINK-23 (a snapshot chunk's `r` rows or a job's `T` can land twice across a crash: snapshot logs aren't guarded; a carrier such as the chunk cursor or job id in commitInfo would close it), DA-FLOW-10 (snapshot `r` and job `T` events carry the lowest `_seq`, so `_seq` doesn't order them against stream events); DA-SINK-15 stays 🔄. **Merged** 2026-12-17 (#80); the gaps recorded in the tracker's §91, with DA-SINK-24 (a transient storage error in the walk-back halts the table; also in 1.2.x; fixed in 1.2.2 and forward-ported to `main`, tracker §92). DA-SINK-23 and DA-FLOW-10 block 1.3.0 (Oleksii, 2026-12-16): a milestone of their own before the release |
| [`M19c-changelog-snapshot.md`](M19c-changelog-snapshot.md) | Snapshot events in the changelog, once and in order (DA-SINK-23, DA-FLOW-10, DA-FLOW-9) | **Plan approved** 2026-12-17: 5 tasks; S-M19c.1 applied; Q-M19c-1, 2 decided as recommended. Decided before it (Oleksii, 2026-12-17): PostgreSQL's order is `_lsn`, then `_seq`; DA-FLOW-9 folded in. **Executed 2026-12-17**: 5 tasks, each reviewed (the job's `T` moved from Task 4 to Task 3: the plan's Deviations); E2E `changelog` 2/2 on PostgreSQL 19, MySQL 9.7 (GTID and file), MariaDB 12.3. The whole-branch review and its fix wave (2026-12-18): GTID worker tests prove the frontier's place, an InnoDB-binlog seq is not recorded, docs fixes. **Merged** 2026-12-18 (#85); DA-SINK-23, DA-FLOW-9 and DA-FLOW-10 ✅ (tracker §93): the 1.3.0 blockers are closed |
| [`M19d-codec.md`](M19d-codec.md) | The serialization crate: the row envelope in JSON lines, JSON arrays, CBOR, Avro, Parquet and CSV; Hop 3c (DA-SINK-19) | **Plan approved** 2026-12-18: 4 tasks, no spec patch; Q-M19d-1…4 decided as recommended. Decided before it (Oleksii, 2026-12-18): the Debezium envelope moves to 1.4.0, beside probe K7. **Executed 2026-12-18**: 4 tasks, each reviewed (commits b136d4f through f6722fd); the whole-branch review and its fix wave (the CSV `json` cell keeps its JSON text, the before-image and edge-value tests, Hop 3c's notes). **Merged** 2026-12-18 (#87); DA-SINK-19 🔄 (tracker §94): the Debezium envelope is 1.4.0's |
| [`M19e-object-store-sink.md`](M19e-object-store-sink.md) | The object-store sink: change files in the bucket, a marker beside them, `sink.type: object_store` (DA-SINK-18, the config shape of DA-CFG-11) | **Plan approved** 2026-12-18: 6 tasks; spec patches S-M19e.1–4 approved and applied. Decided before it (Oleksii, 2026-12-18): `uuid` as text in Parquet, `time` as text in Parquet and Avro, Spark's CSV/Avro caveat documented, compression an option (none by default). Probes O1 and O3 done 2026-12-18. **Executed** 2026-12-18…22: 6 tasks, each reviewed (Tasks 1, 2 and 6 with one fix round each; Task 2's brought S-M19e.5, a lost commit and a reposition). The whole-branch review found an append deleting an earlier attempt's files before it claimed the marker; three fix waves (2026-12-18…22) closed it and the rest (S-M19e.6–8: the claim, the claim count, a reposition raising it), each with a scoped re-review. **Merged** 2026-12-22 (#90); DA-SINK-18 ✅, DA-CFG-11 🔄 (tracker §96), and one follow-up, DA-API-22 (the table page's sink reads, predates M19e) |
| [`M19f-table-reads.md`](M19f-table-reads.md) | The table page's sink reads: the sink alone, on a read profile of timeouts, so a hung store ends the read within 30 s (DA-API-22) | **Plan approved** 2026-12-22: 2 tasks, no spec patch; fixed in 1.3.0 (Oleksii, 2026-12-22), with short timeouts rather than a kept reader (D-M19f.1, keeping D-M13d.7); Q-M19f-1 decided as recommended (15 s a request, 2 s to connect, 2 retries within 10 s). **Executed** 2026-12-22: 2 tasks, each reviewed (commits f1c84f2 and 60accda). The whole-branch review found a hung Delta store taking 30–50 s, since a table's reads wait in turn; the fix wave bounds the whole read at 30 s (`FACTS_READ_BOUND`, the plan's Deviations), with a scoped re-review. **Merged** 2026-12-22 (#92); DA-API-22 ✅ (tracker §97) |
| [`M19g-console-sink-labels.md`](M19g-console-sink-labels.md) | The console shows another sink's tables by their version, without Delta's MERGE cost (DA-API-23) | **Plan approved** 2026-12-22: 1 task, no spec patch; in 1.3.0 (Oleksii, 2026-12-22: hide the files for a non-Delta sink, its version headed `Version`); Q-M19g-1 decided as recommended (the other Delta-only wording is a 1.4.0 gap, DA-API-24). **Executed** 2026-12-22: 1 task, reviewed (commit 222f37e). The whole-branch review found no Critical or Important issue; its fix wave (2d21e51), with a scoped re-review, ranks another sink's table never `costly`, rewords the docs and adds two tests (the plan's Deviations). **Merged** 2026-12-22 (#95); DA-API-23 ✅, DA-API-24 🆕 for 1.4.0 (tracker §98) |
| [`v1.3.0-release.md`](v1.3.0-release.md) | The `1.3.0` release by `doc/v1.0/README.md`'s checklist: the refresh (`object_store` 0.14.3, Svelte 5.63 and its deprecations; TypeScript 6 and `mermaid` 12 held), the verification (bench and chaos on the new core), the docs, the bump | **Plan approved** 2026-12-22, Q-1.3.0-1…3 as recommended. The refresh done 2026-12-22 (RustFS held at 1.0.7). Verified 2026-12-22…23: IT 2,077, E2E 78/78 on PostgreSQL 19 (browser flows) and MySQL 9.7, bench and chaos on both (p99 30.6 / 30.7 s, failover 53.2 / 52.3 s; MySQL's churn writes 14.5 MB a MERGE, M19c's `_seq` index). The docs checked. The bump 2026-12-23 (uuid 1.30.0 and zstd 0.14.6 moved with it). **Merged (#97)**. **Released**: `v1.3.0` on `e41b31b` |

## For 1.3.0

Built as seven plans, each on its own branch with its own PR (Q-SS-8), then the release record:

1. **M19a, the changelog core** (DA-SINK-15, DA-SINK-16).
   - An append-only event buffer beside the collapsing one, chosen by `sink.write_mode`.
   - `TableChangeLog` and `Sink::append`.
   - Exactly-once for append sinks (Q-SS-1): the per-transaction guard and an atomic data + marker
     commit. A spec change: Data-Flow Phases 3 and 4.
   - Split slices record the row events they emitted; a replay skips that many. K9 measured the
     replay order; the count is of row changes, never of messages.
   - `write_mode: changelog` for a sink that declares it (V-089).
   - Tables without a primary key in changelog mode: deferred to their own milestone after M19b
     (Q-M19a-1, Oleksii, 2026-12-14).
2. **M19b, Delta in changelog mode.** An append-only Delta table; proves the path end to end.
3. **M19c, snapshot events in the changelog** (DA-SINK-23, DA-FLOW-10, DA-FLOW-9; M19b's review
   found them, and they block 1.3.0, Oleksii, 2026-12-16).
   - A snapshot chunk's `r` rows and a job's `T` land once: the append records a snapshot step,
     the guard drops what the step covers, and a restart resumes after a chunk the table holds.
   - They stand at the frontier in the source order. MySQL and MariaDB order by `_seq`, which now
     numbers the rows of one binlog event; PostgreSQL by `_lsn`, then `_seq`.
4. **M19d, the serialization crate** (DA-SINK-19).
   - The `row` envelope (the changelog table's row) in jsonl, jsona, CBOR, Avro, Parquet and csv
     (Q-SS-5, Q-SS-10).
   - Hop 3c in `Type_Mapping.md`.
   - From O2: JSON's decimals as strings and NaN/infinity handled explicitly (arrow-json writes
     numbers and nulls).
   - The `debezium` envelope and its golden tests against real Debezium (Q-SS-3) move to 1.4.0,
     beside probe K7 (Oleksii, 2026-12-18): its consumers read Kafka, and its `source` block needs
     fields the log doesn't carry yet.
5. **M19e, the object-store sink** (DA-SINK-18, the config shape of DA-CFG-11).
   - `sink.type: object_store` (Q-SS-9), a Hive-style layout, a plain prefix (Q-SS-4).
   - A deterministic file name, then the marker's compare-and-swap.
   - Probes O1 (the commit protocol under crashes, on the emulators) and O3 (DuckDB and Spark on
     the layout) before its plan: done 2026-12-18. The file name carries the owner epoch; the plan
     decides `uuid` in Parquet, MySQL's long `time`, and CSV and Avro across a schema change
     (`prototypes/stream-capability/README.md`).
6. **M19f, the table page's sink reads** (DA-API-22, M19e's follow-up; in 1.3.0, Oleksii,
   2026-12-22). The page reads through the sink alone (`WorkerFactory::reader`), every request
   bounded by `Timeouts::READ`, the whole read by 30 s. No sink is kept across requests (D-M13d.7).
   Merged 2026-12-22 (#92).
7. **M19g, the console's labels for another sink** (DA-API-23, found preparing the manual test; in
   1.3.0, Oleksii, 2026-12-22). An object-store table's version is headed `Version`, and its pages
   leave out Delta's MERGE cost: the files column, the table list's cell and the files chart.
   Merged 2026-12-22 (#95).
8. **The release** (`v1.3.0-release.md`), by `doc/v1.0/README.md`'s checklist:
   - the dependency refresh, `object_store` 0.14.2 → 0.14.3 among it;
   - the docs-consistency check: `README.md`, `CLAUDE.md`, the docs site, the `doc/` indexes;
   - the verification, the bump and the tag.

## For the 1.3.0 release notes

Collected at the release (`v1.3.0-release.md`, R-1.3.0.7):

- **Delta in changelog mode** (M19a–c): `sink.write_mode: changelog` makes each table an
  append-only Delta table of every change, in the source's order, each one once: inserts, updates,
  deletes, snapshot rows (`r`) and truncates, with the row's before-image where the source sends
  it. Tables without a primary key still need a `tables.primary_key` override.
- **The object-store sink** (M19d, M19e): `sink.type: object_store` writes that changelog as files
  in the bucket, in Parquet (the default), Avro, JSON lines, JSON arrays, CBOR or CSV, optionally
  gzip- or zstd-compressed, one file per table per UTC day per flush under
  `<prefix>/<schema>/<table>/dt=<day>/`. A marker per table commits each append; a reader that
  lists the files keeps the ones the marker counts (`configuration/sink.md`). Compaction and
  expiry are the bucket's lifecycle rules or a job of yours.
- **Upgrading from 1.2** (`runbooks/upgrade.md`, "From 1.2 to 1.3"): a rolling restart. A MySQL or
  MariaDB change's `_seq` gains a third part, and a snapshot row's `_lsn` and `_seq` stand at
  their place in the stream, in mirror tables too. Add a changelog or object-store pipeline once
  every node runs 1.3; remove it before going back to 1.2.
- **The console** (M19f, M19g): the table page's reads end within 30 s when the store hangs, and a
  table of the object-store sink shows its version under "Version", without Delta's MERGE cost.
- **Dependencies:** `object_store` 0.14.3, Svelte 5.63, and the rest at their newest
  (`v1.3.0-release.md`, §1).
