---
updated: 2026-12-28
domain: Architecture
tags: [v1.5, implementation-plan, m21i, admin-console, kafka-source, kafka-sink, project-rules]
resolves: [DA-API-26]
---

# M21i — The Console's Sources and Sinks Shown Alike — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a ninth milestone of 1.5.0, before the release (Oleksii, 2026-12-28, from the manual
tests: "fix several ui bugs and inconsistencies … make conclusions from these bugs and add rules to
prevent some of them in the future"). DA-API-26, four findings:
1. The Sink panel's title names its type (`Sink · Kafka`); the Source panel's says only `Source`.
2. The pipeline list's source filter has no Kafka.
3. There is no filter by sink type.
4. The lists show a Kafka cluster's address. With real host names the row doesn't fit; the address
   belongs in the pipeline page's panels.

**Why each happened:**

| # | Cause | Why no test saw it |
|---|---|---|
| 1 | M21e added the Sink panel with a typed title and left the older Source panel as it was | The test pinned `Source` |
| 2 | The filter's choices, and the values `parseQuery` accepts, are lists written out by hand; M21b added `kafka` to the type and not to them | The fixtures have no Kafka pipeline |
| 3 | The filters date from when Delta was the only sink; mockup 05 asked for this one | None asked |
| 4 | One route text serves the list and the page, and it carries the address | The fixtures' hosts are `pg-prod`, `k1:9092`; the manual setup's is `kafka:9092` |

**Found with them, the same causes (fixed here too):**
- The Overview names a pipeline's source only while a worker runs it (`Delta · 1 table`): a third
  hand-written name table, read from the live figures. A test pinned that text.
- A database's host is as long as a broker's (`shop-prod.cluster-….rds.…`), and is in the lists too.
- The Source panel says nothing until a worker reads the source, though its config is known; the
  Sink panel shows its config always. PostgreSQL's and MySQL's address was only in the page's header.
- The panels break broker names in the middle; the Sink panel shows a literal `{prefix}`; the
  Source panel leaves out the SASL mechanism.
- Every page with a chart scrolls sideways by the y axis's width: `.labels` in `Chart.svelte` is
  moved right by it and not narrowed.

**Architecture:** only `ui/`, docs and rules.
- **One table of names per type** (`model/facts.ts`): `SOURCE_NAMES` and `SINK_NAMES`,
  `Record<type, string>`, so a type without a name fails `npm run check`. Titles, filters, lists and
  the Overview read them. `SHORT`, `LONG`, `sinkName` and the Overview's `ENGINES` go.
- **An end of a pipeline is a kind and a short name** (`End`), never an address: lists and the
  page's header show it. The Source and Sink panels show the addresses, from the config, always.
- **A fixture of every kind** (`SOURCES`, `SINKS`, `kinds()`), typed by the same types, its
  addresses as long as real ones, and `kinds.test.ts`, which holds every page to the rules.

No API, config, spec, metric or event change. `openapi.json` doesn't change.

**Tech Stack:** Svelte 5, TypeScript, vitest and Playwright in `ui/`; Astro Starlight in `docs/`.
No new dependency.

**Spec:** `doc/research/Admin_Console.md` §4.3 (lists) and §4.7 (M21e's route, which this changes);
mockups 05 and 06. No `doc/specs/` file describes the console's texts, so none is patched.

## Global Constraints

- **Names,** exact: `PostgreSQL`, `MySQL`, `Kafka`; `Delta`, `Iceberg`, `Object store`, `Kafka`. No
  abbreviation (`PG`, `MY`, `Δ`, `files`) stays anywhere.
- **A short name:**
  - a database: its name (`PostgreSQL shop`);
  - a Kafka source: `prefix`, else its topic template (V-165: it has one or the other);
  - Delta and Iceberg: `<bucket>/<prefix>` without the prefix's outer slashes; the object store's
    with its encoding, `lake/shop-files (parquet)`;
  - a Kafka sink: `prefix`, or its topic template when that has no `{prefix}`.
- **No host, broker or URL in a list or a header,** in its text or in a `title`.
- **Panel titles:** `Source · <name>`, `Sink · <name>`, by the config's type.
- **The filters** are `?source=` and `?sink=`, after `node` and before `q`; an unknown value is the
  default view.
- `ui/`'s gates before each commit: `npm run check`, `npm test`, `npm run build`.

## Review Focus

1. **A type in the address that no pipeline has** (a saved link): the filter still offers it, so the
   select shows what is applied. Pinned: `rows.test.ts` (Task 1).
2. **An address value that is a property of every object** (`?sink=toString`): the default view.
   Pinned: `rows.test.ts` (Task 1).
3. **A Kafka sink whose template has no `{prefix}`:** its topics aren't named by the prefix, so the
   list shows the template. Pinned: `facts.test.ts` (Task 1).
4. **A paused pipeline, or one not read yet:** its page still says where its source is, above the
   note that no worker runs it. Pinned: `kinds.test.ts`, `detail.test.ts` (Task 2).
5. **A very long bucket and prefix:** cut with an ellipsis where its column ends, whole in the
   cell's `title`, and no page scrolls sideways. By CSS, so seen in the browser, not in jsdom;
   `e2e/pipelines.spec.ts` checks it. (Planned as a cut at 32 characters' width, which wasn't
   enough: see "The whole-branch review" under Deviations.)

## Decisions and rulings

Claude's calls, for Oleksii's approval with the plan:

- **D-M21i.1: the lists show a name, not an address.** `Kafka dbz` → `Kafka shop`. Considered and
  rejected: the first broker with `+2` (still 45 characters), and the brokers on hover (finding 4
  asks for them in the panels only). Two pipelines on two clusters with one prefix look alike
  in these columns; their ids tell them apart.
- **D-M21i.2: full names in the lists.** Without the address there is room, and the filter's words
  are then the column's words.
- **D-M21i.3: a filter offers the types in use,** as Node does, in the name table's order. So a
  new type can't be missing, and Iceberg isn't offered when nothing uses it.
- **D-M21i.4: the title is the config's type.** A MariaDB source reads `Source · MySQL`
  (`source.type: mysql`), as in the filter; its Server line says `MariaDB`. The title doesn't change
  when a worker stops.
- **D-M21i.5: the header loses the address too,** and the Source panel gains it: `Database shop at
  <host>:<port>`, or the brokers one per line, with Security, Topics, Group and Registry.

## File map

| File | Change |
|---|---|
| `ui/src/model/facts.ts`, `.test.ts` | `SOURCE_NAMES`, `SINK_NAMES`, `End`, `sourceEnd`, `sinkEnd`, `endText`, `route(p)` |
| `ui/src/model/fixtures.ts` | `SOURCES`, `SINKS`, `ADDRESS`, `kinds()` |
| `ui/src/pipelines/{rows.ts,List.svelte}` and tests | the sink filter, the choices, the cells |
| `ui/src/overview/derive.ts`, `.test.ts`; `ui/src/tables/view.ts` | the shared names |
| `ui/src/kinds.test.ts` (new) | every type on every page |
| `ui/src/pipelines/{detail.ts,Pipeline.svelte}` and tests | the Source panel, its title, the brokers |
| `ui/src/lib/Chart.svelte` | the labels' width |
| `ui/e2e/pipelines.spec.ts` | the list, the sink filter, the titles, no sideways scroll |
| `CLAUDE.md` | the rules |
| `docs/…/deployment/console.md`, `doc/research/Admin_Console.md`, the tracker, `doc/v1.5/README.md` | the records |

### Task 1: The lists and their filters

**Files:** `ui/src/model/facts.ts`, `ui/src/model/fixtures.ts`, `ui/src/pipelines/rows.ts`,
`ui/src/pipelines/List.svelte`, `ui/src/overview/derive.ts`, `ui/src/tables/view.ts`; tests beside
them; create `ui/src/kinds.test.ts`.

**Interfaces — Produces:**
- `facts.ts`: `SOURCE_NAMES: Record<SourceAt['type'], string>`, `SINK_NAMES: Record<SinkAt['type'],
  string>`; `interface End { kind: string; name: string }`; `sourceEnd(s: SourceAt): End`,
  `sinkEnd(s: SinkAt): End`, `endText(e: End): string` (no trailing space without a name);
  `route(p: { source: SourceAt; sink: SinkAt }): string`, `<source> → <sink>`, no `long`. Removed:
  `SHORT`, `LONG`, `sinkName`, `sourceRoute`, `sinkRoute`.
- `rows.ts`: `ListQuery.sink: SinkAt['type'] | null`; `ListRow.from`, `.to`: `End`;
  `ListRow.sink: SinkAt['type']`; `typesOffered<T extends string>(names: Record<T, string>, listed:
  T[], asked: T | null): T[]`.
- `fixtures.ts`: `SOURCES: Record<SourceAt['type'], SourceAt>`, `SINKS: Record<SinkAt['type'],
  SinkAt>`, `ADDRESS = 'example.internal'` (in every host, broker and registry URL of the two; three
  brokers `kafka-broker-<n>.streaming.prod.example.internal:9092`, SASL_SSL with
  `scram-sha-512`), `kinds(): PipelineItem[]`, each source type into each sink type, id
  `<source>-<sink>`.

- [ ] **Step 1: The failing tests.**
  - `facts.test.ts`: `route(orders)` is `'PostgreSQL orders → Delta lake/orders-pg'`;
    `sinkEnd({ ...sink, prefix: '/orders/v2/' }).name` is `'lake/orders/v2'`;
    `sourceEnd(SOURCES.kafka)` is `{ kind: 'Kafka', name: 'dbz' }`; a source `{ topic:
    'cdc-{table}', prefix: null }` is named `'cdc-{table}'`; `endText` of a Kafka source without
    facts is `'Kafka'`; `sinkEnd(SINKS.kafka)` is `{ kind: 'Kafka', name: 'shop' }`; a sink topic
    `'cdc.{table}'` is named so; `sinkEnd(SINKS.object_store).name` is `'lake/shop-files
    (parquet)'`. The `tableSink` cases keep their assertions, in a `describe` of their own.
  - `rows.test.ts`: `ids({ sink: 'delta' })` has all 4 and `ids({ sink: 'kafka' })` none; the query
    `{ show: 'halted', node: 'n2', source: 'kafka', sink: 'object_store', text: 'ord', sort: 'lag',
    desc: true }` is written `?show=halted&node=n2&source=kafka&sink=object_store&q=ord&sort=lag&desc`
    and read back; `source=oracle&sink=toString` is the default view;
    `typesOffered(SOURCE_NAMES, ['mysql', 'postgres', 'mysql'], null)` is `['postgres', 'mysql']`,
    and `(SOURCE_NAMES, ['mysql'], 'kafka')` is `['mysql', 'kafka']`.
  - `List.test.ts`: the first row has the cells `PostgreSQL orders` and `Delta lake/orders-pg`.
  - `derive.test.ts`: customers (no live figures) is `'PostgreSQL → Delta · 1 table'`.
  - `kinds.test.ts`, on a model whose pipelines are `kinds()`, with no figures:
    - *is offered by the pipeline list's filters, by its name, and filters the list*: for each of
      `source` and `sink`, `select[name=…]`'s options are `['', 'any']`, then the name table's
      entries; choosing each (`change`, bubbling) sets `?<filter>=<type>` and lists exactly its
      pipelines.
    - *is named in every list, and its address in none*: in the pipeline list and the Overview each
      row contains both names, and `innerHTML` doesn't contain `ADDRESS`.
    - *no page writes a filter's choices out*: over `import.meta.glob('./**/*.svelte', { query:
      '?raw', import: 'default', eager: true })`, no match of `/<option\s+value="[^"{]+"/`.
- [ ] **Step 2: Run** `npx vitest run src/model src/pipelines src/overview src/kinds.test.ts`.
  Expected: the new assertions fail.
- [ ] **Step 3: Implement** the interfaces above.
  - `parseQuery` accepts a type by `Object.hasOwn(<names>, value)`.
  - `List.svelte`: selects `node`, `source`, `sink` (each with its `name`), the last two's options
    from `typesOffered` over all the rows, not the filtered ones; a snippet for a cell, `<span
    class="end" title={endText(e)}>{e.kind} <span class="muted">{e.name}</span></span>`; `.end` is an
    inline block, `max-width: 32ch`, its overflow hidden with an ellipsis, `vertical-align: bottom`.
  - `derive.ts`: `what` is `<source name> → <sink name> · <n> tables`, from the pipeline's config.
- [ ] **Step 4: Run** `npm run check`, `npm test`, `npm run build`. Expected: the tests of Task 2's
  files that pin the header's address (`detail.test.ts`, `Pipeline.test.ts`) change here to
  `PostgreSQL orders → Delta lake/orders-pg`; all pass.
- [ ] **Step 5: Commit** `feat(ui): the lists name each source and sink, and filter by both (DA-API-26)`.

### Task 2: The pipeline's page

**Files:** `ui/src/pipelines/detail.ts`, `ui/src/pipelines/Pipeline.svelte`,
`ui/src/lib/Chart.svelte`; `detail.test.ts`, `Pipeline.test.ts`, `ui/src/kinds.test.ts`;
`ui/e2e/pipelines.spec.ts`.

**Interfaces:**
- Consumes: Task 1's names and fixtures.
- Produces: `sourceLines(source: SourceAt | undefined, fig: Figures | null, t?: Thresholds):
  SourceLine[]`, the config's lines, then the live ones.

- [ ] **Step 1: The failing tests.**
  - `detail.test.ts`: `sourceLines(orders.source, null)` is one line, `Database`, `orders at
    pg-prod-replica:5432`; with `liveFigures()` it is followed by `Slot`. The Kafka case, in order:
    `Brokers` `'k1:9092\nk2:9092'`, `Security` `'sasl_ssl · scram-sha-512'`, `Topics`
    `'dbz.{schema}.{table} · debezium, avro'`, `Group`, `Registry`, `Cluster`, then the topics. The
    Kafka sink's case: `Brokers` `'k1:9092'`, `Security` `'sasl_ssl · scram-sha-512'`, `Topics`
    `'shop.{schema}.{table} · changelog · avro, zstd'`. The live-only cases pass `undefined` first.
  - `Pipeline.test.ts`: the panels' titles are `Source · PostgreSQL`, `Sink · Object store`,
    `Snapshot`.
  - `kinds.test.ts`, *is in its panels' titles on a pipeline's page, its address in the panel
    alone, whether or not a worker runs it*: for each of `kinds()`, without figures: both titles;
    the Source panel contains the host or every broker, the Sink panel its location or every
    broker; `.where` doesn't contain `ADDRESS`.
  - `e2e/pipelines.spec.ts`: the row's two `.end` are `/^PostgreSQL \S+$/` and `/^Delta /`;
    `selectOption('select[name="sink"]', 'delta')` gives `?sink=delta` and keeps the row; the page's
    first two `aside h3` are `Source · PostgreSQL` and `Sink · Delta`; and once the chart is drawn
    `documentElement.scrollWidth` is at most `innerWidth`.
- [ ] **Step 2: Run** `npx vitest run src/pipelines src/kinds.test.ts`. Expected: they fail.
- [ ] **Step 3: Implement.**
  - `detail.ts`: one helper for both panels' Kafka client lines: `Brokers`, one per line (`\n`), and
    `Security`, the protocol and the SASL mechanism (left out when neither is known). Both `Topics`
    lines fill `{prefix}` in.
  - `Pipeline.svelte`: the title; the lines whenever there are any; under them today's two notes,
    their conditions and words unchanged (`No worker runs it now…` when the figures have no source,
    `Not read yet…` when they have no detail). `dd` gets `white-space: pre-line`.
  - `Chart.svelte`: `.labels` is moved by `style:margin-left`, not `style:left`.
- [ ] **Step 4: Run** `npm run check`, `npm test`, `npm run build`; then, with the app built and
  the containers up (the main checkout's `test-infra/up.sh`), `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_BROWSER=1 DATA_AVALANCHE_SKIP_GCS=1
  DATA_AVALANCHE_UI=required cargo test -p data-avalanche --features e2e-hooks --test e2e
  console_app:: -- --test-threads=1`. Expected: all pass.
- [ ] **Step 5: Commit** `feat(ui): a pipeline's page says where its source is, as its sink's (DA-API-26)`.

### Task 3: The rules and the records

**Files:** `CLAUDE.md`; `docs/src/content/docs/deployment/console.md`;
`doc/research/Admin_Console.md`; `doc/analysis/CDC_Design_Gap_Analysis_v1.md`; `doc/v1.5/README.md`.

- [ ] **Step 1: `CLAUDE.md`,** a section after "Implementation workflow", exactly:

  ```markdown
  ## Console rules (`ui/`)

  From the console bugs 1.5.0's manual tests found (M21i). `ui/src/kinds.test.ts` checks the first
  four on every page it covers; a new page that shows a source or a sink joins it.

  - **Never write a list of types by hand.** Filter choices, titles and labels come from
    `SOURCE_NAMES` and `SINK_NAMES` (`ui/src/model/facts.ts`), or from what is listed.
  - **A new source or sink type reaches every page in the milestone that adds it.** Give it a name
    and a fixture (`SOURCES`, `SINKS` in `ui/src/model/fixtures.ts`): the type check asks for both.
  - **Lists name, panels detail.** A list or a header shows a short name (`Kafka dbz`). Hosts,
    brokers, URLs and settings go in the pipeline page's Source and Sink panels.
  - **Source and sink are twins.** What one gets (a title, a filter, a column, its config shown
    while no worker runs it), the other gets in the same change, or the plan says why not.
  - **Look at the page, with values as long as real ones** (three brokers with full host names, a
    cloud database's endpoint), at 1280 px, before a `ui/` task is done: nothing cut mid-word, no
    sideways scroll. jsdom has no layout, so no unit test sees it, and `kafka:9092` hides it.
  ```

- [ ] **Step 2: `console.md`:** the pipelines' filters are "by state, node, source type, sink type
  and name"; a sentence that the Source and Sink columns name the engine and the database, prefix
  or bucket, and that the addresses are on the pipeline's page; the page's header without an
  address (`Kafka dbz → Kafka shop`); the Source panel says first, whether or not a worker runs it,
  where the source is (the database and its address; Kafka's brokers, security, topics, group and
  registry).
- [ ] **Step 3: `Admin_Console.md`:** a §4.8 "Sources and sinks shown alike, as M21i builds them
  (1.5.0)": D-M21i.1–5 and the rules' reasons; §4.7's route sentence points to it. Bump `updated:`.
- [ ] **Step 4: The tracker:** §118 (the findings, the causes, the fixes, the tests), DA-API-26 🆕
  ✅ in §118 and in the domain table, 🟢, the counts line (a 1.5.0 row, not counted).
  `doc/v1.5/README.md`: this plan's row.
- [ ] **Step 5: Run** `npm run build` in `docs/`, and `git diff --check`. Expected: clean.
- [ ] **Step 6: Commit** `infra: the console's rules, and M21i's records [skip ci]`. The branch's
  head must not be this commit when it is pushed: CLAUDE.md's `[skip ci]` rule. Without a later
  code commit, leave the tag out.

## Verification (2026-12-28, in a scratch worktree of `37fcafe`)

- **V1:** Tasks 1 and 2 built whole: `svelte-check` 0 errors, 0 warnings; vitest 439 passed (432
  before); the build passes.
- **V2:** each of the original bugs put back fails `kinds.test.ts`: the untyped Source title (1
  test), the written-out filter (2), a broker in the list (2).
- **V3:** in Chromium, on the built console with a mocked API and `kinds()`'s addresses: the
  pipeline list was 1822 px wide at 1440 px and at 1280 px, its lag, changes, commit, tables and
  snapshot columns off the screen; now it fits both. The pipeline's page was 31 px too wide; now it
  fits. True only for the fixtures' short names, with no lag lines drawn: see "The whole-branch
  review" under Deviations.
- **V4:** the pages looked at, before and after (the list, a Kafka-to-Kafka page, a PostgreSQL
  page). Not seen: a name long enough to be cut (Review Focus 5), for Task 1's implementer.
- **Not run:** the browser flows (`e2e/pipelines.spec.ts`), which need the test containers; the
  spec type-checks. Task 2 runs them. Task 3's texts aren't replayed.

## Deviations during execution

- **Task 1:** `detail.ts` and `Pipeline.svelte` changed at the call sites that `sinkName` and
  `route`'s `long` left broken (not in the task's file list). From its review: the lists are held to
  no URL at all (`://`), and a cut name to its whole `title`.
- **Task 2:** Brokers and Registry take the panel's whole width, under their label
  (`SourceLine.wide`), and one snippet draws both panels' lines: beside its label, at 1280 px, a
  broker's name broke at a hyphen and the registry's URL inside its port. From its review: the kinds
  test runs each page paused as well as not read yet, with the address above the note; it had only
  the second, and its title claimed both.
- **Task 2, the browser's flows:** Step 4's command lacked `--test-threads=1` (added). Run at once,
  8 of 9 failed: each scenario starts its own Playwright, and all of them clear one
  `ui/test-results`. One at a time, on `6b3c16e`: 9 of 9 pass, the Overview drawn in 325 ms of its
  1000.
- **Task 3:** two sentences of `CLAUDE.md`'s section differ from Step 1's text. The introduction
  says what `kinds.test.ts` checks, since "the first four" was more than it does; the lists' rule
  names a pipeline's header, not every header, since a table's page names its own location there.
  Added: mockups 01, 05 and 06 (a mockup wins over `Admin_Console.md`'s text), and the tracker's
  §110–§117, which still called merged milestones unmerged.

- **The whole-branch review** (one fix wave, on `02489b4`). V3 holds only for the fixtures' short
  names with no lag lines drawn: with the sparklines, one database named `commerce_production` made
  the list 1356 px wide at 1280, and two long names 1439. Fixed: the Source and Sink columns take a
  share of the table (12% and 21%; 19% cut `Object store lake/shop-files (parquet)` at 1280), with
  cell padding 6 px, and the lag and snapshot cells wrap when a row runs out of room. On the page, a
  long topic name left the Source panel's values 45 px, and a long table name into Kafka made the
  page 1515 px (older than the branch): a database's and a topic's line are wide too, table and
  topic cells wrap anywhere, the two columns can't be widened by their content, and the table's
  headings stay on one line. The `<option>` scan missed `value='…'` and an `{#each}` over a literal
  list. `CLAUDE.md`'s rule said the type check asks for a name and a fixture, which it does once
  `types.ts` has the type. `e2e/pipelines.spec.ts` now checks both pages with names as long as real
  ones; against a mock, without the columns' change its list is 156 px too wide.

- **The second wave** (on `07be5bc`, the re-review's minors). The lag's value wraps by the window's
  width (under its sparkline below 1440 px), not by its own length, which moved rows from 35 to
  54 px; the name columns have a floor (14 and 23 characters' width; a narrower window scrolls);
  table, folder and topic names break at their joints (`lib/Joints.svelte`); of the Tables
  headings only `Delta v` is held on one line, the rest having squeezed the names at 1024 px.
- **Known limit, left as it is:** a list with a running snapshot, an `away` and an error note at once,
  and node names as long as a pod's (`data-avalanche-0`), is 1367 px wide at 1280 px. The name
  columns' floor caused it; without the floor the names were squeezed instead. The fix moves the
  note, a layout change of its own (`Admin_Console.md` §4.8). **Fixed 2026-12-29,** after M21i, in a
  PR of its own: the note has its own line under the row.

## After the last task

Pause (CLAUDE.md step 4). The whole-branch review and its fix waves run when Oleksii asks; then the
branch is pushed and its PR opened, `1.5.0 M21i: the console's sources and sinks shown alike`.
